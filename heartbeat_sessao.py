"""S6.8-A — Heartbeat de sessão do Telegram (recebimento). Desligado por padrão.

═══════════════════════════════════════════════════════════════════
POR QUE EXISTE — medido em produção (S6.2 / S6.4 / S6.5)
═══════════════════════════════════════════════════════════════════
O servidor do Telegram segura os updates da sessão e os libera ~1 RTT
depois de receber uma requisição dela. Um PING (relógio nosso, sem
pedido de conteúdo, com zero ack pendente) liberou 100% das retenções
observadas. Hoje a única requisição proativa é o keepalive nativo do
Telethon, a cada 60 s: é esse o teto do atraso (mediana 16 s, máx 49 s
entre a criação da mensagem e a chegada no socket).

═══════════════════════════════════════════════════════════════════
COMO
═══════════════════════════════════════════════════════════════════
Uma única task sequencial (o laço) manda um `functions.PingRequest`
pela API pública (`client(...)`) a cada HEARTBEAT_PING_S segundos; a
chamada corre num executor (_Voo): o timeout nunca a cancela. É
atividade ADICIONAL: o keepalive nativo do Telethon segue intacto (ele
só reage ao próprio ping_id) e nada do pipeline é tocado.

CADÊNCIA — intervalo entre INÍCIOS de pings ≈ T. O tempo gasto no ping
é descontado da espera seguinte. O próximo ping só começa depois que
o anterior terminou: nunca há dois em voo. Se um ping demorar mais que
T, o seguinte sai assim que ele termina, sem rajada de recuperação.

PING ESTOURADO NUNCA É CANCELADO — o Telethon 1.45.0 entrega o pong em
`_handle_pong` com set_result SEM conferir se o futuro foi cancelado (o
`_handle_rpc_result` confere; o pong e o `_handle_bad_notification` não).
Um ping cancelado continua pendente no Telethon; o pong que chega depois
levanta InvalidStateError DENTRO de `_handle_container`, que não protege
as mensagens internas: o resto do contêiner — updates incluídos — se
perde (prod 14/12/2026 03:02 UTC: rede parada ~49 s, 2 timeouts, 2
"Unhandled error while processing msgs"). Por isso o ping corre num
executor (_Voo) e o laço só desiste de esperar NAQUELE ciclo: o ping
estourado não é cancelado nem duplicado — os ciclos seguintes esperam
por ele (timeouts e pausas como sempre) até o pong atrasado, o reenvio
depois de reconectar ou o erro da desconexão. Ping perdido com a
conexão viva: depois de _ABANDONO_S fica com o Telethon e sai UM novo;
nunca mais de DOIS pings do heartbeat pendentes (ver _Voo).

PROTEÇÕES — o heartbeat é auxiliar e nunca pode comprometer o bot.
Falha TRANSITÓRIA pausa e volta; só falha PERMANENTE desativa:
  - timeout explícito por ciclo (desiste de esperar; não cancela nem
    duplica o ping);
  - 3 falhas transitórias seguidas (timeout, erro de conexão) → PAUSA
    (sucesso zera o contador);
  - RPCError transitório (500, 503, 303, flood sem prazo, código
    desconhecido) → PAUSA na hora (o servidor respondeu com erro);
  - a PAUSA cresce em backoff exponencial conservador — 30 s, 60 s,
    120 s, 240 s, teto 300 s — e zera no primeiro sucesso; depois dela
    o laço volta à cadência normal. Em falha persistente: no máximo
    uma rodada de tentativas a cada 5 min, nunca uma tempestade;
  - FloodWait → dorme EXATAMENTE o prazo pedido e volta;
  - permanente de autenticação/configuração (400, 401, 403, 404, 406)
    → desativa na hora, sem nenhuma nova tentativa;
  - desconectado → pula o ciclo; ping cancelado pelo cliente (o Telethon
    cancela os pendentes ao desconectar) → falha de conexão;
  - qualquer outra exceção (defeito, não rede) → desativa.

VARIÁVEL HEARTBEAT_PING_S — ausente, vazia, 0, negativa ou inválida:
DESLIGADO. Decimal aceito. Abaixo de 1 s vale 1 s (piso desta frente).

LOGS — nenhum por ping: uma linha no boot, um resumo a cada ~10 min,
um WARNING por PAUSA/FLOODWAIT, um INFO ao RETOMAR e um WARNING se
desativar; um WARNING se um ping ficar sem resposta por _ABANDONO_S
(PING_SEM_RESPOSTA) e um se houver dois assim (TRAVADO). No RESUMO,
`em_voo` = pings do heartbeat pendentes agora (0–2), `tardios` = pings
que estouraram o prazo e o pong resolveu depois, `abandonados` = pings
deixados com o Telethon pela válvula.

REVERSÃO: remover a variável (ou 0) e reiniciar.
"""
from __future__ import annotations

import asyncio
import math
import os
import random
import statistics
import time
from typing import Optional

from telethon import errors, functions

import globals as g
from logger import log_sys

__all__ = ["iniciar", "intervalo_configurado"]


# ── Parâmetros ────────────────────────────────────────────────────
_VARIAVEL = "HEARTBEAT_PING_S"
_PISO_S = 1.0            # nesta frente, nunca abaixo de 1 s
_TIMEOUT_S = 10.0        # ~100x o RTT medido (85 ms); cobre fila atrás de upload
_MAX_TIMEOUTS = 3        # falhas transitórias SEGUIDAS antes de pausar
_RESUMO_S = 600.0        # um resumo a cada ~10 min
_PAUSA_BASE_S = 30.0     # 1ª pausa; dobra a cada pausa seguida sem sucesso
_PAUSA_MAX_S = 300.0     # teto da pausa: falha persistente = 1 rodada a cada 5 min
_ABANDONO_S = 300.0      # ping sem resposta há isto: fica com o Telethon e sai UM novo

# Erros de autenticação/configuração: nenhuma nova tentativa os resolve.
# Todo outro RPCError é tratado como transitório (pausa com backoff).
_PERMANENTES = (errors.BadRequestError, errors.UnauthorizedError,
                errors.ForbiddenError, errors.NotFoundError,
                errors.AuthKeyError)


def intervalo_configurado() -> Optional[float]:
    """Intervalo efetivo em segundos, ou None quando desligado."""
    bruto = (os.environ.get(_VARIAVEL) or "").strip()
    if not bruto:
        return None
    try:
        valor = float(bruto)
    except ValueError:
        return None
    if not math.isfinite(valor) or valor <= 0:
        return None
    return max(valor, _PISO_S)


class _Estatistica:
    __slots__ = ("pings", "ok", "timeouts", "erros_conn", "desconectado",
                 "erros_rpc", "pausas", "floodwaits", "tardios", "abandonados",
                 "rtts", "ultimo_rtt_ms", "inicio")

    def __init__(self) -> None:
        self.inicio = time.monotonic()
        self.pings = self.ok = self.timeouts = 0
        self.erros_conn = self.desconectado = 0
        self.erros_rpc = self.pausas = self.floodwaits = 0
        self.tardios = self.abandonados = 0
        self.rtts: list = []
        self.ultimo_rtt_ms = -1

    def resumir(self, em_voo: int = 0) -> None:
        med = round(statistics.median(self.rtts)) if self.rtts else -1
        log_sys.info(
            f"💓 HEARTBEAT|RESUMO|pings={self.pings}|ok={self.ok}"
            f"|timeouts={self.timeouts}|erros_conn={self.erros_conn}"
            f"|desconectado={self.desconectado}"
            f"|rtt_ult_ms={self.ultimo_rtt_ms}|rtt_med_ms={med}"
            f"|erros_rpc={self.erros_rpc}|pausas={self.pausas}"
            f"|floodwaits={self.floodwaits}"
            f"|em_voo={em_voo}|tardios={self.tardios}"
            f"|abandonados={self.abandonados}")
        self.__init__()


def _desativar(motivo: str) -> None:
    log_sys.warning(f"💓 HEARTBEAT|DESATIVADO|motivo={motivo}")


def _sair_se_cancelado() -> None:
    """Rede de segurança: um cancel() já pedido (registrado em
    cancelling()) é honrado aqui. Nasceu para o wait_for do Python < 3.12,
    que ENGOLIA o cancelamento quando o ping terminava no mesmo instante do
    cancel(); o ping hoje é esperado por asyncio.wait, que não engole, e em
    3.12+ (produção: 3.13) isto é no-op."""
    tarefa = asyncio.current_task()
    if tarefa is not None and tarefa.cancelling():
        raise asyncio.CancelledError


class _Voo:
    """UM ping do heartbeat em voo, nunca cancelado (por quê: docstring do
    módulo, PING ESTOURADO). Uma task de vida longa — o executor — chama
    `client(PingRequest)` pela API pública; o laço espera com prazo por
    `asyncio.wait`, que não cancela.

    Ping que estoura o prazo NÃO é cancelado nem duplicado: os ciclos
    seguintes esperam por ELE (contando timeouts e pausando como sempre) —
    durante uma queda da rede sai UM ping, não um por ciclo. Ele se resolve
    pelo Telethon: pong atrasado, reenvio depois de reconectar ou erro na
    desconexão.

    Válvula, para o ping PERDIDO com a conexão viva (o Telethon não tem
    prazo por pedido; sem ela o heartbeat pararia até a próxima
    reconexão): sem resposta há `abandono` s, ele é deixado com o Telethon
    (o executor dele sai quando ele se resolver) e o ciclo seguinte manda
    UM novo. No máximo um abandonado por vez — com ele ainda pendente, o
    atual não é abandonado: o laço segue esperando (WARNING uma vez).
    LIMITE FORMAL: nunca mais de DOIS pings do heartbeat pendentes no
    Telethon, nem mais de duas tasks de executor."""

    def __init__(self, client, est: _Estatistica,
                 abandono: float = _ABANDONO_S) -> None:
        self.client = client
        self.est = est
        self.abandono = abandono
        self.fila: Optional[asyncio.Queue] = None    # entrada do executor atual
        self.executor: Optional[asyncio.Task] = None
        self.pendente = None         # (entrega, enviado_em) do ping em voo
        self.estourou = False        # o ping em voo já estourou um ciclo
        self.abandonado: Optional[asyncio.Task] = None   # no máximo UM
        self.avisou_travado = False

    def em_voo(self) -> int:
        """Pings do heartbeat pendentes no Telethon agora (0, 1 ou 2)."""
        atual = self.pendente is not None and not self.pendente[0].done()
        velho = self.abandonado is not None and not self.abandonado.done()
        return int(atual) + int(velho)

    async def pingar(self, timeout: float) -> int:
        """Um ciclo. Sem ping em voo, manda um; com ping em voo, espera O
        MESMO. Devolve o RTT (ms) do ping resolvido, levanta a exceção dele,
        ou TimeoutError se ele seguir sem resposta no prazo. Nunca cancela o
        ping — nem quando quem espera é cancelado (fechar() cuida dele)."""
        if self.pendente is None:
            self._enviar()
        entrega, enviado = self.pendente
        if not entrega.done():
            await asyncio.wait((entrega,), timeout=timeout)
            if not entrega.done():
                self.estourou = True
                if time.monotonic() - enviado >= self.abandono:
                    self._abandonar()
                raise asyncio.TimeoutError
        tardio, self.pendente, self.estourou = self.estourou, None, False
        self.avisou_travado = False
        rtt = round((time.monotonic() - enviado) * 1000)
        if entrega.cancelled():      # o cliente cancelou o ping (desconexão)
            raise ConnectionError("ping cancelado pelo cliente")
        entrega.result()             # a exceção do ping, se houver
        if tardio:
            self.est.tardios += 1
        return rtt

    def _enviar(self) -> None:
        if self.executor is None or self.executor.done():
            self.fila = asyncio.Queue()
            self.executor = asyncio.get_running_loop().create_task(
                self._executar(self.fila))
        entrega = asyncio.get_running_loop().create_future()
        self.fila.put_nowait((functions.PingRequest(
            ping_id=random.randrange(-2 ** 63, 2 ** 63)), entrega))
        self.pendente, self.estourou = (entrega, time.monotonic()), False
        self.est.pings += 1

    def _abandonar(self) -> None:
        """O ping em voo passou de `abandono` s: fica com o Telethon e o
        próximo ciclo manda um novo — só se não houver outro abandonado
        ainda pendente (o limite formal de dois)."""
        if self.abandonado is not None and not self.abandonado.done():
            if not self.avisou_travado:
                self.avisou_travado = True
                log_sys.warning(
                    f"💓 HEARTBEAT|TRAVADO|em_voo=2|sem_resposta_s={self.abandono:g}"
                    f" — espera um deles responder; nenhum ping novo")
            return
        entrega, _ = self.pendente
        entrega.cancel()             # só a ENTREGA; o ping segue com o Telethon
        self.abandonado = self.executor
        self.est.abandonados += 1
        log_sys.warning(
            f"💓 HEARTBEAT|PING_SEM_RESPOSTA|s={self.abandono:g} — fica com o "
            f"Telethon; um ping novo no próximo ciclo")
        self.pendente, self.estourou = None, False
        self._soltar_executor()

    def _soltar_executor(self) -> None:
        if self.fila is not None:
            self.fila.put_nowait(None)   # sai depois do ping que tem nas mãos
        self.executor = self.fila = None

    def fechar(self) -> None:
        """Fim do laço: o executor sai depois do ping que tiver nas mãos
        (ocioso, sai já). Nada é cancelado no Telethon."""
        if self.pendente is not None:
            entrega, _ = self.pendente
            if entrega.done():
                if not entrega.cancelled():
                    entrega.exception()  # lida: ninguém mais espera por ela
            else:
                entrega.cancel()         # só a ENTREGA; o ping segue com o Telethon
            self.pendente = None
        self._soltar_executor()

    async def _executar(self, fila: asyncio.Queue) -> None:
        while True:
            item = await fila.get()
            if item is None:
                return
            request, entrega = item
            if entrega.done():           # abandonado antes de sair: não envia
                continue
            try:
                resposta = await self.client(request)
            except asyncio.CancelledError:
                entrega.cancel()         # quem espera vê na hora (no-op se já resolvida)
                raise
            except Exception as e:       # noqa: BLE001 — repassada a quem espera
                if not entrega.done():
                    entrega.set_exception(e)
            else:
                if entrega.done():       # abandonado: o pong chegou depois
                    self.est.tardios += 1
                else:
                    entrega.set_result(resposta)


async def _laco(client, intervalo: float, timeout: float = _TIMEOUT_S,
                resumo_s: float = _RESUMO_S, pausa_base: float = _PAUSA_BASE_S,
                pausa_max: float = _PAUSA_MAX_S,
                abandono: float = _ABANDONO_S) -> None:
    """Laço único e sequencial (o ping corre no _Voo). Termina por
    cancelamento, encerramento do processo ou erro PERMANENTE. Falha
    transitória nunca a mata: pausa (backoff exponencial com teto) e volta
    à cadência normal."""
    est = _Estatistica()
    voo = _Voo(client, est, abandono)
    falhas = 0               # transitórias seguidas (timeout, conexão)
    pausas = 0               # pausas seguidas sem nenhum sucesso no meio
    retomar = ""             # motivo da última interrupção, até o 1º sucesso
    ultimo_inicio = time.monotonic()

    async def _pausar(motivo: str) -> None:
        nonlocal falhas, pausas, retomar, ultimo_inicio
        _sair_se_cancelado()
        pausas += 1
        est.pausas += 1
        pausa = min(pausa_base * 2 ** (pausas - 1), pausa_max)
        log_sys.warning(
            f"💓 HEARTBEAT|PAUSA|motivo={motivo}|pausa_s={pausa:g}|pausas={pausas}")
        await asyncio.sleep(pausa)
        falhas, retomar = 0, motivo
        ultimo_inicio = time.monotonic() - intervalo   # tenta logo após a pausa

    try:
        while True:
            espera = intervalo - (time.monotonic() - ultimo_inicio)
            await asyncio.sleep(max(0.0, espera))
            _sair_se_cancelado()
            ultimo_inicio = time.monotonic()

            if time.monotonic() - est.inicio >= resumo_s:
                est.resumir(em_voo=voo.em_voo())
            if g._encerrando:
                return
            if not client.is_connected():
                est.desconectado += 1
                continue

            try:
                rtt_ms = await voo.pingar(timeout)
            except asyncio.TimeoutError:
                est.timeouts += 1
                falhas += 1
                if falhas >= _MAX_TIMEOUTS:
                    await _pausar(f"{falhas}_falhas_seguidas")
                continue
            except errors.FloodError as e:
                segundos = getattr(e, "seconds", None)
                if not isinstance(segundos, int) or segundos < 0:
                    est.erros_rpc += 1
                    await _pausar(type(e).__name__)
                    continue
                est.floodwaits += 1
                log_sys.warning(f"💓 HEARTBEAT|FLOODWAIT|s={segundos}")
                _sair_se_cancelado()
                await asyncio.sleep(segundos)       # exatamente o prazo pedido
                falhas, retomar = 0, type(e).__name__
                ultimo_inicio = time.monotonic() - intervalo
                continue
            except _PERMANENTES as e:
                _desativar(type(e).__name__)
                return
            except errors.RPCError as e:
                est.erros_rpc += 1
                await _pausar(type(e).__name__)
                continue
            except (ConnectionError, OSError):
                est.erros_conn += 1
                falhas += 1
                if falhas >= _MAX_TIMEOUTS:
                    await _pausar(f"{falhas}_falhas_seguidas")
                continue
            except asyncio.CancelledError:
                raise
            except Exception as e:
                _desativar(f"inesperado_{type(e).__name__}")
                return

            if retomar:
                log_sys.info(
                    f"💓 HEARTBEAT|RETOMADO|apos={retomar}|pausas={pausas}")
            falhas, pausas, retomar = 0, 0, ""
            est.ok += 1
            est.ultimo_rtt_ms = rtt_ms
            est.rtts.append(rtt_ms)
    except asyncio.CancelledError:
        return
    finally:
        voo.fechar()


def iniciar(client) -> Optional[asyncio.Task]:
    """Cria a task do heartbeat se HEARTBEAT_PING_S estiver ligada.
    Devolve a task (para o shutdown cancelar) ou None quando desligado.
    Não bloqueia: só agenda."""
    intervalo = intervalo_configurado()
    if intervalo is None:
        log_sys.info("💓 HEARTBEAT|OFF")
        return None
    log_sys.info(
        f"💓 HEARTBEAT|ATIVO|intervalo={intervalo:g}s|timeout={_TIMEOUT_S:g}s")
    return asyncio.get_running_loop().create_task(_laco(client, intervalo))
