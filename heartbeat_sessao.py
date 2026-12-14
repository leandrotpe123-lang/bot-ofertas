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
chamada corre num executor (_Voo), para o timeout nunca a cancelar. É
atividade ADICIONAL: o keepalive nativo do Telethon segue intacto (ele
só reage ao próprio ping_id) e nada do pipeline é tocado.

CADÊNCIA — intervalo entre INÍCIOS de pings ≈ T. O tempo gasto no ping
é descontado da espera seguinte. O próximo ping só começa depois que
o anterior terminou ou estourou o timeout: até o timeout, nunca há dois
em voo. Se um ping demorar mais que T, o seguinte sai assim que ele
termina, sem rajada de recuperação.

PING ESTOURADO NUNCA É CANCELADO — o Telethon 1.45.0 entrega o pong em
`_handle_pong` com set_result SEM conferir se o futuro foi cancelado (o
`_handle_rpc_result` confere; o pong e o `_handle_bad_notification` não).
Um ping cancelado continua pendente no Telethon; o pong que chega depois
levanta InvalidStateError DENTRO de `_handle_container`, que não protege
as mensagens internas: o resto do contêiner — updates incluídos — se
perde (prod 14/12/2026 03:02 UTC: rede parada ~49 s, 2 timeouts, 2
"Unhandled error while processing msgs"). Por isso o ping corre num
executor (_Voo) e o laço só desiste de ESPERAR: o ping estourado fica com
o Telethon até o pong atrasado, o reenvio depois de reconectar ou o erro
da desconexão. No fio nada muda — o estourado já ficava pendente no
Telethon; agora ele só não é mais cancelado.

PROTEÇÕES — o heartbeat é auxiliar e nunca pode comprometer o bot.
Falha TRANSITÓRIA pausa e volta; só falha PERMANENTE desativa:
  - timeout explícito por ping (desiste de esperar; não cancela o ping);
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
desativar. No RESUMO, `orfaos` = pings estourados ainda em voo no
Telethon e `tardios` = estourados que o pong resolveu depois.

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
                 "erros_rpc", "pausas", "floodwaits", "tardios",
                 "rtts", "ultimo_rtt_ms", "inicio")

    def __init__(self) -> None:
        self.inicio = time.monotonic()
        self.pings = self.ok = self.timeouts = 0
        self.erros_conn = self.desconectado = 0
        self.erros_rpc = self.pausas = self.floodwaits = 0
        self.tardios = 0
        self.rtts: list = []
        self.ultimo_rtt_ms = -1

    def resumir(self, orfaos: int = 0) -> None:
        med = round(statistics.median(self.rtts)) if self.rtts else -1
        log_sys.info(
            f"💓 HEARTBEAT|RESUMO|pings={self.pings}|ok={self.ok}"
            f"|timeouts={self.timeouts}|erros_conn={self.erros_conn}"
            f"|desconectado={self.desconectado}"
            f"|rtt_ult_ms={self.ultimo_rtt_ms}|rtt_med_ms={med}"
            f"|erros_rpc={self.erros_rpc}|pausas={self.pausas}"
            f"|floodwaits={self.floodwaits}"
            f"|orfaos={orfaos}|tardios={self.tardios}")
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
    """Executa os pings sem nunca cancelá-los (por quê: docstring do
    módulo, PING ESTOURADO). Uma task de vida longa — o executor — chama
    `client(PingRequest)` pela API pública, um ping por vez; quem pinga
    espera com prazo por `asyncio.wait`, que não cancela. Estourado o
    prazo, o executor é ABANDONADO: termina o ping que tem nas mãos quando
    o Telethon o resolver e sai; o ping seguinte vai por um executor novo.
    Task nova só no 1º ping e a cada timeout — nunca por ciclo."""

    def __init__(self, client, est: _Estatistica) -> None:
        self.client = client
        self.est = est
        self.fila: Optional[asyncio.Queue] = None    # entrada do executor atual
        self.executor: Optional[asyncio.Task] = None
        self.orfaos: set = set()   # executores abandonados, com o ping em voo

    async def pingar(self, timeout: float):
        """A resposta do ping, a exceção dele, ou TimeoutError no prazo —
        sem cancelar o ping em caso nenhum, nem quando quem espera é
        cancelado."""
        if self.executor is None or self.executor.done():
            self.fila = asyncio.Queue()
            self.executor = asyncio.get_running_loop().create_task(
                self._executar(self.fila))
        pronto = asyncio.get_running_loop().create_future()
        self.fila.put_nowait((functions.PingRequest(
            ping_id=random.randrange(-2 ** 63, 2 ** 63)), pronto))
        try:
            feitos, _ = await asyncio.wait((pronto,), timeout=timeout)
        except asyncio.CancelledError:
            self._abandonar(pronto)
            raise
        if not feitos:
            self._abandonar(pronto)
            raise asyncio.TimeoutError
        if pronto.cancelled():       # o cliente cancelou o ping (desconexão)
            raise ConnectionError("ping cancelado pelo cliente")
        return pronto.result()

    def _abandonar(self, pronto: asyncio.Future) -> None:
        if pronto.done():            # resolvido no mesmo tick do cancelamento
            if not pronto.cancelled():
                pronto.exception()   # lida: ninguém mais espera por ela
            return
        pronto.cancel()              # só a ENTREGA; o ping segue com o Telethon
        self.orfaos.add(self.executor)
        self.fechar()

    def fechar(self) -> None:
        """O executor atual sai depois do ping que tiver nas mãos; ocioso,
        sai já. Nada é cancelado."""
        if self.fila is not None:
            self.fila.put_nowait(None)
        self.executor = self.fila = None

    async def _executar(self, fila: asyncio.Queue) -> None:
        try:
            while True:
                item = await fila.get()
                if item is None:
                    return
                request, pronto = item
                if pronto.done():    # abandonado antes de sair: não envia
                    continue
                try:
                    resposta = await self.client(request)
                except asyncio.CancelledError:
                    pronto.cancel()  # quem espera vê na hora (no-op se abandonado)
                    raise
                except Exception as e:  # noqa: BLE001 — repassada a quem espera
                    if not pronto.done():
                        pronto.set_exception(e)
                else:
                    if pronto.done():
                        self.est.tardios += 1
                    else:
                        pronto.set_result(resposta)
        finally:
            self.orfaos.discard(asyncio.current_task())


async def _laco(client, intervalo: float, timeout: float = _TIMEOUT_S,
                resumo_s: float = _RESUMO_S, pausa_base: float = _PAUSA_BASE_S,
                pausa_max: float = _PAUSA_MAX_S) -> None:
    """Laço único e sequencial (o ping corre no _Voo). Termina por
    cancelamento, encerramento do processo ou erro PERMANENTE. Falha
    transitória nunca a mata: pausa (backoff exponencial com teto) e volta
    à cadência normal."""
    est = _Estatistica()
    voo = _Voo(client, est)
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
                est.resumir(orfaos=len(voo.orfaos))
            if g._encerrando:
                return
            if not client.is_connected():
                est.desconectado += 1
                continue

            est.pings += 1
            t0 = time.monotonic()
            try:
                await voo.pingar(timeout)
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
            est.ultimo_rtt_ms = round((time.monotonic() - t0) * 1000)
            est.rtts.append(est.ultimo_rtt_ms)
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
