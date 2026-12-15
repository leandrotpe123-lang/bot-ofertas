"""
NOVA PASSAGEM EM SÉRIE — a conversão que falhou por um motivo que passa
sozinho ganha novas passagens ESCALONADAS até converter; a série acaba
quando a mensagem converte, e a falha seguinte abre série nova.

Caso real (produção, 15/12/2026, Fada dos Cupons 19526 → post 47340). A
Fada EDITA a mesma mensagem, acrescentando um cupom e um link de lista
recém-criado a cada edição (horário UTC):

  12:00:04  2 links; a lista do 5RMELI ainda não abre (vitrine_sem_item):
            UMA nova passagem agendada para 60 s
  12:00:07  edição da fonte: a lista já abre (3 s depois) — converte
  12:01:05  a nova passagem roda (já estava tudo certo) e GASTA a única
  12:04:50  edição: entra o VALEPROMOS, lista recém-criada, não abre →
            "já foi reinjetada uma vez: não repete"
  12:04:59  edição: não abre de novo → não repete
  → o VALEPROMOS ficou sem link no post até o dono editar à mão.

Medido no mesmo dia: a lista nova abriu em ≤ 3 s (19526) e ≤ 1 s (19530,
15:00:07 → 15:00:08). O VALEPROMOS falhou duas vezes em 9 s e nunca mais
foi tentado: o tempo dele ninguém mediu.

  S01  reprodução 19526, pelo pipeline real: a série que converteu acaba;
       a falha seguinte abre série nova; a nova passagem traz o VALEPROMOS
       e o post sai com os 4 links
  S02  série escalonada e limitada: as esperas são as do contrato, cabem
       na vida da oferta e, esgotadas, a série desiste
  S03  falha enquanto a passagem já está agendada: não agenda outra nem
       gasta tentativa
  S04  a lista do Samuel antes do post (so_imagem_lista): a passagem que
       converte não zera a série dela — ela termina, sem laço
  S05  erro ao buscar a mensagem na fonte: a série segue
  S06  mensagem apagada na fonte: a série acaba
  S07  não instalado / encerrando: nada; memória limitada

CORRIDA COM A BUSCA EM VOO (revisão do !57). Pelo ponto de entrada e pelas
lanes REAIS (orchestrator.processar → _enfileirar → lane da origem →
_pipeline), com a busca na fonte presa até o teste soltar:
  S08  A — a edição natural converte (concluir) durante a busca: a nova
       passagem obsoleta não é despachada; S08b, idem se a biblioteca
       engolir o cancelamento
  S09  B — agendar durante a busca: não cria tentativa concorrente nem
       gasta tentativa; a própria nova passagem pede a próxima
  S10  C — a busca leu a versão ANTIGA e uma edição natural mais nova já
       passou: a antiga não é publicada, e a série segue
  S11  C — a edição mais nova foi admitida e ainda não rodou quando a
       busca voltou: a antiga também não entra
  S12  o registro da admissão guarda a versão MAIS NOVA (um evento atrasado,
       mais velho, não a rebaixa) e não quebra com evento sem data
  S13  a premissa da checagem de versão: da decisão da nova passagem até a
       task da lane nascer (e a versão ser registrada) não há await — em
       processar, o único é o _enfileirar, no fim; em _enfileirar, nenhum

    python tests/test_reinjecao_serie.py
"""
import asyncio
import os
import sys
import types
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import preparar, rodar                         # noqa: E402

preparar()

import globals as g                                             # noqa: E402
import transitorio                                              # noqa: E402
from pipeline import orchestrator, orchestrator_fila            # noqa: E402
from pipeline import orchestrator_pipeline as op                # noqa: E402
from pipeline import reinjecao as rj                            # noqa: E402
from pipeline.vida_oferta import VIDA_OFERTA_S                  # noqa: E402

CHAT = "-1002050488946"          # Fada dos Cupons
MSG = 19526

# O contrato da série (pipeline.reinjecao._ESPERAS_S): a primeira nova
# passagem logo (a lista nova abriu em ≤ 3 s), as seguintes espaçando, e a
# última ainda dentro da vida da oferta — depois dela o post não edita.
ESPERAS = (15.0, 45.0, 120.0, 300.0, 600.0, 1200.0)


class _Relogio:
    """O tempo da série nas mãos do teste: cada espera fica parada até
    `avancar`, que acorda as que estão paradas e espera as passagens
    delas terminarem."""

    def __init__(self):
        self.esperas = []
        self._fila = []

    async def dormir(self, s):
        self.esperas.append(s)
        f = asyncio.get_running_loop().create_future()
        self._fila.append(f)
        await f

    async def acordar(self):
        """Acorda as esperas paradas, sem esperar o que vem depois delas.
        Devolve as tarefas acordadas."""
        # primeiro, toda tarefa viva chega à espera (a recém-criada ainda
        # nem começou a rodar)
        for _ in range(100):
            if len([f for f in self._fila if not f.done()]) >= len(rj._TAREFAS):
                break
            await asyncio.sleep(0)
        acordadas = set(rj._TAREFAS)
        fila, self._fila = self._fila, []
        for f in fila:
            if not f.done():
                f.set_result(None)
        return acordadas

    async def avancar(self):
        acordadas = await self.acordar()
        if acordadas:
            await asyncio.wait(acordadas, timeout=5)


class _MsgFonte:
    """A mensagem da fonte como o Telethon devolve: a versão ATUAL."""

    def __init__(self, links):
        self.id, self.chat_id, self.action = MSG, int(CHAT), None
        self.links = list(links)


class _Fonte:
    def __init__(self, msg, falhas=0, apagada=False):
        self.msg, self.falhas, self.apagada = msg, falhas, apagada
        self.buscas = 0

    async def get_messages(self, _ent, ids):
        self.buscas += 1
        await asyncio.sleep(0)
        if self.falhas:
            self.falhas -= 1
            raise ConnectionError("rede caiu")
        return [None if self.apagada else self.msg for _ in ids]


class _Log:
    def __init__(self):
        self.linhas = []

    def _a(self, nivel):
        return lambda m, *a, **k: self.linhas.append((nivel, str(m)))

    def __getattr__(self, nivel):
        return self._a(nivel)


def _instalar(fonte, despachar, relogio):
    rj._resetar_para_teste()
    rj.instalar(fonte, {int(CHAT): object()}, despachar)
    rj._dormir = relogio.dormir


def _desinstalar(dormir):
    rj._resetar_para_teste()
    rj._dormir = dormir


# ─────────────────────────────────────────────────────────────────
# O bot de teste: ponto de entrada, lanes e reinjeção REAIS
# ─────────────────────────────────────────────────────────────────
class _Ml:
    """A vitrine do ML: cada lista recém-criada não abre nas primeiras
    `fechada[link]` consultas (vitrine_sem_item) e abre depois."""

    def __init__(self, fechada):
        self.fechada = dict(fechada)
        self.consultas = []

    def abre(self, link):
        self.consultas.append(link)
        if self.fechada.get(link, 0) > 0:
            self.fechada[link] -= 1
            return False
        return True


_BASE = datetime.now(timezone.utc) - timedelta(seconds=60)

A, B, C, D = ("meli.la/2XoB7wc", "meli.la/25o2LTo", "meli.la/2M2Yq3z",
              "meli.la/1HpnSUq")              # MELI8R, 5RMELI, VEMAGORA, VALEPROMOS


class _Versao:
    """Uma versão da mensagem da fonte, como o Telethon a entrega (no evento
    ou na busca): `edit_date` diz qual é a mais nova."""

    def __init__(self, links, n):
        self.id, self.chat_id, self.action = MSG, int(CHAT), None
        self.links, self.n = list(links), n
        self.date = _BASE
        self.edit_date = _BASE + timedelta(seconds=n)


class _FonteViva:
    """A fonte com a versão ATUAL da mensagem. A próxima busca pode ficar
    PRESA até o teste soltar; `servidor` diz quando o servidor leu a versão:
    "antes" (a busca chegou antes da edição) ou "depois" (depois)."""

    def __init__(self, atual):
        self.atual = atual
        self.prender, self.servidor, self.engolir = False, "antes", False
        self.buscas = 0
        self.presa = self.solta = None

    async def get_messages(self, _ent, ids):
        self.buscas += 1
        foto = self.atual
        if self.prender:
            self.prender = False
            self.presa.set()
            try:
                await self.solta.wait()
            except asyncio.CancelledError:
                if not self.engolir:            # a biblioteca que engole o cancelamento
                    raise
            if self.servidor == "depois":
                foto = self.atual
        await asyncio.sleep(0)
        return [foto for _ in ids]


class _Bot:
    """orchestrator.processar → _enfileirar → lane da origem → _pipeline, e a
    reinjeção instalada com esse mesmo ponto de entrada. Abaixo da ingestão,
    camadas simuladas: a conversão consulta a vitrine (_Ml); a montagem e a
    publicação só registram a versão e os links que sairiam no post."""

    def __init__(self, ml, links_iniciais=()):
        self.ml, self.relogio, self.log = ml, _Relogio(), _Log()
        self.fonte = _FonteViva(_Versao(links_iniciais, 0))
        self.ingeridas, self.enviados = [], []

    async def ingerir(self, ev):
        self.ingeridas.append((getattr(ev, "via", None), ev.message.n))
        return types.SimpleNamespace(chat=CHAT, links=list(ev.message.links),
                                     texto="🔥 Cupons Mercado Livre", n=ev.message.n)

    async def normalizar(self, bruta):
        convertidos = []
        for link in bruta.links:
            if self.ml.abre(link):
                convertidos.append(link)
            else:
                transitorio.pedir("vitrine_sem_item")
        await asyncio.sleep(0)
        return (types.SimpleNamespace(links=convertidos, chat=CHAT, ofertas=(), n=bruta.n)
                if convertidos else None)

    async def montar(self, norm):
        return norm.n, tuple(norm.links)

    async def enviar(self, montada, norm=None, enr=None, is_edit=False):
        self.enviados.append(montada)

    def trocas(self):
        async def nada(*_a, **_k):
            return True
        return {
            "ingerir": self.ingerir, "normalizar": self.normalizar, "montar": self.montar,
            "enviar": self.enviar, "checar_e_marcar": nada, "deve_enviar_async": nada,
            "destino_vivo_de_origem": lambda *a: None,
            "origem_apagada": types.SimpleNamespace(apagada=lambda *a: False),
            "enriquecer": lambda n: n, "enriquecer_edicao": lambda n: n,
            "fontes": types.SimpleNamespace(portao=lambda *a: True, so_imagem=lambda c: False),
            "curadoria": types.SimpleNamespace(portao=lambda *a: True,
                                               reinjecao=lambda e: False),
            "log_sys": self.log,
        }

    async def editar(self, links, n, esperar=True):
        """A Fada edita a mensagem: o evento entra pelo ponto de entrada."""
        msg = _Versao(links, n)
        self.fonte.atual = msg
        await orchestrator.processar(types.SimpleNamespace(chat_id=int(CHAT), message=msg),
                                     True)
        if esperar:
            await _drenar_lane()

    async def avancar(self):
        """A espera da nova passagem acaba; ela roda até o fim da lane."""
        await self.relogio.avancar()
        await _drenar_lane()

    async def busca_presa(self, servidor="antes", engolir=False):
        """Acorda a nova passagem e a deixa PRESA na busca da fonte."""
        f = self.fonte
        f.presa, f.solta = asyncio.Event(), asyncio.Event()
        f.prender, f.servidor, f.engolir = True, servidor, engolir
        acordadas = await self.relogio.acordar()
        await asyncio.wait_for(f.presa.wait(), 5)
        return acordadas

    async def soltar_busca(self, acordadas):
        self.fonte.solta.set()
        if acordadas:
            await asyncio.wait(acordadas, timeout=5)
        await _drenar_lane()

    def transitorias(self):
        return [n for via, n in self.ingeridas if via == rj.VIA]

    def reinjecao_log(self):
        return [m for _n, m in self.log.linhas if "REINJECAO" in m]

    def rodar(self, cenario):
        trocas = self.trocas()
        antes = {n: getattr(op, n) for n in trocas}
        dormir, log_rj = rj._dormir if hasattr(rj, "_dormir") else None, rj.log_sys
        buf, w = set(g._buf), g._w_ativos

        async def tudo():
            _instalar(self.fonte, orchestrator.processar, self.relogio)
            await cenario()

        rj.log_sys = self.log
        try:
            for n, v in trocas.items():
                setattr(op, n, v)
            asyncio.run(tudo())
        finally:
            for n, v in antes.items():
                setattr(op, n, v)
            rj.log_sys = log_rj
            _desinstalar(dormir)
            g._buf.clear()
            g._buf.update(buf)
            g._w_ativos = w


def _serie_viva():
    return rj._SERIES.get((CHAT, MSG, "conversao"))


async def _drenar_lane():
    """Espera tudo o que foi ADMITIDO (g._buf, o conjunto real da admissão)
    terminar na lane, e passa pela barreira real da lane da origem. A task
    recém-admitida ainda não pegou o lock da lane: sem ceder o laço, a
    barreira passaria na frente dela."""
    for _ in range(50):
        await asyncio.sleep(0)
        pendentes = [t for t in g._buf if not t.done()]
        if not pendentes:
            break
        await asyncio.wait(pendentes, timeout=5)
    await orchestrator_fila.aguardar_lane(int(CHAT))


# ─────────────────────────────────────────────────────────────────
# S01 — reprodução 19526 pelo ponto de entrada e pelas lanes reais
# ─────────────────────────────────────────────────────────────────
def test_S01_reproducao_19526_valepromos(r):
    bot = _Bot(_Ml({B: 1, D: 3}))

    async def cenario():
        await bot.editar([A, B], 1)          # 12:00:04 — a lista do 5RMELI não abre
        await bot.editar([A, B], 2)          # 12:00:07 — abre: converte
        for _ in range(3):
            await asyncio.sleep(0)           # o laço processa o cancelamento
        r.check(not rj._TAREFAS and _serie_viva() is None,
                "S01.converteu_a_serie_acaba", (len(rj._TAREFAS), list(rj._SERIES)))
        await bot.editar([A, B, C, D], 3)    # 12:04:50 — entra o VALEPROMOS, não abre
        r.check(len(rj._TAREFAS) == 1, "S01.a_falha_seguinte_abre_serie_nova",
                bot.reinjecao_log())
        await bot.editar([A, B, C, D], 4)    # 12:04:59 — não abre de novo
        r.check(len(rj._TAREFAS) == 1, "S01.sem_passagem_duplicada", len(rj._TAREFAS))
        await bot.avancar()                  # 1ª nova passagem: ainda não abre
        await bot.avancar()                  # 2ª: abre
        r.check(not rj._TAREFAS, "S01.sem_passagem_sobrando", len(rj._TAREFAS))

    bot.rodar(cenario)
    r.check(bot.enviados and bot.enviados[-1] == (4, (A, B, C, D)),
            "S01.o_post_sai_com_os_4_links", bot.enviados)
    r.check([via for via, _n in bot.ingeridas] == [None] * 4 + [rj.VIA] * 2,
            "S01.duas_novas_passagens_pelo_ponto_de_entrada", bot.ingeridas)
    r.check(bot.relogio.esperas == [ESPERAS[0], ESPERAS[0], ESPERAS[1]],
            "S01.esperas_da_serie", bot.relogio.esperas)
    r.check(bot.ml.consultas.count(D) == 4, "S01.valepromos_consultado_ate_abrir",
            bot.ml.consultas)
    r.check(not any("não repete" in m or "desiste" in m for m in bot.reinjecao_log()),
            "S01.nunca_desiste", bot.reinjecao_log())


# ─────────────────────────────────────────────────────────────────
# Módulo — um despachante que faz o papel do pipeline
# ─────────────────────────────────────────────────────────────────
def _serie(fonte, ao_passar, relogio, voltas=len(ESPERAS) + 4):
    """Roda uma série: a 1ª falha agenda; cada passagem reinjetada chama
    `ao_passar(evento)`. Devolve (passagens, resultados de agendar, log)."""
    passagens, log = [], _Log()
    dormir, log_rj = rj._dormir if hasattr(rj, "_dormir") else None, rj.log_sys

    async def despachar(evento, is_edit=False):
        passagens.append((evento.via, is_edit, evento.message))
        ao_passar(evento)

    async def rodar():
        _instalar(fonte, despachar, relogio)
        primeiro = ao_passar(None)
        for _ in range(voltas):
            await relogio.avancar()
        return primeiro, set(rj._TAREFAS)

    rj.log_sys = log
    try:
        primeiro, pendentes = asyncio.run(rodar())
    finally:
        rj.log_sys = log_rj
        _desinstalar(dormir)
    return passagens, primeiro, pendentes, log.linhas


def test_S02_serie_escalonada_e_limitada(r):
    r.check(tuple(getattr(rj, "_ESPERAS_S", ())) == ESPERAS, "S02.contrato_das_esperas",
            getattr(rj, "_ESPERAS_S", None))
    r.check(list(ESPERAS) == sorted(ESPERAS) and ESPERAS[0] <= 15.0,
            "S02.primeira_logo_e_espacando", ESPERAS)
    r.check(sum(ESPERAS) < VIDA_OFERTA_S, "S02.cabe_na_vida_da_oferta",
            (sum(ESPERAS), VIDA_OFERTA_S))
    relogio, resultados = _Relogio(), []
    fonte = _Fonte(_MsgFonte(["x"]))

    def falha_sempre(_ev):
        resultados.append(rj.agendar(CHAT, MSG, "vitrine_sem_item"))
        if resultados[-1] is False:       # outra edição da fonte, já esgotada
            resultados.append(rj.agendar(CHAT, MSG, "vitrine_sem_item"))
        return resultados[0]

    passagens, primeiro, pendentes, log = _serie(fonte, falha_sempre, relogio)
    r.check(primeiro is True, "S02.primeira_falha_agenda", primeiro)
    r.check(relogio.esperas == list(ESPERAS), "S02.esperas_escalonadas", relogio.esperas)
    r.check(len(passagens) == len(ESPERAS) and all(v == "TRANSITORIA" and e is True
                                                    for v, e, _m in passagens),
            "S02.uma_passagem_por_espera_como_edicao", len(passagens))
    r.check(resultados[-2:] == [False, False] and not pendentes, "S02.esgotada_desiste",
            (resultados, pendentes))
    r.check(sum("desiste" in m for _n, m in log) == 1, "S02.log_da_desistencia",
            [m for _n, m in log])
    r.check(fonte.buscas == len(ESPERAS), "S02.busca_a_versao_atual_na_fonte", fonte.buscas)


def test_S03_falha_com_passagem_agendada_nao_duplica(r):
    relogio, fonte, log = _Relogio(), _Fonte(_MsgFonte(["x"])), _Log()
    dormir, log_rj = rj._dormir if hasattr(rj, "_dormir") else None, rj.log_sys
    passagens = []

    async def despachar(evento, is_edit=False):
        passagens.append(evento.via)
        rj.agendar(CHAT, MSG, "vitrine_sem_item")       # a nova passagem falha de novo

    async def rodar():
        _instalar(fonte, despachar, relogio)
        a = rj.agendar(CHAT, MSG, "vitrine_sem_item")   # edição da fonte: falha
        b = rj.agendar(CHAT, MSG, "vitrine_sem_item")   # outra edição: falha de novo
        c = rj.agendar(CHAT, MSG, "nao_visto")          # outro motivo transitório
        n = len(rj._TAREFAS)
        await relogio.avancar()
        return a, b, c, n

    rj.log_sys = log
    try:
        a, b, c, n = asyncio.run(rodar())
    finally:
        rj.log_sys = log_rj
        _desinstalar(dormir)
    r.check((a, b, c, n) == (True, False, False, 1), "S03.uma_passagem_agendada",
            (a, b, c, n))
    r.check(relogio.esperas == [ESPERAS[0], ESPERAS[1]], "S03.nao_gasta_tentativa",
            relogio.esperas)
    r.check(passagens == ["TRANSITORIA"], "S03.uma_passagem", passagens)


def test_S04_lista_do_samuel_antes_do_post_termina(r):
    """publicacao._criacao_reservada: a lista do Samuel (só imagem) chegou
    antes do post; a nova passagem converte (concluir) e ainda não acha o
    post (agendar so_imagem_lista). Concluir a conversão NÃO pode zerar a
    série da lista — senão a passagem se reagenda para sempre."""
    relogio, resultados = _Relogio(), []
    fonte = _Fonte(_MsgFonte(["x"]))

    def converte_e_sem_post(_ev):
        rj.concluir(CHAT, MSG)
        resultados.append(rj.agendar(CHAT, MSG, "so_imagem_lista"))
        return resultados[-1]

    passagens, primeiro, pendentes, _log = _serie(fonte, converte_e_sem_post, relogio,
                                                  voltas=3 * len(ESPERAS))
    r.check(primeiro is True and len(passagens) == len(ESPERAS) and not pendentes,
            "S04.termina_sem_laco", (len(passagens), pendentes))
    r.check(relogio.esperas == list(ESPERAS), "S04.mesma_escada", relogio.esperas)


def test_S05_erro_ao_buscar_a_mensagem_a_serie_segue(r):
    relogio = _Relogio()
    fonte = _Fonte(_MsgFonte(["x"]), falhas=1)
    resultados = []

    def ao_passar(_ev):
        resultados.append(rj.agendar(CHAT, MSG, "vitrine_sem_item") if _ev is None
                          else rj.concluir(CHAT, MSG))
        return resultados[-1]

    passagens, primeiro, pendentes, log = _serie(fonte, ao_passar, relogio)
    r.check(primeiro is True and relogio.esperas == [ESPERAS[0], ESPERAS[1]]
            and len(passagens) == 1 and not pendentes,
            "S05.erro_na_busca_gasta_uma_e_segue", (relogio.esperas, len(passagens), pendentes))
    r.check(any(n == "error" and "rede caiu" in m for n, m in log), "S05.erro_no_log",
            [m for _n, m in log])


def test_S06_apagada_na_fonte_a_serie_acaba(r):
    relogio = _Relogio()
    fonte = _Fonte(_MsgFonte(["x"]), apagada=True)

    restou = []

    def ao_passar(_ev):
        return rj.agendar(CHAT, MSG, "vitrine_sem_item")

    antes = rj._resetar_para_teste

    def resetar():                        # o estado da série antes de limpar
        restou.append((CHAT, MSG, "conversao") in rj._SERIES)
        antes()
    rj._resetar_para_teste = resetar
    try:
        passagens, primeiro, pendentes, log = _serie(fonte, ao_passar, relogio)
    finally:
        rj._resetar_para_teste = antes
    r.check(restou[-1:] == [False], "S06.a_serie_some", restou)
    r.check(primeiro is True and passagens == [] and not pendentes
            and relogio.esperas == [ESPERAS[0]], "S06.nada_reinjetado_e_acaba",
            (passagens, pendentes, relogio.esperas))
    r.check(any("não existe mais" in m for _n, m in log), "S06.log", [m for _n, m in log])


def test_S07_sem_instalar_encerrando_memoria(r):
    dormir = rj._dormir if hasattr(rj, "_dormir") else None
    rj._resetar_para_teste()
    r.check(rj.agendar(CHAT, 1, "vitrine_sem_item") is False, "S07.sem_instalar_nada")
    relogio, passagens = _Relogio(), []

    async def despachar(evento, is_edit=False):
        passagens.append(evento)

    async def rodar():
        _instalar(_Fonte(_MsgFonte(["x"])), despachar, relogio)
        a = rj.agendar(CHAT, 1, "vitrine_sem_item")
        g._encerrando = True
        try:
            b = rj.agendar(CHAT, 2, "vitrine_sem_item")
            await relogio.avancar()                       # acorda encerrando: nada
        finally:
            g._encerrando = False
        return a, b

    try:
        a, b = asyncio.run(rodar())
        r.check((a, b, passagens) == (True, False, []), "S07.encerrando_nada", (a, b, passagens))
        for i in range(rj._MAX_LEMBRADAS + 10):
            rj.concluir(CHAT, i)
            rj._serie((CHAT, i, "conversao"))
        r.check(len(rj._SERIES) == rj._MAX_LEMBRADAS, "S07.memoria_limitada", len(rj._SERIES))
    finally:
        _desinstalar(dormir)


# ─────────────────────────────────────────────────────────────────
# Corrida com a busca em voo — ponto de entrada e lanes reais
# ─────────────────────────────────────────────────────────────────
def _caso_a(r, nome, engolir):
    """A busca lê a versão DEPOIS da edição (a mesma versão da edição
    natural): a checagem de versão não a barra — quem barra é o
    cancelamento (S08) ou, se a biblioteca o engolir, a série que acabou
    (S08b). A busca que lê a versão antiga é o S10."""
    bot = _Bot(_Ml({D: 1}))

    async def cenario():
        await bot.editar([A, D], 1)                   # D não abre: nova passagem agendada
        acordadas = await bot.busca_presa(servidor="depois", engolir=engolir)
        await bot.editar([A, D], 2)                   # a edição natural converte: concluir
        r.check(_serie_viva() is None, f"{nome}.a_edicao_concluiu", list(rj._SERIES))
        await bot.soltar_busca(acordadas)
        for _ in range(3):
            await asyncio.sleep(0)
        r.check(not rj._TAREFAS and _serie_viva() is None, f"{nome}.nada_pendente",
                (len(rj._TAREFAS), list(rj._SERIES)))

    bot.rodar(cenario)
    r.check(bot.transitorias() == [], f"{nome}.obsoleta_nao_despachada", bot.ingeridas)
    r.check(bot.enviados[-1:] == [(2, (A, D))], f"{nome}.o_post_e_o_da_edicao", bot.enviados)
    r.check(bot.relogio.esperas == [ESPERAS[0]] and bot.fonte.buscas == 1,
            f"{nome}.uma_busca_so", (bot.relogio.esperas, bot.fonte.buscas))
    r.check(not any("reinjetada" in m for m in bot.reinjecao_log()),
            f"{nome}.log_sem_reinjetada", bot.reinjecao_log())


def test_S08_a_concluir_durante_a_busca_nao_despacha(r):
    _caso_a(r, "S08", engolir=False)


def test_S08b_a_biblioteca_engole_o_cancelamento(r):
    _caso_a(r, "S08b", engolir=True)


def test_S09_b_agendar_durante_a_busca(r):
    bot = _Bot(_Ml({D: 3}))

    async def cenario():
        await bot.editar([A, D], 1)                   # 1ª falha: tentativa 1
        acordadas = await bot.busca_presa(servidor="depois")
        await bot.editar([A, D], 2)                   # outra edição falha durante a busca
        direto = rj.agendar(CHAT, MSG, "vitrine_sem_item")
        serie = _serie_viva()
        r.check(direto is False and len(rj._TAREFAS) == 1 and serie is not None
                and serie.tentativas == 1 and bot.relogio.esperas == [ESPERAS[0]],
                "S09.sem_tentativa_concorrente_nem_gasta",
                (direto, len(rj._TAREFAS), serie and serie.tentativas, bot.relogio.esperas))
        r.check(any("já está agendada" in m for m in bot.reinjecao_log()),
                "S09.log_da_recusa", bot.reinjecao_log())
        await bot.soltar_busca(acordadas)             # a nova passagem roda e ainda falha
        serie = _serie_viva()
        r.check(bot.transitorias() == [2] and serie is not None and serie.tentativas == 2
                and len(rj._TAREFAS) == 1 and bot.relogio.esperas == list(ESPERAS[:2]),
                "S09.a_propria_passagem_pede_a_proxima",
                (bot.transitorias(), serie and serie.tentativas, bot.relogio.esperas))
        await bot.avancar()                           # a 2ª abre
        r.check(not rj._TAREFAS and _serie_viva() is None, "S09.converteu_e_acabou",
                (len(rj._TAREFAS), list(rj._SERIES)))

    bot.rodar(cenario)
    r.check(bot.enviados[-1:] == [(2, (A, D))], "S09.o_post_com_a_lista", bot.enviados)


def test_S10_c_versao_antiga_nao_passa_depois_da_nova(r):
    bot = _Bot(_Ml({D: 3}))

    async def cenario():
        await bot.editar([A, B, D], 1)                # D não abre
        acordadas = await bot.busca_presa(servidor="antes")   # a busca lê a versão 1
        await bot.editar([A, B, C, D], 2)             # a versão 2 passa (D ainda não abre)
        await bot.soltar_busca(acordadas)             # a busca volta com a versão 1
        r.check(bot.transitorias() == [], "S10.a_versao_antiga_nao_entra", bot.ingeridas)
        r.check(bot.enviados[-1:] == [(2, (A, B, C))], "S10.o_post_fica_na_versao_nova",
                bot.enviados)
        r.check(bot.relogio.esperas == list(ESPERAS[:2]) and len(rj._TAREFAS) == 1,
                "S10.a_serie_segue", (bot.relogio.esperas, len(rj._TAREFAS)))
        r.check(any("mais velha" in m for m in bot.reinjecao_log()), "S10.log",
                bot.reinjecao_log())
        bot.ml.fechada[D] = 0
        await bot.avancar()                           # a próxima busca lê a versão 2
        r.check(not rj._TAREFAS and _serie_viva() is None, "S10.converteu_e_acabou",
                (len(rj._TAREFAS), list(rj._SERIES)))

    bot.rodar(cenario)
    r.check(bot.transitorias() == [2], "S10.so_a_versao_nova_reinjetada", bot.ingeridas)
    r.check(bot.enviados[-1:] == [(2, (A, B, C, D))], "S10.o_post_com_a_lista",
            bot.enviados)
    r.check(all(n >= ultimo for (n, _l), ultimo in zip(bot.enviados[1:],
                                                         (n for n, _ in bot.enviados))),
            "S10.nunca_volta_de_versao", bot.enviados)


def test_S11_c_versao_nova_admitida_e_ainda_na_fila(r):
    bot = _Bot(_Ml({D: 3}))

    async def cenario():
        await bot.editar([A, D], 1)                   # D não abre
        acordadas = await bot.busca_presa(servidor="antes")   # a busca lê a versão 1
        await bot.editar([A, B, D], 2, esperar=False)  # admitida, ainda na lane
        await bot.soltar_busca(acordadas)
        r.check(1 not in bot.transitorias(), "S11.a_versao_antiga_nao_entra", bot.ingeridas)
        r.check(bot.enviados[-1:] == [(2, (A, B))], "S11.o_post_fica_na_versao_nova",
                bot.enviados)
        serie = _serie_viva()
        r.check(len(rj._TAREFAS) == 1 and serie is not None and serie.tentativas == 2,
                "S11.uma_proxima_passagem", (len(rj._TAREFAS), serie and serie.tentativas))

    bot.rodar(cenario)


def test_S12_admissao_guarda_a_versao_mais_nova(r):
    rj._resetar_para_teste()
    try:
        ev = lambda n: types.SimpleNamespace(chat_id=int(CHAT), message=_Versao([A], n))  # noqa: E731
        rj.admitida(ev(5))
        rj.admitida(ev(2))                            # evento atrasado, mais velho
        r.check(rj._ADMITIDAS.get((CHAT, MSG)) == _Versao([A], 5).edit_date.timestamp(),
                "S12.fica_a_mais_nova", dict(rj._ADMITIDAS))
        r.check(rj._mais_velha(CHAT, MSG, _Versao([A], 4)) is True
                and rj._mais_velha(CHAT, MSG, _Versao([A], 5)) is False
                and rj._mais_velha(CHAT, MSG, _Versao([A], 6)) is False,
                "S12.compara_com_a_mais_nova")
        sem_data = types.SimpleNamespace(chat_id=1, message=types.SimpleNamespace(id=7))
        rj.admitida(sem_data)
        rj.admitida(object())
        r.check((("1", 7) not in rj._ADMITIDAS) and rj._mais_velha("1", 7, sem_data.message)
                is False, "S12.sem_data_nao_quebra_nem_compara", dict(rj._ADMITIDAS))
        for i in range(rj._MAX_VERSOES + 10):
            rj.admitida(types.SimpleNamespace(chat_id=int(CHAT), message=types.SimpleNamespace(
                id=i, date=_BASE, edit_date=None)))
        r.check(len(rj._ADMITIDAS) == rj._MAX_VERSOES, "S12.memoria_limitada",
                len(rj._ADMITIDAS))
    finally:
        rj._resetar_para_teste()


def test_S13_sem_await_entre_a_decisao_e_a_lane(r):
    import ast
    import inspect

    def awaits(fn):
        arv = ast.parse(inspect.getsource(fn))
        return [ast.unparse(a.value) for a in ast.walk(arv) if isinstance(a, ast.Await)]

    r.check(awaits(orchestrator.processar) == ["_enfileirar(event, is_edit)"],
            "S13.processar_so_espera_o_enfileirar", awaits(orchestrator.processar))
    corpo = ast.parse(inspect.getsource(orchestrator.processar)).body[0].body
    r.check(isinstance(corpo[-1], ast.Expr) and isinstance(corpo[-1].value, ast.Await),
            "S13.o_enfileirar_e_o_fim_de_processar", ast.unparse(corpo[-1]))
    r.check(awaits(orchestrator_fila._enfileirar) == [], "S13.enfileirar_sem_await",
            awaits(orchestrator_fila._enfileirar))
    fonte = inspect.getsource(orchestrator_fila._enfileirar)
    r.check(fonte.index("create_task(") < fonte.index("reinjecao.admitida(event)"),
            "S13.registra_a_versao_depois_de_criar_a_task_da_lane")
    r.check(main_instala_processar(), "S13.producao_reinjeta_pelo_processar")


def main_instala_processar():
    fonte = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                              "main.py"), encoding="utf-8").read()
    return ("from pipeline.orchestrator import processar" in fonte
            and "reinjecao.instalar(client, fontes, processar)" in fonte)


if __name__ == "__main__":
    sys.exit(rodar(globals(), "REINJEÇÃO EM SÉRIE — Fada 19526 (VALEPROMOS, 15/12/2026)"))
