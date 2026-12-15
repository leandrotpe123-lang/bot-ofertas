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

    python tests/test_reinjecao_serie.py
"""
import asyncio
import os
import sys
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import preparar, rodar                         # noqa: E402

preparar()

import globals as g                                             # noqa: E402
import transitorio                                              # noqa: E402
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

    async def avancar(self):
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
# S01 — reprodução 19526 pelo pipeline real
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


def test_S01_reproducao_19526_valepromos(r):
    A, B, C, D = ("meli.la/2XoB7wc", "meli.la/25o2LTo", "meli.la/2M2Yq3z",
                  "meli.la/1HpnSUq")          # MELI8R, 5RMELI, VEMAGORA, VALEPROMOS
    ml = _Ml({B: 1, D: 3})
    msg = _MsgFonte([A, B])
    fonte, relogio, log = _Fonte(msg), _Relogio(), _Log()
    enviados, vias = [], []

    async def ingerir(ev):
        vias.append(getattr(ev, "via", None))
        return types.SimpleNamespace(chat=CHAT, links=list(ev.message.links),
                                     texto="🔥 Cupons Mercado Livre")

    async def normalizar(bruta):
        convertidos = []
        for link in bruta.links:
            if ml.abre(link):
                convertidos.append(link)
            else:
                transitorio.pedir("vitrine_sem_item")
        await asyncio.sleep(0)
        return (types.SimpleNamespace(links=convertidos, chat=CHAT, ofertas=())
                if convertidos else None)

    async def nada(*_a, **_k):
        return True

    async def montar(norm):
        return tuple(norm.links)

    async def enviar(montada, norm=None, enr=None, is_edit=False):
        enviados.append(montada)

    trocas = {
        "ingerir": ingerir, "normalizar": normalizar, "montar": montar, "enviar": enviar,
        "checar_e_marcar": nada, "deve_enviar_async": nada,
        "destino_vivo_de_origem": lambda *a: None,
        "origem_apagada": types.SimpleNamespace(apagada=lambda *a: False),
        "enriquecer": lambda n: n, "enriquecer_edicao": lambda n: n,
        "fontes": types.SimpleNamespace(portao=lambda *a: True, so_imagem=lambda c: False),
        "curadoria": types.SimpleNamespace(portao=lambda *a: True, reinjecao=lambda e: False),
        "log_sys": log,
    }
    antes = {n: getattr(op, n) for n in trocas}
    dormir, log_rj = rj._dormir if hasattr(rj, "_dormir") else None, rj.log_sys

    async def edicao(links):
        """A Fada edita a mensagem: a versão nova passa pelo pipeline."""
        msg.links = list(links)
        await op._pipeline(types.SimpleNamespace(chat_id=int(CHAT), message=msg), True)

    async def cenario():
        _instalar(fonte, op._pipeline, relogio)
        await edicao([A, B])              # 12:00:04 — a lista do 5RMELI não abre
        await edicao([A, B])              # 12:00:07 — abre: converte
        for _ in range(3):
            await asyncio.sleep(0)        # o laço processa o cancelamento
        r.check(not rj._TAREFAS and (CHAT, MSG, "conversao") not in rj._SERIES,
                "S01.converteu_a_serie_acaba", (len(rj._TAREFAS), list(rj._SERIES)))
        await edicao([A, B, C, D])        # 12:04:50 — entra o VALEPROMOS, não abre
        r.check(len(rj._TAREFAS) == 1, "S01.a_falha_seguinte_abre_serie_nova",
                [m for _n, m in log.linhas if "REINJECAO" in m])
        await edicao([A, B, C, D])        # 12:04:59 — não abre de novo
        r.check(len(rj._TAREFAS) == 1, "S01.sem_passagem_duplicada", len(rj._TAREFAS))
        await relogio.avancar()           # 1ª nova passagem: ainda não abre
        await relogio.avancar()           # 2ª: abre
        r.check(not rj._TAREFAS, "S01.sem_passagem_sobrando", len(rj._TAREFAS))

    rj.log_sys = log
    try:
        for n, v in trocas.items():
            setattr(op, n, v)
        asyncio.run(cenario())
    finally:
        for n, v in antes.items():
            setattr(op, n, v)
        rj.log_sys = log_rj
        _desinstalar(dormir)
    r.check(enviados and enviados[-1] == (A, B, C, D), "S01.o_post_sai_com_os_4_links",
            enviados)
    r.check(vias == [None, None, None, None, "TRANSITORIA", "TRANSITORIA"],
            "S01.duas_novas_passagens_pelo_ponto_de_entrada", vias)
    r.check(relogio.esperas == [ESPERAS[0], ESPERAS[0], ESPERAS[1]],
            "S01.esperas_da_serie", relogio.esperas)
    r.check(ml.consultas.count(D) == 4, "S01.valepromos_consultado_ate_abrir", ml.consultas)
    r.check(not any("não repete" in m or "desiste" in m for _n, m in log.linhas),
            "S01.nunca_desiste", [m for _n, m in log.linhas if "REINJECAO" in m])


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


if __name__ == "__main__":
    sys.exit(rodar(globals(), "REINJEÇÃO EM SÉRIE — Fada 19526 (VALEPROMOS, 15/12/2026)"))
