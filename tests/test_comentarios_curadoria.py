"""
COMENTÁRIOS × CURADORIA × LOTE — integração pelo caminho REAL (PR #45).

O mesmo mundo do test_curadoria: Telethon real, `processar` real (travas de
admissão, lane por fonte), `_pipeline` real, portão da curadoria, dedupe,
montagem, publicação e banco reais (temporário); só a normalização (rede)
vem de um dicionário com a identidade de cada mensagem. Por cima, o repasse
de comentários REAL (pipeline.comentarios) instalado como no main: handler
depois do da casa, com a barreira da lane (orchestrator_fila.aguardar_lane).
O "Telegram" do canal de destino guarda posts e RESPOSTAS (reply_to).
Tempo: datas do Telegram nas mensagens e `envelhecer` no banco; prazos do
lote em escala de teste — nenhum sleep longo.

A regra (Léo, 09/11/2026), uma por teste:
  01  duas seguradas + "Precin nos monitores" (solto) → as duas soltam pelo
      sinal da própria fonte, dois posts, UMA resposta, no último post
  02  marcado solta só o respondido
  03  genérico solto ("Precinho!") vai só para a oferta imediata, não para o
      lote; sem sinal não sai; informação aceita não solta (e não responde
      com alvo pendente)
  04  sinais negativos, negados, pergunta, autopromoção, link, loja que não
      converte: nada solta, nada responde; depois um positivo ainda solta
  05  janela de 5 min da curadoria pelas DATAS DO TELEGRAM: o lote de 10 min
      não a alarga; 299 s solta, 301 s não; limite exato no banco
  06  Fada e Nerd exatos: o sinal é local (não solta o mesmo produto de
      outra fonte, não grava aval); o Nerd solta pela identidade; o Fada
      publica e é aval; o Nerd nunca comenta
  07  loja que não converte: não publica e não responde (sozinha ou no lote)
  08  âncora mais antiga não recebe resposta antes do alvo mais novo
      (positivo: só o novo; não positivo: espera o novo vencer)
  09  barreira: comentário que chega com a oferta ainda no pipeline espera
  10  dona do lote: Promotom primeiro; Fumotom depois (mesmos posts por
      dedupe) bloqueado; segundo comentário distinto do Promotom passa;
      reprocessar não duplica; mesmo texto não repete
  11  corrida simultânea entre fontes: um vencedor, o outro recebe
      LOTE_DE_OUTRA_FONTE (threads no banco e tarefas no pipeline)
  12  reinício: dona e idempotência persistem (conexão do banco reaberta)
  13  lote independente aceita outra fonte (nada é bloqueio global)
  14  apagada antes do sinal, post apagado, post fundido (resposta ao
      sobrevivente, nunca ao fundido) e fusão durante a espera do lock
  15  encerrar(): fecha a admissão, a espera desiste, o envio travado é
      cancelado e aguardado, nada órfão; idempotente
  16  main: barreira injetada depois dos handlers; encerrar antes da
      curadoria, HTTP, Telegram e banco — também sem drain convergente
  17  exceções preservadas: destaque no texto e retorno passam na hora; o
      comentário sobre eles responde normal e não mexe na curadoria
  18  post publicado com a EDIÇÃO pendente na curadoria (a fonte trocou o
      produto): o sinal solta a edição e a resposta só sai depois dela;
      sinal não positivo espera a edição vencer
  19  curadoria em SOMBRA (só registra; a mensagem segue): a linha `retida`
      não segura a resposta
  20  falhas: banco fora na leitura da curadoria é PENDENTE (nunca "não
      publicado"); curadoria DESLIGADA ou encerrada não solta nada pelo sinal
  21  o "Precinho" do SAMUEL é AVAL (Léo, 14/12/2026): solta a segurada do
      mesmo produto do Promotom e do Fumotom → UM post, com o texto de quem
      cria; a mensagem do Samuel chega DEPOIS e acha o post; vale para a que
      chegar até 300 s depois; a mensagem do Samuel SEM comentário não solta
      nada; outro produto e fora da janela ficam
  22  ordem da soltura (casos reais 08/12 e 12/12: Nerd soltou Samuel +
      Promotom juntos e o Samuel, primeiro pela ordem do banco, criava o
      post): a fonte só imagem sai depois, acha o post de quem cria e se liga
      a ele — nunca CRIACAO_RESERVADA

    python3 tests/test_comentarios_curadoria.py
"""
from __future__ import annotations

import ast
import asyncio
import datetime as dt
import logging
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_curadoria as tc                                    # noqa: E402 — o mundo real

from telethon import events as tl_events                       # noqa: E402
from telethon.tl import types                                  # noqa: E402

from _harness_e5 import ler_fonte, rodar                       # noqa: E402

import client as modulo_client                                 # noqa: E402
import config                                                  # noqa: E402
import database_comentarios as dbcom                           # noqa: E402
import database_curadoria as dbc                               # noqa: E402
import globals as g                                            # noqa: E402
from database_conexao import _db, _fechar_db, _init_db         # noqa: E402
from database_posts import db_fundir_posts                     # noqa: E402
from pipeline import (comentarios, convergencia, curadoria, exclusao,  # noqa: E402
                      orchestrator, orchestrator_fila, origem, origem_apagada)
from pipeline import orchestrator_pipeline as op               # noqa: E402

CHAT, PEER = tc.CHAT, tc.PEER


# ─────────────────────────────────────────────────────────────────
# O canal de destino também recebe RESPOSTAS (saida.responder)
# ─────────────────────────────────────────────────────────────────
class MundoC(tc.Mundo):
    def __init__(self):
        super().__init__()
        self.respostas = []                 # (post respondido, texto)
        self.travar = None                  # asyncio.Event: envio de resposta pendurado
        self.ordem = []                     # ("edicao"|"resposta", post) na ordem do canal
        self.latencia = 0.0                 # o Telegram demora a aceitar o post (s)

    async def edit_message(self, dest, msg_id, texto, parse_mode=None, file=None):
        self.ordem.append(("edicao", int(msg_id)))
        return await super().edit_message(dest, msg_id, texto, parse_mode, file)

    async def send_message(self, dest, texto, parse_mode=None, link_preview=None,
                           reply_to=None, silent=None):
        if reply_to is None:
            if self.latencia:
                await asyncio.sleep(self.latencia)          # rede: o pipeline suspende
            return await super().send_message(dest, texto, parse_mode, link_preview)
        if self.travar is not None:
            await self.travar.wait()        # o Telegram não responde
        tc._POST["n"] += 1
        self.respostas.append((int(reply_to), texto))
        self.ordem.append(("resposta", int(reply_to)))
        return tc._Msg(tc._POST["n"])

    def on(self, builder):                  # client.on, como o Telethon
        def registrar(cb):
            self.handlers.append((cb, builder))
            return cb
        return registrar


DESFECHOS: dict = {}                       # id do comentário → [desfecho de cada tarefa]


def _anotar(mid):
    def cb(t):
        if t.cancelled():
            d = "cancelada"
        elif t.exception() is not None:
            d = f"excecao:{type(t.exception()).__name__}"
        else:
            d = t.result()
        DESFECHOS.setdefault(mid, []).append(d)
    return cb


async def drenar():
    for _ in range(400):
        pend = [t for t in list(g._buf) if isinstance(t, asyncio.Task) and not t.done()]
        pend += [t for t in list(curadoria._TAREFAS) if not t.done()]
        pend += [t for t in list(comentarios._TAREFAS) if not t.done()]
        if not pend:
            return
        await asyncio.gather(*pend, return_exceptions=True)


def _limpar():
    tc._limpar_curadoria()
    with _db() as db:
        for t in ("curadoria_sinal", "comentario_repasse", "comentario_dono",
                  "comentario_lote"):
            db.execute(f"DELETE FROM {t}")


def cenario(corpo, prazo=3.0, passos=(0.0, 0.02), modo="ATIVO"):
    """O mundo do test_curadoria + comentários instalados como no main."""
    async def _run():
        g._init_globals()
        g._encerrando = False
        for pool in (exclusao._IDENTITY_LOCKS, exclusao._IDENTITY_LOCKS_TS,
                     exclusao._POST_LOCKS, exclusao._POST_LOCKS_TS,
                     origem._LOCKS, origem._LOCKS_TS):
            pool.clear()
        origem._LOCKS_LCK = asyncio.Lock()
        convergencia._EM_CURSO.clear()
        _limpar()
        DESFECHOS.clear()
        comentarios._RECENTES.clear()
        mundo = MundoC()
        modulo_client.client = mundo
        orig = (op.normalizar, curadoria._identificar, config.CURADORIA_MODO,
                comentarios.ESPERA_LOTE_S, comentarios.PASSOS_S)
        op.normalizar = tc._normalizar_falso
        curadoria._identificar = tc._identificar_falso
        config.CURADORIA_MODO = modo
        comentarios.ESPERA_LOTE_S, comentarios.PASSOS_S = prazo, passos
        try:
            curadoria.instalar(mundo, tc.FONTES, tc.AVAIS, orchestrator.processar,
                               barreira=orchestrator_fila.aguardar_lane)
            comentarios.instalar(mundo, tc.FONTES, barreira=orchestrator_fila.aguardar_lane)
            await corpo(mundo)
            await drenar()
        finally:
            await comentarios.encerrar()
            await curadoria.encerrar()
            (op.normalizar, curadoria._identificar, config.CURADORIA_MODO,
             comentarios.ESPERA_LOTE_S, comentarios.PASSOS_S) = orig
        return mundo
    return asyncio.run(_run())


# ─────────────────────────────────────────────────────────────────
# Mensagens da fonte: o Telegram entrega a cada handler, na ordem do main
# (_registrar_handlers → processar; depois comentarios)
# ─────────────────────────────────────────────────────────────────
async def entregar(m):
    ev = tl_events.NewMessage.Event(m)
    await orchestrator.processar(ev)
    antes = set(comentarios._TAREFAS)
    res = comentarios.ao_receber(ev)
    for t in set(comentarios._TAREFAS) - antes:
        t.add_done_callback(_anotar(m.id))
    return res


async def oferta(mundo, canal, texto, idents, *, esperar=True, idade_s=5.0):
    """Oferta da fonte. `idents=None`: a normalização não acha produto que
    converta (loja que não converte) — o pipeline descarta."""
    mid = tc.novo_id()
    if idents is not None:
        tc.registrar_norm(canal, mid, texto, idents)
    m = tc.mensagem(canal, mid, texto, idade_s=idade_s)
    mundo.servidor[(PEER[canal], mid)] = m
    res = await entregar(m)
    assert res == "nao_e_resposta", res
    if esperar:
        await tc.drenar()
    return mid


def msg_comentario(canal, texto, alvo=None, *, data=None, idade_s=2.0, mid=None):
    m = types.Message(
        id=mid or tc.novo_id(), peer_id=types.PeerChannel(tc._IDS[canal]),
        date=data or (tc._agora() - dt.timedelta(seconds=idade_s)), message=texto, post=True,
        reply_to=types.MessageReplyHeader(reply_to_msg_id=alvo) if alvo else None)
    m._finish_init(tc.TC, {PEER[canal]: tc.ENT[canal]}, None)
    return m


async def comenta(mundo, canal, texto, alvo=None, **kw):
    m = msg_comentario(canal, texto, alvo, **kw)
    mundo.servidor[(PEER[canal], m.id)] = m
    return m, await entregar(m)


async def ate(cond, prazo=10.0):
    """Espera a CONDIÇÃO (não um tempo fixo): robusto em máquina lenta."""
    fim = time.monotonic() + prazo
    while not cond():
        if time.monotonic() > fim:
            raise AssertionError("condição não chegou no prazo")
        await asyncio.sleep(0.01)


def link(asin):
    return f"https://amzn.to/{asin}"


MON_LG = 'Monitor Gamer LG UltraGear 27GS60F 27" 180Hz IPS\n\nR$ 999'
MON_SS = 'Monitor Gamer Samsung Odyssey G5 32" 165Hz\n\nR$ 1299'
MON_AOC = "Monitor Gamer AOC 24G15N 180Hz\n\nR$ 699"
# Âncora NÃO vigiada com "monitor" no título (o comentário "nos monitores" a
# nomeia). Era o monitor comum, que deixou de passar em 17/12/2026 (decisão
# do Léo: todo monitor de computador e o suporte dele são vigiados); o
# monitor de ÁUDIO (caixa de som de estúdio, real do canal) continua passando.
MON_NAO_VIGIADO = "Monitores De Áudio Ativo Edifier R980t 24w Rms Home Studio\n\nR$ 499"


def tv(n):
    return f'Smart TV Philco {n} 50" 4K DLED\n\nR$ 1999'


async def monitor(mundo, canal, texto, asin, **kw):
    return await oferta(mundo, canal, f"{texto}\n{link(asin)}", tc.amz(asin), **kw)


# ─────────────────────────────────────────────────────────────────
# Leitura do banco
# ─────────────────────────────────────────────────────────────────
def sinais(canal):
    with _db() as db:
        return dict(db.execute("SELECT msg_id, sinal_id FROM curadoria_sinal WHERE chat=?",
                               (CHAT[canal],)).fetchall())


def n_avais():
    with _db() as db:
        return db.execute("SELECT COUNT(*) FROM curadoria_aval").fetchone()[0]


def donos():
    with _db() as db:
        return dict(db.execute("SELECT dest, chat FROM comentario_dono").fetchall())


def repasse(canal, mid):
    with _db() as db:
        return db.execute("SELECT dest, estado FROM comentario_repasse WHERE chat=? AND msg_id=?",
                          (CHAT[canal], mid)).fetchone()


def vinculo(canal, mid):
    return tc.vinculo(canal, mid)


# ══════════════════════════════════════════════════════════════════
def test_01_lote_precin_solta_as_duas_e_responde_uma_vez_no_ultimo(r):
    s = {}

    async def corpo(mundo):
        a = await monitor(mundo, "promotom", MON_LG, "B0LOTE0001")
        b = await monitor(mundo, "promotom", MON_SS, "B0LOTE0002")
        s["antes"] = (tc.posts(mundo), tc.retida("promotom", a), tc.retida("promotom", b))
        c, s["res"] = await comenta(mundo, "promotom", "Precin nos monitores")
        await drenar()
        s.update(posts=tc.posts(mundo), est=(tc.retida("promotom", a), tc.retida("promotom", b)),
                 va=vinculo("promotom", a), vb=vinculo("promotom", b),
                 resp=list(mundo.respostas), sinais=sinais("promotom"), avais=n_avais(),
                 donos=donos(), desf=DESFECHOS.get(c.id), a=a, b=b, c=c.id)
    cenario(corpo)
    r.check(s["antes"] == ([], "retida", "retida"), "01.as_duas_seguradas", str(s["antes"]))
    r.check(s["res"] == "agendado", "01.solto_agendado", s["res"])
    r.check(len(s["posts"]) == 2 and s["est"] == ("liberada", "liberada")
            and {s["va"], s["vb"]} == set(s["posts"]), "01.as_duas_soltas_dois_posts",
            str((s["posts"], s["est"], s["va"], s["vb"])))
    ultimo = max(s["va"], s["vb"])
    r.check(s["resp"] == [(ultimo, "Precin nos monitores")], "01.uma_resposta_no_ultimo",
            f"{s['resp']} ultimo={ultimo}")
    r.check(s["desf"] == ["enviado"], "01.desfecho_enviado", str(s["desf"]))
    r.check(s["sinais"] == {s["a"]: s["c"], s["b"]: s["c"]}, "01.soltura_registrada_pelo_sinal",
            str(s["sinais"]))
    r.check(s["avais"] == 0, "01.nao_simula_aval", str(s["avais"]))
    r.check(s["donos"] == {s["va"]: CHAT["promotom"], s["vb"]: CHAT["promotom"]},
            "01.dona_do_lote_inteiro", str(s["donos"]))


def test_02_marcado_solta_so_o_respondido(r):
    s = {}

    async def corpo(mundo):
        a = await monitor(mundo, "promotom", MON_LG, "B0MARC0001")
        b = await monitor(mundo, "promotom", MON_SS, "B0MARC0002")
        c, s["res"] = await comenta(mundo, "promotom", "Precinho", alvo=a)
        await drenar()
        s.update(posts=tc.posts(mundo), est=(tc.retida("promotom", a), tc.retida("promotom", b)),
                 va=vinculo("promotom", a), resp=list(mundo.respostas),
                 sinais=sinais("promotom"), a=a, c=c.id)
    cenario(corpo)
    r.check(s["res"] == "agendado" and s["est"] == ("liberada", "retida"),
            "02.so_o_respondido_solta", str((s["res"], s["est"])))
    r.check(s["posts"] == [s["va"]] and s["resp"] == [(s["va"], "Precinho")],
            "02.um_post_uma_resposta", str((s["posts"], s["resp"])))
    r.check(s["sinais"] == {s["a"]: s["c"]}, "02.sinal_so_do_respondido", str(s["sinais"]))


def test_03_generico_nao_solta_o_lote(r):
    s = {}

    async def corpo(mundo):
        a = await monitor(mundo, "promotom", MON_LG, "B0GENE0001")
        b = await monitor(mundo, "promotom", MON_SS, "B0GENE0002")
        c, s["res"] = await comenta(mundo, "promotom", "Precinho!")    # sem nomear: imediato
        await drenar()
        s.update(est=(tc.retida("promotom", a), tc.retida("promotom", b)),
                 vb=vinculo("promotom", b), posts=tc.posts(mundo), resp=list(mundo.respostas),
                 sinais=sinais("promotom"), b=b, c=c.id)
        # sem sinal: nada (a outra segurada continua segurada)
        _, s["bom_dia"] = await comenta(mundo, "promotom", "Bom dia pessoal")
        await drenar()
        s["nada"] = (len(tc.posts(mundo)), tc.retida("promotom", a), len(mundo.respostas))
    cenario(corpo)
    r.check(s["bom_dia"] == "recusado:sem_sinal_objetivo" and s["nada"] == (1, "retida", 1),
            "03.sem_sinal_nada", str(s["nada"]))
    r.check(s["res"] == "agendado" and s["est"] == ("retida", "liberada"),
            "03.generico_so_a_imediata", str((s["res"], s["est"])))
    r.check(s["posts"] == [s["vb"]] and s["resp"] == [(s["vb"], "Precinho!")]
            and s["sinais"] == {s["b"]: s["c"]}, "03.uma_resposta_na_imediata",
            str((s["posts"], s["resp"], s["sinais"])))
    # informação aceita (não positiva) sobre uma segurada: não solta e, com o
    # alvo pendente, não responde (prazo do lote vence: desfecho seguro)
    s2 = {}

    async def corpo2(mundo):
        a = await monitor(mundo, "promotom", MON_LG, "B0GENE0003")
        c, s2["res"] = await comenta(mundo, "promotom", "Pode usar várias vezes", alvo=a)
        await drenar()
        s2.update(est=tc.retida("promotom", a), posts=tc.posts(mundo),
                  resp=list(mundo.respostas), desf=DESFECHOS.get(c.id), sinais=sinais("promotom"))
    cenario(corpo2, prazo=0.2)
    r.check(s2["res"] == "agendado" and s2["est"] == "retida" and s2["sinais"] == {},
            "03.informacao_nao_solta", str(s2))
    r.check(s2["posts"] == [] and s2["resp"] == [] and s2["desf"] == ["indefinido"],
            "03.alvo_pendente_nao_responde", str(s2))


def test_04_negativos_nao_soltam(r):
    s = {}
    recusados = {
        "Não tá barato": "recusado:sinal_negado", "Não é precinho": "recusado:sinal_negado",
        "Kabum surtou": "recusado:loja_que_nao_converte",
        "Precin na KaBuM": "recusado:loja_que_nao_converte",
        "Alguém comprou?": "recusado:pergunta", "Fumotom pocando": "recusado:grupo_falando_de_si",
        "Precinho https://amzn.to/B0OUTRO01": "recusado:link",
    }
    aceitos_negativos = ("Esgotado", "Esgotou o precinho", "Acabou")

    async def corpo(mundo):
        a = await monitor(mundo, "promotom", MON_LG, "B0NEGA0001")
        s["recusas"] = {}
        for t in recusados:
            _, s["recusas"][t] = await comenta(mundo, "promotom", t, alvo=a)
        s["neg"] = []
        for t in aceitos_negativos:
            c, res = await comenta(mundo, "promotom", t, alvo=a)
            s["neg"].append((res, c.id))
        # solto negado nomeando o lote também não
        _, s["solto"] = await comenta(mundo, "promotom", "Não tá barato nos monitores")
        await drenar()
        s.update(est=tc.retida("promotom", a), posts=tc.posts(mundo),
                 resp=list(mundo.respostas), sinais=sinais("promotom"),
                 desf=[DESFECHOS.get(cid) for _, cid in s["neg"]])
        # nada foi "consumido": um positivo da fonte, dentro da janela, ainda solta
        c, _ = await comenta(mundo, "promotom", "Preção", alvo=a)
        await drenar()
        s.update(depois=(tc.retida("promotom", a), tc.posts(mundo), list(mundo.respostas)),
                 va=vinculo("promotom", a), c=c.id)
    cenario(corpo, prazo=0.2)
    r.check(s["recusas"] == recusados, "04.recusados_com_motivo", str(s["recusas"]))
    r.check(s["solto"] == "recusado:sinal_negado", "04.solto_negado", s["solto"])
    r.check([x for x, _ in s["neg"]] == ["agendado"] * 3 and s["desf"] == [["indefinido"]] * 3,
            "04.esgotado_nao_solta_e_espera_o_alvo", str((s["neg"], s["desf"])))
    r.check(s["est"] == "retida" and s["posts"] == [] and s["resp"] == [] and s["sinais"] == {},
            "04.nada_solta_nada_responde", str((s["est"], s["posts"], s["resp"], s["sinais"])))
    r.check(s["depois"] == ("liberada", [s["va"]], [(s["va"], "Preção")]),
            "04.positivo_depois_ainda_solta", str(s["depois"]))


def test_05_janela_de_5_min_pelas_datas_do_telegram(r):
    # A) o lote de 10 min do solto não alarga a janela da curadoria
    s = {}

    async def corpo(mundo):
        a = await monitor(mundo, "promotom", MON_LG, "B0JANE0001")
        b = await monitor(mundo, "promotom", MON_SS, "B0JANE0002")
        tc.envelhecer(mundo, "promotom", a, 330)       # fora dos 300 s, ainda na folga
        c, s["res"] = await comenta(mundo, "promotom", "Precin nos monitores")
        await ate(lambda: tc.retida("promotom", b) == "liberada" and len(tc.posts(mundo)) == 1)
        await asyncio.sleep(0.1)                       # o lote dá mais voltas: segue pendente
        s["durante"] = (tc.retida("promotom", a), tc.retida("promotom", b),
                        len(tc.posts(mundo)), list(mundo.respostas))
        tc.envelhecer(mundo, "promotom", a, 450)       # a segurada vence
        curadoria._expirar()
        await drenar()
        s.update(est=(tc.retida("promotom", a), tc.retida("promotom", b)),
                 vb=vinculo("promotom", b), posts=tc.posts(mundo), resp=list(mundo.respostas),
                 sinais=sinais("promotom"), b=b, c=c.id)
    cenario(corpo, prazo=5.0)
    r.check(s["durante"][:3] == ("retida", "liberada", 1) and s["durante"][3] == [],
            "05.fora_dos_300s_fica_e_nao_responde_com_pendente", str(s["durante"]))
    r.check(s["sinais"] == {s["b"]: s["c"]}, "05.so_a_de_dentro_da_janela_solta",
            str(s["sinais"]))
    r.check(s["est"] == ("expirada", "liberada") and s["posts"] == [s["vb"]]
            and s["resp"] == [(s["vb"], "Precin nos monitores")],
            "05.vencida_a_pendente_responde_no_publicado", str((s["est"], s["posts"], s["resp"])))
    # B) datas do TELEGRAM (o relógio local é o mesmo para os dois): o
    # comentário com data 301 s depois da oferta não solta; 299 s solta
    s2 = {}

    async def corpo2(mundo):
        a = await monitor(mundo, "promotom", MON_AOC, "B0JANE0003")
        data_a = mundo.servidor[(PEER["promotom"], a)].date
        c1, _ = await comenta(mundo, "promotom", "Precinho", alvo=a,
                              data=data_a + dt.timedelta(seconds=301))
        await drenar()
        s2["301"] = (tc.retida("promotom", a), list(mundo.respostas), DESFECHOS.get(c1.id))
        c2, _ = await comenta(mundo, "promotom", "Preção", alvo=a,
                              data=data_a + dt.timedelta(seconds=299))
        await drenar()
        s2["299"] = (tc.retida("promotom", a), list(mundo.respostas), DESFECHOS.get(c2.id))
        s2.update(va=vinculo("promotom", a), sinais=sinais("promotom"), a=a, c2=c2.id)
    cenario(corpo2, prazo=0.2)
    r.check(s2["301"] == ("retida", [], ["indefinido"]), "05.telegram_301s_nao_solta",
            str(s2["301"]))
    r.check(s2["299"] == ("liberada", [(s2["va"], "Preção")], ["enviado"])
            and s2["sinais"] == {s2["a"]: s2["c2"]}, "05.telegram_299s_solta", str(s2["299"]))
    # C) o limite exato no banco, nos dois sentidos; outro chat e linha que já
    # saiu de `retida` não mudam; idempotente (o primeiro sinal fica)
    _limpar()
    t0, agora = time.time() - 10, time.time()
    with _db() as db:
        for chat, mid, est in (("X", 1, "retida"), ("X", 2, "retida"), ("X", 3, "retida"),
                               ("X", 4, "retida"), ("Y", 1, "retida"), ("X", 5, "expirada")):
            db.execute("INSERT INTO curadoria_retida(chat,msg_id,tipo,categoria,ts,ts_ref,estado,"
                       "ts_estado) VALUES(?,?,?,?,?,?,?,?)",
                       (chat, mid, "nova", "monitor_gamer", t0, t0, est, t0))
    lib = dbc.db_curadoria_liberar_por_sinal
    res = {"+300": lib("X", [1], 91, t0 + 300, 300, agora),
           "+300.5": lib("X", [2], 92, t0 + 300.5, 300, agora),
           "-300": lib("X", [3], 93, t0 - 300, 300, agora),
           "-300.5": lib("X", [4], 94, t0 - 300.5, 300, agora),
           "expirada": lib("X", [5], 95, t0, 300, agora),
           "de_novo": lib("X", [1, 3], 99, t0, 300, agora)}
    ids = {k: [m for _, m, _, _ in v] for k, v in res.items()}
    r.check(ids == {"+300": [1], "+300.5": [], "-300": [3], "-300.5": [], "expirada": [],
                    "de_novo": []}, "05.limite_exato_no_banco", str(ids))
    with _db() as db:
        y = db.execute("SELECT estado FROM curadoria_retida WHERE chat='Y'").fetchone()[0]
        sin = dict(db.execute("SELECT msg_id, sinal_id FROM curadoria_sinal WHERE chat='X'"))
    r.check(y == "retida" and sin == {1: 91, 3: 93}, "05.outro_chat_intacto_e_idempotente",
            str((y, sin)))


def test_06_fada_e_nerd_exatos_sinal_local(r):
    s = {}

    async def corpo(mundo):
        gpu = "B0FADA0001"
        f = await tc.chega(mundo, "fumotom", tc.GPU, tc.amz(gpu))
        p = await tc.chega(mundo, "promotom", tc.GPU, tc.amz(gpu))
        # o sinal do Promotom solta a DELE; a do Fumotom (mesmo produto) fica
        c, _ = await comenta(mundo, "promotom", "Precinho", alvo=p)
        await drenar()
        s["sinal"] = (tc.retida("promotom", p), tc.retida("fumotom", f), len(tc.posts(mundo)),
                      n_avais(), sinais("fumotom"))
        vp = vinculo("promotom", p)
        # o Nerd (só aval, pela identidade exata) solta a do Fumotom → o mesmo post
        await tc.nerd(mundo, tc.GPU_NERD, tc.amz(gpu))
        await drenar()
        s["nerd"] = (tc.retida("fumotom", f), vinculo("fumotom", f) == vp,
                     len(tc.posts(mundo)))
        # o Fada publica normal e é aval da segurada do Samuel
        gpu2 = "B0FADA0002"
        sa = await tc.chega(mundo, "SamuelF3lipePromo", tc.GPU, tc.amz(gpu2))
        fa = await tc.chega(mundo, "fadapromos", tc.GPU_FADA, tc.amz(gpu2))
        s["fada"] = (tc.retida("SamuelF3lipePromo", sa), len(tc.posts(mundo)),
                     vinculo("SamuelF3lipePromo", sa) == vinculo("fadapromos", fa))
        # o comentário do Fada responde o post dele e não solta nada de ninguém
        q = await tc.chega(mundo, "promotom", tc.GPU, tc.amz("B0FADA0003"))
        _, s["fada_res"] = await comenta(mundo, "fadapromos", "Precinho", alvo=fa)
        await drenar()
        s["fada_coment"] = (list(mundo.respostas), vinculo("fadapromos", fa),
                            tc.retida("promotom", q), sinais("fadapromos"))
        # o Nerd nunca comenta
        nm = msg_comentario("nerdofertas", "Precinho", alvo=1)
        s["nerd_res"] = comentarios.ao_receber(tl_events.NewMessage.Event(nm))
        s.update(vp=vp, resp_promo=list(mundo.respostas)[0] if mundo.respostas else None)
    cenario(corpo)
    r.check(s["sinal"] == ("liberada", "retida", 1, 0, {}), "06.sinal_local_nao_e_aval",
            str(s["sinal"]))
    r.check(s["resp_promo"] == (s["vp"], "Precinho"), "06.resposta_no_post_do_promotom",
            str(s["resp_promo"]))
    r.check(s["nerd"] == ("liberada", True, 1), "06.nerd_exato_solta_no_mesmo_post",
            str(s["nerd"]))
    r.check(s["fada"] == ("liberada", 2, True), "06.fada_publica_e_e_aval", str(s["fada"]))
    resp, vfa, q_est, sin_fada = s["fada_coment"]
    r.check(s["fada_res"] == "agendado" and (vfa, "Precinho") in resp and q_est == "retida"
            and sin_fada == {}, "06.comentario_do_fada_so_no_post_dele",
            str((s["fada_res"], resp, vfa, q_est, sin_fada)))
    r.check(s["nerd_res"] == "fonte_fora", "06.nerd_nunca_comenta", s["nerd_res"])


def test_07_loja_que_nao_converte(r):
    s = {}
    kabum = "https://www.kabum.com.br/produto/123456"

    async def corpo(mundo):
        k = await oferta(mundo, "promotom", f"{MON_AOC}\n{kabum}", None)
        c1, s["marcado"] = await comenta(mundo, "promotom", "Precinho", alvo=k)
        await drenar()
        s["so_kabum"] = (tc.posts(mundo), list(mundo.respostas), DESFECHOS.get(c1.id),
                         tc.retida("promotom", k))
        # no lote com uma oferta que converte: só ela publica e recebe
        a = await monitor(mundo, "promotom", MON_LG, "B0KABU0001")
        k2 = await oferta(mundo, "promotom", f"{MON_SS}\n{kabum}", None)
        c2, _ = await comenta(mundo, "promotom", "Precin nos monitores")
        await drenar()
        s.update(lote=(tc.posts(mundo), list(mundo.respostas), DESFECHOS.get(c2.id)),
                 va=vinculo("promotom", a), vk2=vinculo("promotom", k2), sinais=sinais("promotom"),
                 a=a, c2=c2.id)
    cenario(corpo)
    r.check(s["marcado"] == "agendado" and s["so_kabum"] == ([], [], ["sem_destino"], None),
            "07.sem_destino_sem_resposta", str(s["so_kabum"]))
    r.check(s["lote"] == ([s["va"]], [(s["va"], "Precin nos monitores")], ["enviado"])
            and s["vk2"] is None and s["sinais"] == {s["a"]: s["c2"]},
            "07.no_lote_so_a_que_converte", str((s["lote"], s["vk2"], s["sinais"])))


def test_08_ancora_antiga_nao_responde_antes_do_alvo_novo(r):
    s = {}

    async def corpo(mundo):
        velho = await monitor(mundo, "promotom", MON_NAO_VIGIADO, "B0ANCO0001")   # não vigiado: sai
        novo = await monitor(mundo, "promotom", MON_LG, "B0ANCO0002")       # vigiado: segura
        s["antes"] = (len(tc.posts(mundo)), tc.retida("promotom", novo))
        await comenta(mundo, "promotom", "Precin nos monitores")
        await drenar()
        s.update(vv=vinculo("promotom", velho), vn=vinculo("promotom", novo),
                 resp=list(mundo.respostas))
    cenario(corpo)
    r.check(s["antes"] == (1, "retida"), "08.velho_publicado_novo_segurado", str(s["antes"]))
    r.check(s["resp"] == [(s["vn"], "Precin nos monitores")] and s["vn"] > s["vv"],
            "08.so_o_novo_recebe", str((s["resp"], s["vv"], s["vn"])))
    # não positivo: o novo continua segurado → nada sai enquanto pendente;
    # quando ele vence, a resposta vai ao publicado (o velho)
    s2 = {}

    async def corpo2(mundo):
        velho = await monitor(mundo, "promotom", MON_NAO_VIGIADO, "B0ANCO0003")
        novo = await monitor(mundo, "promotom", MON_SS, "B0ANCO0004")
        await comenta(mundo, "promotom", "Monitores esgotados")
        await asyncio.sleep(0.15)
        s2["durante"] = (list(mundo.respostas), tc.retida("promotom", novo))
        # a janela venceu e o expirador da curadoria AINDA não passou: a linha
        # segue `retida`, mas vencida não segura mais a resposta
        tc.envelhecer(mundo, "promotom", novo, 450)
        await drenar()
        s2.update(vv=vinculo("promotom", velho), resp=list(mundo.respostas),
                  est=tc.retida("promotom", novo))
    cenario(corpo2, prazo=5.0)
    r.check(s2["durante"] == ([], "retida"), "08.pendente_segura_a_resposta", str(s2["durante"]))
    r.check(s2["est"] == "retida" and s2["resp"] == [(s2["vv"], "Monitores esgotados")],
            "08.vencido_o_novo_responde_o_publicado", str((s2["est"], s2["resp"])))


def test_09_barreira_oferta_ainda_no_pipeline(r):
    """A oferta e o comentário chegam colados: o comentário espera a lane da
    fonte terminar a oferta (sem a barreira, ela pareceria "não publicada")."""
    s = {}

    async def corpo(mundo):
        mundo.latencia = 0.2                       # o envio do post leva tempo (rede)
        t = await oferta(mundo, "promotom", f"{tv('PTV50A')}\n{link('B0BARR0001')}",
                         tc.amz("B0BARR0001"), esperar=False)
        c, s["res"] = await comenta(mundo, "promotom", "Precinho", alvo=t)
        await asyncio.sleep(0.05)                  # a oferta está no meio do envio
        s["na_hora"] = (vinculo("promotom", t), list(mundo.respostas))
        await drenar()
        s.update(vt=vinculo("promotom", t), resp=list(mundo.respostas), desf=DESFECHOS.get(c.id))
    cenario(corpo)
    r.check(s["na_hora"] == (None, []), "09.oferta_ainda_no_pipeline", str(s["na_hora"]))
    r.check(s["resp"] == [(s["vt"], "Precinho")] and s["desf"] == ["enviado"],
            "09.espera_e_responde", str((s["resp"], s["desf"])))


def test_10_dona_do_lote(r):
    s = {}

    async def corpo(mundo):
        a = await monitor(mundo, "promotom", MON_LG, "B0DONO0001")
        b = await monitor(mundo, "promotom", MON_SS, "B0DONO0002")
        c1, _ = await comenta(mundo, "promotom", "Precin nos monitores")
        await drenar()
        va, vb = vinculo("promotom", a), vinculo("promotom", b)
        # o Fumotom manda os MESMOS monitores: seguram; o sinal dele solta as
        # DELE, que caem por dedupe nos mesmos posts — e não repassa nada
        f1 = await monitor(mundo, "fumotom", MON_LG, "B0DONO0001")
        f2 = await monitor(mundo, "fumotom", MON_SS, "B0DONO0002")
        c2, _ = await comenta(mundo, "fumotom", "Precin nos monitores")
        c3, _ = await comenta(mundo, "fumotom", "Corre!", alvo=f1)
        await drenar()
        s["fumotom"] = (tc.retida("fumotom", f1), tc.retida("fumotom", f2),
                        vinculo("fumotom", f1) == va, vinculo("fumotom", f2) == vb,
                        len(tc.posts(mundo)), DESFECHOS.get(c2.id), DESFECHOS.get(c3.id))
        # a dona comenta de novo, texto distinto, sobre um post do lote
        c4, _ = await comenta(mundo, "promotom", "Corre!", alvo=b)
        await drenar()
        # reprocessar o MESMO comentário (evento repetido) não duplica
        await entregar(c4)
        await drenar()
        await entregar(c1)
        await drenar()
        # mesmo texto da dona (outra mensagem) sobre o MESMO post não repete;
        # sobre o outro post do lote é outro produto: sai
        c5, _ = await comenta(mundo, "promotom", "CORRE!!", alvo=b)
        await drenar()
        c6, _ = await comenta(mundo, "promotom", "Corre!", alvo=a)
        await drenar()
        s.update(va=va, vb=vb, resp=list(mundo.respostas), donos=donos(),
                 desf={k: DESFECHOS.get(c.id) for k, c in
                       (("c1", c1), ("c4", c4), ("c5", c5), ("c6", c6))},
                 sinais_promo=len(sinais("promotom")), posts=len(tc.posts(mundo)))
    cenario(corpo)
    r.check(s["fumotom"][:5] == ("liberada", "liberada", True, True, 2),
            "10.fumotom_solta_as_dele_por_dedupe_nos_mesmos_posts", str(s["fumotom"]))
    r.check(s["fumotom"][5:] == (["lote_de_outra_fonte"], ["lote_de_outra_fonte"]),
            "10.fumotom_depois_bloqueado", str(s["fumotom"][5:]))
    r.check(s["resp"] == [(max(s["va"], s["vb"]), "Precin nos monitores"), (s["vb"], "Corre!"),
                          (s["va"], "Corre!")],
            "10.promotom_primeiro_e_segundo_distinto", str(s["resp"]))
    r.check(s["desf"] == {"c1": ["enviado", "repetido"], "c4": ["enviado", "repetido"],
                          "c5": ["mesmo_texto"], "c6": ["enviado"]},
            "10.reprocessar_nao_duplica_texto_igual_nao", str(s["desf"]))
    r.check(s["donos"] == {s["va"]: CHAT["promotom"], s["vb"]: CHAT["promotom"]}
            and s["sinais_promo"] == 2 and s["posts"] == 2, "10.dona_unica_e_nada_a_mais",
            str((s["donos"], s["sinais_promo"], s["posts"])))


def test_11_corrida_simultanea_entre_fontes(r):
    # A) threads no banco: duas fontes, o mesmo lote, ao mesmo tempo
    _limpar()
    rodadas, falhas = 25, []
    for i in range(rodadas):
        d1, d2, d3 = 700000 + 3 * i, 700001 + 3 * i, 700002 + 3 * i
        largada = threading.Barrier(2)
        res = {}

        def tenta(chat, mid, lote, dest):
            largada.wait()
            res[chat] = dbcom.db_comentario_reservar(chat, mid, lote, dest, "Precinho",
                                                     time.time())
        # lotes que se cruzam em d2: a perdedora não pode deixar dona em nada
        ts = [threading.Thread(target=tenta, args=("P", 1000 + i, [d1, d2], d2)),
              threading.Thread(target=tenta, args=("F", 2000 + i, [d2, d3], d3))]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        ganhou = [c for c, v in res.items() if v == dbcom.OK_RESERVA]
        perdeu = [c for c, v in res.items() if v == dbcom.LOTE_DE_OUTRA_FONTE]
        with _db() as db:
            dono = dict(db.execute("SELECT dest, chat FROM comentario_dono WHERE dest IN (?,?,?)",
                                   (d1, d2, d3)).fetchall())
        esperado = ({d1: "P", d2: "P"} if ganhou == ["P"] else {d2: "F", d3: "F"})
        if len(ganhou) != 1 or len(perdeu) != 1 or dono != esperado:
            falhas.append((i, res, dono))
    r.check(falhas == [], "11.threads_um_vencedor_perdedora_sem_rastro", str(falhas[:3]))
    # B) tarefas reais: o mesmo post (dedupe), as duas fontes comentam juntas
    s = {}

    async def corpo(mundo):
        p = await oferta(mundo, "promotom", f"{tv('PTV50B')}\n{link('B0CORR0001')}",
                         tc.amz("B0CORR0001"))
        f = await oferta(mundo, "fumotom", f"{tv('PTV50B')}\n{link('B0CORR0001')}",
                         tc.amz("B0CORR0001"))
        m1 = msg_comentario("promotom", "Precinho", alvo=p)
        m2 = msg_comentario("fumotom", "Preção", alvo=f)
        await asyncio.gather(entregar(m1), entregar(m2))
        await drenar()
        s.update(vp=vinculo("promotom", p), mesmo=vinculo("fumotom", f) == vinculo("promotom", p),
                 resp=list(mundo.respostas),
                 desf=sorted(DESFECHOS.get(m1.id, []) + DESFECHOS.get(m2.id, [])),
                 donos=donos())
    cenario(corpo)
    r.check(s["mesmo"] and len(s["resp"]) == 1 and s["resp"][0][0] == s["vp"],
            "11.tarefas_uma_resposta", str((s["mesmo"], s["resp"])))
    r.check(s["desf"] == ["enviado", "lote_de_outra_fonte"], "11.estado_explicito_da_perdedora",
            str(s["desf"]))
    vencedora = CHAT["promotom"] if s["resp"][0][1] == "Precinho" else CHAT["fumotom"]
    r.check(s["donos"] == {s["vp"]: vencedora}, "11.dona_e_a_vencedora", str(s["donos"]))


def test_12_reinicio_preserva_dona_e_idempotencia(r):
    s = {}

    async def corpo(mundo):
        a = await monitor(mundo, "promotom", MON_LG, "B0REIN0001")
        b = await monitor(mundo, "promotom", MON_SS, "B0REIN0002")
        c1, _ = await comenta(mundo, "promotom", "Precin nos monitores")
        await drenar()
        c1m, _ = await comenta(mundo, "promotom", "Preção", alvo=b)
        await drenar()
        va, vb = vinculo("promotom", a), vinculo("promotom", b)
        # ── reinício: comentários encerram, a conexão do banco fecha e reabre,
        # a memória das fontes zera, o handler é instalado de novo
        await comentarios.encerrar()
        _fechar_db()
        _init_db()
        comentarios._RECENTES.clear()
        comentarios.instalar(mundo, tc.FONTES, barreira=orchestrator_fila.aguardar_lane)
        s["donos_pos"] = donos()
        # os mesmos comentários reentregues (o Telegram repete updates no
        # boot): o solto não tem mais a memória da fonte (nem agenda); o
        # marcado chega ao banco e é REPETIDO
        s["solto_de_novo"] = await entregar(c1)
        await entregar(c1m)
        await drenar()
        # outra fonte, mesmo produto, mesmo post: continua bloqueada
        f = await monitor(mundo, "fumotom", MON_LG, "B0REIN0001")
        c2, _ = await comenta(mundo, "fumotom", "Precinho", alvo=f)
        await drenar()
        # a dona, texto distinto: passa
        c3, _ = await comenta(mundo, "promotom", "Vai esgotar!", alvo=a)
        await drenar()
        s.update(va=va, vb=vb, resp=list(mundo.respostas), sinais=len(sinais("promotom")),
                 f=(tc.retida("fumotom", f), vinculo("fumotom", f) == va),
                 desf={k: DESFECHOS.get(c.id) for k, c in
                       (("c1", c1), ("c1m", c1m), ("c2", c2), ("c3", c3))},
                 posts=len(tc.posts(mundo)))
    cenario(corpo)
    r.check(s["donos_pos"] == {s["va"]: CHAT["promotom"], s["vb"]: CHAT["promotom"]},
            "12.dona_persistida", str(s["donos_pos"]))
    r.check(s["solto_de_novo"] == "solto_sem_alvo:lote_sem_post", "12.solto_sem_memoria_nao_sai",
            s["solto_de_novo"])
    r.check(s["desf"] == {"c1": ["enviado"], "c1m": ["enviado", "repetido"],
                          "c2": ["lote_de_outra_fonte"], "c3": ["enviado"]},
            "12.depois_do_reinicio", str(s["desf"]))
    r.check(s["resp"] == [(max(s["va"], s["vb"]), "Precin nos monitores"), (s["vb"], "Preção"),
                          (s["va"], "Vai esgotar!")]
            and s["sinais"] == 2 and s["f"] == ("liberada", True) and s["posts"] == 2,
            "12.sem_duplicar_post_resposta_ou_soltura", str((s["resp"], s["sinais"], s["f"])))


def test_13_lote_independente_aceita_outra_fonte(r):
    s = {}

    async def corpo(mundo):
        p = await oferta(mundo, "promotom", f"{tv('PTV50C')}\n{link('B0INDE0001')}",
                         tc.amz("B0INDE0001"))
        f = await oferta(mundo, "fumotom", f"{tv('PTV50C')}\n{link('B0INDE0001')}",
                         tc.amz("B0INDE0001"))
        await comenta(mundo, "promotom", "Precinho", alvo=p)
        await drenar()
        c2, _ = await comenta(mundo, "fumotom", "Preção", alvo=f)            # bloqueado
        await drenar()
        g2 = await oferta(mundo, "fumotom", f"{tv('PTV55D')}\n{link('B0INDE0002')}",
                          tc.amz("B0INDE0002"))
        c3, _ = await comenta(mundo, "fumotom", "Preção", alvo=g2)           # independente
        await drenar()
        s.update(vp=vinculo("promotom", p), vg=vinculo("fumotom", g2), resp=list(mundo.respostas),
                 desf=(DESFECHOS.get(c2.id), DESFECHOS.get(c3.id)), donos=donos())
    cenario(corpo)
    r.check(s["desf"] == (["lote_de_outra_fonte"], ["enviado"]), "13.bloqueio_so_no_lote_dividido",
            str(s["desf"]))
    r.check(s["resp"] == [(s["vp"], "Precinho"), (s["vg"], "Preção")]
            and s["donos"] == {s["vp"]: CHAT["promotom"], s["vg"]: CHAT["fumotom"]},
            "13.cada_lote_com_a_sua_dona", str((s["resp"], s["donos"])))


def test_14_apagada_e_fundida(r):
    s = {}

    async def corpo(mundo):
        # A) a fonte apagou a segurada antes do sinal: nada sai
        a = await monitor(mundo, "promotom", MON_LG, "B0APAG0001")
        await origem_apagada.apagadas(CHAT["promotom"], [a])
        c, _ = await comenta(mundo, "promotom", "Precinho", alvo=a)
        await drenar()
        s["A"] = (tc.retida("promotom", a), tc.posts(mundo), list(mundo.respostas),
                  DESFECHOS.get(c.id))
        # B) post publicado e depois apagado pela fonte: não responde
        t = await oferta(mundo, "promotom", f"{tv('PTV50E')}\n{link('B0APAG0002')}",
                         tc.amz("B0APAG0002"))
        vt = vinculo("promotom", t)
        await origem_apagada.apagadas(CHAT["promotom"], [t])
        await drenar()
        c, _ = await comenta(mundo, "promotom", "Precinho", alvo=t)
        await drenar()
        s["B"] = (list(mundo.respostas), DESFECHOS.get(c.id), vt in mundo.deletes)
        # C) post fundido: a resposta vai ao sobrevivente, nunca ao fundido
        t1 = await oferta(mundo, "promotom", f"{tv('PTV50F')}\n{link('B0FUND0001')}",
                          tc.amz("B0FUND0001"))
        t2 = await oferta(mundo, "promotom", f"{tv('PTV55F')}\n{link('B0FUND0002')}",
                          tc.amz("B0FUND0002"))
        v1, v2 = vinculo("promotom", t1), vinculo("promotom", t2)
        s["fundiu"] = db_fundir_posts(v2, [v1], time.time())
        c, _ = await comenta(mundo, "promotom", "Precinho", alvo=t1)
        await drenar()
        s["C"] = (v1, v2, list(mundo.respostas), DESFECHOS.get(c.id))
        # D) fundido DURANTE a espera do lock do post (a convergência o segura)
        t3 = await oferta(mundo, "promotom", f"{tv('PTV50G')}\n{link('B0FUND0003')}",
                          tc.amz("B0FUND0003"))
        t4 = await oferta(mundo, "promotom", f"{tv('PTV55G')}\n{link('B0FUND0004')}",
                          tc.amz("B0FUND0004"))
        v3, v4 = vinculo("promotom", t3), vinculo("promotom", t4)
        antes = len(mundo.respostas)
        lk = await exclusao.lock_post(v3)
        async with lk:
            c, _ = await comenta(mundo, "promotom", "Preção", alvo=t3)
            await ate(lambda: bool(getattr(lk, "_waiters", None)))   # a tarefa espera o lock
            db_fundir_posts(v4, [v3], time.time())
        await drenar()
        s["D"] = (list(mundo.respostas)[antes:], DESFECHOS.get(c.id))
    cenario(corpo)
    r.check(s["A"] == ("ausente", [], [], ["sem_destino"]), "14.apagada_antes_do_sinal",
            str(s["A"]))
    r.check(s["B"][0] == [] and s["B"][1] == ["sem_destino"] and s["B"][2],
            "14.post_apagado_nao_responde", str(s["B"]))
    v1, v2, resp, desf = s["C"]
    r.check(s["fundiu"] == [v1] and resp[-1:] == [(v2, "Precinho")]
            and all(d != v1 for d, _ in resp) and desf == ["enviado"],
            "14.fundido_responde_o_sobrevivente", str(s["C"]))
    r.check(s["D"] == ([], ["post_fora"]), "14.fundido_durante_a_espera", str(s["D"]))


def test_15_encerrar_sem_tarefa_orfa(r):
    s = {}

    async def corpo(mundo):
        a = await monitor(mundo, "promotom", MON_LG, "B0FIMM0001")
        c1, _ = await comenta(mundo, "promotom", "Esgotado", alvo=a)       # espera o alvo
        t = await oferta(mundo, "promotom", f"{tv('PTV50H')}\n{link('B0FIMM0002')}",
                         tc.amz("B0FIMM0002"))
        mundo.travar = asyncio.Event()                                       # nunca abre
        c2, _ = await comenta(mundo, "promotom", "Precinho", alvo=t)
        await ate(lambda: repasse("promotom", c2.id) is not None)       # reservou e pendurou
        tarefas = list(comentarios._TAREFAS)
        s["vivas"] = len([x for x in tarefas if not x.done()])
        t0 = time.monotonic()
        await comentarios.encerrar(prazo=0.2)
        s["levou"] = time.monotonic() - t0
        await asyncio.sleep(0)
        s.update(feitas=all(x.done() for x in tarefas), tarefas=set(comentarios._TAREFAS),
                 em_voo=set(comentarios._EM_VOO), desf=(DESFECHOS.get(c1.id), DESFECHOS.get(c2.id)),
                 rep=repasse("promotom", c2.id), resp=list(mundo.respostas))
        # admissão fechada: nada novo nasce; a corrotina recusada é fechada
        _, s["depois"] = await comenta(mundo, "promotom", "Preção", alvo=t)
        s["sem_nova"] = set(comentarios._TAREFAS)

        async def nada():
            return None
        coro = nada()
        s["agendar"] = comentarios._agendar(coro)
        s["coro_fechada"] = coro.cr_frame is None
        await comentarios.encerrar()                                          # idempotente
    cenario(corpo, prazo=60.0)
    r.check(s["vivas"] == 2, "15.duas_em_curso", str(s["vivas"]))
    r.check(s["levou"] < 2.0 and s["feitas"] and s["tarefas"] == set() and s["em_voo"] == set(),
            "15.nada_orfao", str((s["levou"], s["feitas"], s["tarefas"], s["em_voo"])))
    r.check(s["desf"] == (["indefinido"], ["cancelada"]), "15.espera_desiste_envio_cancelado",
            str(s["desf"]))
    r.check(s["rep"] is not None and s["rep"][1] == "reservado" and s["resp"] == [],
            "15.reservado_nao_reenvia", str((s["rep"], s["resp"])))
    r.check(s["depois"] == "encerrando" and s["sem_nova"] == set() and s["agendar"] is False
            and s["coro_fechada"], "15.admissao_fechada", str((s["depois"], s["agendar"])))


def test_16_main(r):
    arv = ast.parse(ler_fonte("main.py"))
    prep = next(n for n in ast.walk(arv)
                if isinstance(n, ast.AsyncFunctionDef) and n.name == "_preparar_processo")
    corpo = [ast.unparse(x) for x in prep.body]
    i_hd = corpo.index("_registrar_handlers(fontes)")
    i_cm = next(i for i, c in enumerate(corpo)
                if "comentarios.instalar(client, fontes, barreira=aguardar_lane)" in c)
    r.check(i_hd < i_cm, "16.barreira_injetada_depois_dos_handlers", str((i_hd, i_cm)))
    enc = next(n for n in ast.walk(arv)
               if isinstance(n, ast.AsyncFunctionDef) and n.name == "_encerrar")
    txt = [ast.unparse(x) for x in enc.body]

    def idx(trecho):
        return next(i for i, c in enumerate(txt) if trecho in c and "if " not in c[:3])
    r.check(idx("comentarios.encerrar") < idx("curadoria.encerrar")
            < idx("cliente_http._http_session.close") < idx("client.disconnect") < idx("_fechar_db"),
            "16.encerra_antes_dos_recursos")
    # drain que não converge: o ramo que retorna cedo também encerra os comentários
    ramo = next(n for n in enc.body if isinstance(n, ast.If)
                and "deadline vencido" in ast.unparse(n))
    corpo_ramo = [ast.unparse(x) for x in ramo.body]
    i_c = next(i for i, c in enumerate(corpo_ramo) if "comentarios.encerrar" in c)
    i_r = next(i for i, c in enumerate(corpo_ramo) if c.strip() == "return")
    r.check(i_c < i_r and not any(k in ast.unparse(ramo) for k in
                                  ("_fechar_db", "disconnect", "_http_session")),
            "16.sem_drain_convergente_tambem_encerra", str(corpo_ramo))


def test_17_excecoes_preservadas(r):
    s = {}

    async def corpo(mundo):
        a = await monitor(mundo, "promotom", "Precin! " + MON_LG, "B0EXCE0001")    # destaque
        b = await monitor(mundo, "promotom", "Voltou! " + MON_SS, "B0EXCE0002")    # retorno
        s["na_hora"] = (len(tc.posts(mundo)), tc.retida("promotom", a), tc.retida("promotom", b))
        c, _ = await comenta(mundo, "promotom", "Corre!")
        await drenar()
        s.update(vb=vinculo("promotom", b), resp=list(mundo.respostas), sinais=sinais("promotom"),
                 desf=DESFECHOS.get(c.id))
    cenario(corpo)
    r.check(s["na_hora"] == (2, None, None), "17.passam_na_hora_sem_curadoria", str(s["na_hora"]))
    r.check(s["resp"] == [(s["vb"], "Corre!")] and s["sinais"] == {} and s["desf"] == ["enviado"],
            "17.comentario_normal_sem_mexer_na_curadoria", str((s["resp"], s["sinais"])))


async def editar(mundo, canal, mid, texto, asin, idade_s=30.0):
    """A fonte EDITA a mensagem `mid` (o Telegram entrega a edição ao
    handler de edição da casa; comentários não ouvem edição)."""
    tc.registrar_norm(canal, mid, texto, tc.amz(asin))
    m = tc.mensagem(canal, mid, texto, idade_s=idade_s, editada=True)
    mundo.servidor[(PEER[canal], mid)] = m
    await orchestrator.processar(tl_events.MessageEdited.Event(m), is_edit=True)
    await tc.drenar()


def test_18_edicao_pendente_do_post_publicado(r):
    s = {}

    async def corpo(mundo):
        p = await monitor(mundo, "promotom", "Precin! " + MON_LG, "B0EDIT0001")   # exceção: sai
        vp = vinculo("promotom", p)
        await editar(mundo, "promotom", p, f"{MON_SS}\n{link('B0EDIT0002')}", "B0EDIT0002")
        s["pendente"] = (tc.linha("promotom", p), list(mundo.ordem))
        c, _ = await comenta(mundo, "promotom", "Preção", alvo=p)
        await drenar()
        s.update(vp=vp, linha=tc.linha("promotom", p), ordem=list(mundo.ordem),
                 desf=DESFECHOS.get(c.id), sinais=sinais("promotom"), p=p, c=c.id,
                 posts=len(tc.posts(mundo)))
    cenario(corpo)
    r.check(s["pendente"] == (("edicao", "retida"), []), "18.edicao_pendente_post_intacto",
            str(s["pendente"]))
    r.check(s["linha"] == ("edicao", "liberada") and s["sinais"] == {s["p"]: s["c"]}
            and s["posts"] == 1, "18.sinal_solta_a_edicao_no_mesmo_post",
            str((s["linha"], s["sinais"], s["posts"])))
    r.check(s["ordem"] == [("edicao", s["vp"]), ("resposta", s["vp"])] and s["desf"] == ["enviado"],
            "18.resposta_depois_da_edicao", str((s["ordem"], s["desf"])))
    # não positivo: a resposta espera a edição pendente vencer (o post fica
    # com o aprovado) e só então sai
    s2 = {}

    async def corpo2(mundo):
        p = await monitor(mundo, "promotom", "Precin! " + MON_LG, "B0EDIT0003")
        vp = vinculo("promotom", p)
        await editar(mundo, "promotom", p, f"{MON_SS}\n{link('B0EDIT0004')}", "B0EDIT0004")
        c, _ = await comenta(mundo, "promotom", "Esgotado", alvo=p)
        await asyncio.sleep(0.15)
        s2["durante"] = (list(mundo.ordem), tc.linha("promotom", p))
        tc.envelhecer(mundo, "promotom", p, 450)
        curadoria._expirar()
        await drenar()
        s2.update(vp=vp, ordem=list(mundo.ordem), linha=tc.linha("promotom", p),
                  desf=DESFECHOS.get(c.id))
    cenario(corpo2, prazo=5.0)
    r.check(s2["durante"] == ([], ("edicao", "retida")), "18.nao_positivo_espera",
            str(s2["durante"]))
    r.check(s2["ordem"] == [("resposta", s2["vp"])] and s2["linha"] == ("edicao", "expirada")
            and s2["desf"] == ["enviado"], "18.vencida_responde_o_post_aprovado",
            str((s2["ordem"], s2["linha"], s2["desf"])))


def test_19_sombra_nao_segura_a_resposta(r):
    s = {}

    async def corpo(mundo):
        a = await monitor(mundo, "promotom", MON_LG, "B0SOMB0001")
        s["sombra"] = (len(tc.posts(mundo)), tc.retida("promotom", a))
        c, _ = await comenta(mundo, "promotom", "Esgotado", alvo=a)
        await drenar()
        s.update(va=vinculo("promotom", a), resp=list(mundo.respostas), desf=DESFECHOS.get(c.id))
    cenario(corpo, prazo=5.0, modo="SOMBRA")
    r.check(s["sombra"] == (1, "retida"), "19.sombra_publica_e_registra", str(s["sombra"]))
    r.check(s["resp"] == [(s["va"], "Esgotado")] and s["desf"] == ["enviado"],
            "19.resposta_na_hora", str((s["resp"], s["desf"])))


def test_20_banco_fora_e_curadoria_desligada(r):
    # banco fora ao ler a curadoria: o alvo é PENDENTE (prazo vence →
    # nenhuma resposta), nunca "rodou sem virar post"
    s = {}

    async def corpo(mundo):
        t = await oferta(mundo, "promotom", f"{tv('PTV50J')}\n{link('B0FALH0001')}",
                         tc.amz("B0FALH0001"))
        orig = comentarios.db_curadoria_estado
        comentarios.db_curadoria_estado = lambda chat, mid: dbc.ERRO        # banco fora
        try:
            c1, _ = await comenta(mundo, "promotom", "Precinho", alvo=t)
            await drenar()
        finally:
            comentarios.db_curadoria_estado = orig
        s["fora"] = (list(mundo.respostas), DESFECHOS.get(c1.id))
        c2, _ = await comenta(mundo, "promotom", "Preção", alvo=t)       # banco de volta
        await drenar()
        s.update(vt=vinculo("promotom", t), volta=(list(mundo.respostas), DESFECHOS.get(c2.id)))
    cenario(corpo, prazo=0.2)
    r.check(s["fora"] == ([], ["indefinido"]), "20.banco_fora_e_pendente", str(s["fora"]))
    r.check(s["volta"] == ([(s["vt"], "Preção")], ["enviado"]), "20.banco_de_volta_responde",
            str(s["volta"]))
    # curadoria DESLIGADA, depois ENCERRADA: o sinal não solta nada
    s2 = {}

    async def corpo2(mundo):
        a = await monitor(mundo, "promotom", MON_LG, "B0FALH0002")
        b = await monitor(mundo, "promotom", MON_SS, "B0FALH0003")
        config.CURADORIA_MODO = "DESLIGADO"
        try:
            await comenta(mundo, "promotom", "Precinho", alvo=a)
            await drenar()
        finally:
            config.CURADORIA_MODO = "ATIVO"
        s2["desligada"] = (tc.retida("promotom", a), sinais("promotom"))
        await curadoria.encerrar()
        await comenta(mundo, "promotom", "Precinho", alvo=b)
        await drenar()
        s2.update(encerrada=(tc.retida("promotom", b), sinais("promotom")),
                  posts=tc.posts(mundo), resp=list(mundo.respostas))
    cenario(corpo2, prazo=0.2)
    r.check(s2["desligada"] == ("retida", {}), "20.desligada_nao_solta", str(s2["desligada"]))
    r.check(s2["encerrada"] == ("retida", {}) and s2["posts"] == [] and s2["resp"] == [],
            "20.encerrada_nao_solta", str(s2))


# ══════════════════════════════════════════════════════════════════
# 21–22  SAMUEL: o sinal é aval; a soltura da fonte só imagem vem depois
# ══════════════════════════════════════════════════════════════════
GPU_SAMUEL = tc.GPU + "\n\n⭐️ Ative por aqui para ajudar o grupo"


def _reservadas(chat):
    """Os ids da fonte que bateram no portão de criação (só imagem)."""
    return sorted(int(t.split("id=")[1].split()[0]) for t in LINHAS_ENVIO
                  if "[CRIACAO_RESERVADA]" in t and f"chat={chat}" in t)


class _Linhas(logging.Handler):
    def emit(self, rec):
        LINHAS_ENVIO.append(rec.getMessage())


LINHAS_ENVIO: list = []
logging.getLogger("ENVIO").addHandler(_Linhas())


def test_21_precinho_do_samuel_e_aval(r):
    """Decisão do Léo (14/12/2026): o Samuel é só imagem — a mensagem dele
    nunca vira post. O comentário positivo dele vira AVAL do produto (como o
    post do Nerd): solta a segurada do MESMO produto de quem cria. Sem
    comentário, nada: 215 das 309 seguradas do Promotom/Fumotom de 07–14/12
    tinham o mesmo produto no Samuel (ser aval por mensagem desmontaria a
    curadoria)."""
    s = {}
    LINHAS_ENVIO.clear()

    async def corpo(mundo):
        gpu = "B0SAMU0001"
        p = await tc.chega(mundo, "promotom", tc.GPU, tc.amz(gpu))
        f = await tc.chega(mundo, "fumotom", tc.GPU, tc.amz(gpu))
        outro = await tc.chega(mundo, "promotom", tc.GPU, tc.amz("B0SAMU0009"))
        velha = await tc.chega(mundo, "promotom", tc.GPU, tc.amz("B0SAMU0005"))
        tc.envelhecer(mundo, "promotom", velha, 400)
        sv = await tc.chega(mundo, "SamuelF3lipePromo", GPU_SAMUEL, tc.amz("B0SAMU0005"))
        sa = await tc.chega(mundo, "SamuelF3lipePromo", GPU_SAMUEL, tc.amz(gpu))
        # a mensagem do Samuel, sem comentário, não é aval de ninguém
        s["sem_comentario"] = (tc.retida("promotom", p), tc.retida("fumotom", f),
                               tc.retida("SamuelF3lipePromo", sa), tc.posts(mundo), n_avais())
        c, s["res"] = await comenta(mundo, "SamuelF3lipePromo", "Precinho", alvo=sa)
        c2, _ = await comenta(mundo, "SamuelF3lipePromo", "Precinho", alvo=sv)
        await drenar()
        post = tc.posts(mundo)
        s.update(posts=post, textos=[t for _, t in mundo.criados],
                 est=(tc.retida("promotom", p), tc.retida("fumotom", f),
                      tc.retida("SamuelF3lipePromo", sa)),
                 vinc=(vinculo("promotom", p), vinculo("fumotom", f),
                       vinculo("SamuelF3lipePromo", sa)),
                 ficam=(tc.retida("promotom", outro), tc.retida("promotom", velha)),
                 resp=list(mundo.respostas), avais=n_avais(),
                 reservadas=_reservadas(CHAT["SamuelF3lipePromo"]), sa=sa)
        # o aval vale para a que chegar DEPOIS, dentro da janela (como o do Nerd)
        f2 = await tc.chega(mundo, "fumotom", tc.GPU + "\n\nNo Pix", tc.amz(gpu))
        s["depois"] = tc.retida("fumotom", f2)
    cenario(corpo)
    r.check(s["sem_comentario"] == ("retida", "retida", "retida", [], 0),
            "21.mensagem_do_samuel_sozinha_nao_e_aval", str(s["sem_comentario"]))
    r.check(s["res"] == "agendado" and s["est"] == ("liberada", "liberada", "liberada"),
            "21.precinho_solta_promotom_fumotom_e_samuel", str((s["res"], s["est"])))
    post = (s["posts"][:1] or [None])[0]
    r.check(len(s["posts"]) == 1 and s["vinc"] == (post,) * 3,
            "21.um_post_e_o_samuel_ligado_a_ele", str((s["posts"], s["vinc"])))
    r.check(s["textos"] and "Ative por aqui" not in s["textos"][0],
            "21.o_texto_e_de_quem_cria_nunca_do_samuel", str(s["textos"]))
    r.check(s["sa"] not in s["reservadas"], "21.samuel_nao_bateu_no_portao_de_criacao",
            str(s["reservadas"]))
    r.check(s["ficam"] == ("retida", "retida"), "21.outro_produto_e_fora_da_janela_ficam",
            str(s["ficam"]))
    r.check(s["avais"] >= 1 and s["depois"] == "liberada",
            "21.vale_para_a_que_chega_depois_na_janela", str((s["avais"], s["depois"])))
    r.check(post is not None and s["resp"] == [(post, "Precinho")],
            "21.comentario_responde_o_post",
            str(s["resp"]))


def test_22_fonte_so_imagem_sai_depois_de_quem_cria(r):
    """Casos reais: 08/12 15:47 UTC (Nerd 158995 soltou Samuel 132338 +
    Promotom 117139) e 12/12 03:12 UTC (Nerd 159556: Samuel 132902 +
    Promotom 117477). O banco devolve as soltas pelo id do chat — o Samuel
    antes do Promotom e do Fumotom —, ele chegava primeiro e criava o post;
    com a regra de fontes (o Samuel só imagem), batia no portão de criação e
    a imagem dele se perdia. Agora sai depois e acha o post."""
    s = {}
    LINHAS_ENVIO.clear()

    async def corpo(mundo):
        gpu, gpu2 = "B0ORDE0001", "B0ORDE0002"
        sa = await tc.chega(mundo, "SamuelF3lipePromo", GPU_SAMUEL, tc.amz(gpu))
        p = await tc.chega(mundo, "promotom", tc.GPU, tc.amz(gpu))
        await tc.nerd(mundo, tc.GPU_NERD, tc.amz(gpu))
        sm = await tc.chega(mundo, "SamuelF3lipePromo", GPU_SAMUEL, tc.amz(gpu2))
        f = await tc.chega(mundo, "fumotom", tc.GPU, tc.amz(gpu2))
        await tc.nerd(mundo, tc.GPU_NERD, tc.amz(gpu2))
        await drenar()
        s.update(posts=tc.posts(mundo),
                 gpu=(vinculo("promotom", p), vinculo("SamuelF3lipePromo", sa)),
                 gpu2=(vinculo("fumotom", f), vinculo("SamuelF3lipePromo", sm)),
                 est=(tc.retida("promotom", p), tc.retida("SamuelF3lipePromo", sa),
                      tc.retida("fumotom", f), tc.retida("SamuelF3lipePromo", sm)),
                 reservadas=_reservadas(CHAT["SamuelF3lipePromo"]), ids=(sa, sm))
    cenario(corpo)
    r.check(s["est"] == ("liberada",) * 4, "22.o_nerd_solta_as_quatro", str(s["est"]))
    r.check(len(s["posts"]) == 2, "22.dois_posts_de_quem_cria", str(s["posts"]))
    r.check(s["gpu"][0] and s["gpu"][1] == s["gpu"][0], "22.samuel_acha_o_post_do_promotom",
            str(s["gpu"]))
    r.check(s["gpu2"][0] and s["gpu2"][1] == s["gpu2"][0], "22.samuel_acha_o_post_do_fumotom",
            str(s["gpu2"]))
    r.check(not set(s["ids"]) & set(s["reservadas"]), "22.nunca_criacao_reservada",
            str(s["reservadas"]))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "COMENTÁRIOS × CURADORIA × LOTE · árvore real"))
