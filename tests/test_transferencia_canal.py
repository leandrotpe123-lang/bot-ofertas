"""
MUDANÇA DE CANAL RECUPERÁVEL (revisão da MR !58) — pipeline.transferencia.

A FALHA (revisão): a mudança de canal copiava o post para o canal novo,
apagava o antigo no Telegram e SÓ ENTÃO trocava a chave no banco
(db_mover_post). Se a troca falhasse depois da exclusão confirmada, a
mensagem nova existia e o banco seguia apontando para a antiga — que não
existe: a edição, o comentário e a exclusão seguintes iam para o vazio, e a
conferência tomaria o post por apagado pelo dono.

O CASO: o 46738 (12/12/2026) — a campanha /m/ da Fada dos Cupons (19409),
que vive no canal de cupons, vira PRODUTO pela edição do líder (Fada
Promoções 15945) e muda para o principal. Caminho REAL: enriquecer →
montar → publicacao.enviar, SQLite real em arquivo, Telegram falso com os
dois canais (tests/test_espelho_cupons.Cliente).

  T01  sem falha: copia, apaga com prova, troca a chave; o diário fecha
  T02  A FALHA REAL — db_mover_post devolve False depois da cópia e da
       exclusão provada: estado intermediário (uma mensagem só, no canal
       novo; o banco na chave antiga; o diário em 'apagada'; a rota
       desviada), a conferência não julga, a EDIÇÃO e o COMENTÁRIO vão à
       mensagem que existe; a retomada troca a chave; depois dela, a edição,
       o comentário e a EXCLUSÃO DO DONO acham o post certo
  T03  a mesma falha com db_mover_post LEVANTANDO exceção
  T04  pendente, as fontes apagam: a remoção sai da mensagem que existe; a
       retomada fecha o diário; nada órfão
  T05  REINÍCIO na fase 'apagada': sem `carregar` a rota iria ao vazio; com
       ele (o boot), a edição vai à mensagem que existe; a retomada conclui
  T06  REINÍCIO na fase 'copiada' com o antigo JÁ apagado (queda logo
       depois do delete): a retomada lê o antigo (sumido) e conclui
  T07  REINÍCIO na fase 'copiada' com o antigo AINDA no ar (queda antes do
       delete): a cópia sai, o post fica; a próxima escrita muda de novo
  T08  REINÍCIO na fase 'pedida' com a cópia já no canal novo (queda antes
       do registro dela): a órfã é achada pela assinatura e sai; o post do
       banco com o MESMO texto e a mensagem de outro texto ficam
  T09  o banco não registra a cópia ('copiada'): o antigo NÃO sai, a cópia
       sai, o post fica
  T10  o banco não abre o diário: nenhum passo no Telegram
  T11  exclusão sem resposta: o antigo no ar → desfaz; o antigo sumido (a
       resposta se perdeu) → conclui
  T12  exclusão com pts_count 0 (o DONO apagou o antigo entre a leitura e a
       exclusão): a cópia sai — não ressuscita — e a conferência por id é
       chamada
  T13  idempotência: retomar duas vezes; db_mover_post repetido; com a
       mudança ainda pendente, a escrita seguinte não abre outra
  T14  a conferência PERIÓDICA (post_apagado.conferir) retoma a mudança
       antes de conferir; o dono que apagou a mensagem nova durante a
       pendência é visto depois, na chave certa
  T15  a conferência por id que esperava o lock do post quando a mudança
       ficou pendente: a guarda sob o lock segura
  T16  a ausência do antigo só vale lida DUAS vezes: uma leitura vazia não
       conclui a mudança (o antigo no ar ficaria duplicado)
  T17  sem a leitura do banco, a busca da cópia órfã não retira nada (nem o
       post do banco com o mesmo texto); com o banco de volta, só a órfã
  T18  o dono apagou o antigo (pts_count 0) e a 1ª retirada da cópia falhou:
       o DESFAZER fica no diário e a retomada — no mesmo processo ou depois
       de um reinício — tira a cópia; o post não ressuscita no outro canal
  T19  substituição com mídia (a seguidora edita para o produto com foto e
       evolui exigindo a imagem): reenvia no canal onde o post vive e a
       transferência recuperável o leva ao principal
  T20  o boot (main._preparar_processo) refaz a rota antes dos handlers

    python tests/test_transferencia_canal.py
"""
import asyncio
import os
import sqlite3
import sys
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_espelho_cupons as E                                 # noqa: E402
import test_canais_separados as S                               # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402

import globals as g                                             # noqa: E402
from database import (_init_db, db_get_post, db_mover_post,     # noqa: E402
                      db_registrar_post, db_transferencia, db_transferencias)
from database_conexao import _db, _fechar_db                    # noqa: E402
from pipeline import (apagados_pelo_worker, canais, convergencia,  # noqa: E402
                      exclusao, origem_apagada, post_apagado, saida, transferencia)

CANAL, PRINCIPAL = E.CANAL, E.GRUPO_DESTINO
transferencia._CONFIRMAR_S = 0.0
post_apagado._CONFIRMAR_S = 0.0

PRODUTO = "🔥 Fone Bluetooth X\n\n💵 {}\n\nhttps://s.shopee.com.br/1c"
_MOVER_REAL = transferencia.db_mover_post


# ── Telegram falso: leitura em lote, últimas N e resposta (reply_to) ──
def _cliente():
    c = E.Cliente()
    um = c.get_messages

    async def get_messages(dest, ids=None, limit=None):
        await asyncio.sleep(0)
        if limit is not None:
            ms = sorted((m for (d, _i), m in c.msgs.items() if d == dest), key=lambda m: -m.id)
            return ms[:limit]
        if isinstance(ids, (list, tuple)):
            return [await um(dest, ids=i) for i in ids]
        return await um(dest, ids=ids)
    c.get_messages = get_messages
    c.respostas = []
    envia = c.send_message

    async def send_message(dest, texto, parse_mode="md", link_preview=None,
                           formatting_entities=None, reply_to=None, silent=None):
        if reply_to is not None:                 # o comentário: não é post
            c.respostas.append((dest, reply_to, texto))
            return types.SimpleNamespace(id=990000 + len(c.respostas))
        return await envia(dest, texto, parse_mode=parse_mode, link_preview=link_preview,
                           formatting_entities=formatting_entities)
    c.send_message = send_message
    return c


class _Falha:
    """db_mover_post que falha: devolve False ou levanta (banco fora)."""

    def __init__(self, modo="false"):
        self.modo, self.n = modo, 0

    def __call__(self, antiga, nova):
        self.n += 1
        if self.modo == "excecao":
            raise sqlite3.OperationalError("disk I/O error")
        return False


def _n1():
    return S._campanha(S.FADA_CUPONS, S.CAMPANHA_19409)


def _n2():
    return S._campanha(S.FADA_PROMOS, S.CAMPANHA_15945)


async def _campanha_no_canal_de_cupons(c):
    """O 46738 até a véspera: a campanha /m/ vive no canal de cupons."""
    n1, n2 = _n1(), _n2()
    await E.pub(n1, score=4)
    await E.pub(n2, score=8)                     # o líder: Fada Promoções
    await E.drenar()
    return n1, n2, E.principal_de(c, n1)


async def _edicao_do_lider(n2, preco):
    """A edição do líder que torna o post PRODUTO (o 46738)."""
    await E.pub(S._produto(S.FADA_PROMOS, PRODUTO.format(preco), msg_id=n2.msg_id),
                is_edit=True)
    await E.drenar()


def _textos(c, canal):
    return {i: m.message for i, m in c.no_canal(canal).items()}


def _foto(c, antiga):
    return {"principal": _textos(c, PRINCIPAL), "cupons": _textos(c, CANAL),
            "banco_antiga": db_get_post(antiga) is not None,
            "diario": db_transferencia(antiga),
            "rota": (canais.canal(antiga), canais.real(antiga))}


def _reiniciar():
    """Um processo novo: o banco reaberto do ARQUIVO e a memória do
    processo vazia (diário em curso, desvio, anotações do worker, mídia)."""
    _fechar_db()
    _init_db()
    transferencia._EM_CURSO.clear()
    canais._DESVIO.clear()
    apagados_pelo_worker._ANOTADOS.clear()
    g._MIDIA_ACEITA.clear()


def _sem_orfa(c, chaves_do_banco):
    """Toda mensagem dos dois canais é um post do banco (pela chave)."""
    no_ar = {k for k in E.publicados(c)}
    return no_ar <= set(chaves_do_banco), sorted(no_ar - set(chaves_do_banco))


def _chaves_vivas():
    with _db() as db:
        return [r[0] for r in db.execute("SELECT msg_id_dest FROM post_estado"
                                         " WHERE fused_into IS NULL")]


async def _morre_depois(coro):
    """A queda do processo: a task é cancelada no passo seguinte."""
    try:
        await coro
    except asyncio.CancelledError:
        return True
    return False


# ── T01 ────────────────────────────────────────────────────────────
def test_T01_sem_falha_o_diario_fecha(r):
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        await _edicao_do_lider(n2, "R$ 99")
        out["antiga"], out["nova"] = antiga, E.principal_de(c, n2)
        out["diario"] = db_transferencias()
        out["rota"] = dict(canais._DESVIO)
    c = E.cenario(corpo, cli=_cliente())
    r.check(out["antiga"] < 0 < out["nova"], "T01.mudou_para_o_principal",
            f"{out['antiga']} → {out['nova']}")
    r.check(out["diario"] == [] and out["rota"] == {}, "T01.diario_e_rota_vazios",
            f"{out['diario']} {out['rota']}")
    r.check(not c.no_canal(CANAL) and len(c.no_canal(PRINCIPAL)) == 1,
            "T01.uma_mensagem_so_no_principal")


# ── T02 ────────────────────────────────────────────────────────────
def _falha_real(modo):
    out = {}

    async def corpo(c):
        n1, n2, antiga = await _campanha_no_canal_de_cupons(c)
        out["antiga"] = antiga
        g.midia_aceita_set(antiga, "k-midia-46738")       # a mídia aceita do post
        falha = _Falha(modo)
        transferencia.db_mover_post = falha
        try:
            await _edicao_do_lider(n2, "R$ 99")            # 1. cópia 2. exclusão provada 3. falha
            out["falhas"] = falha.n
            out["meio"] = _foto(c, antiga)
            nova_real = next(iter(c.no_canal(PRINCIPAL)), None)
            out["nova"] = canais.chave(canais.PRINCIPAL, nova_real) if nova_real else None
            out["origem_meio"] = E.principal_de(c, n2)
            # a conferência não julga o post em transferência — nem depois de
            # a anotação "o worker apagou" vencer (15 min): é a guarda da
            # mudança pendente, não a anotação, que segura
            apagados_pelo_worker._ANOTADOS.clear()
            out["um"] = (await post_apagado._um(antiga))[0]
            out["confirmar"] = await post_apagado.confirmar([antiga], "TESTE")
            out["vivo_meio"] = (db_get_post(antiga) or {}).get("delete_status")
            # EDIÇÃO pendente: vai à mensagem que existe (a escrita tenta fechar, falha de novo)
            ops_cupons = len(c.ops_em(CANAL))
            await _edicao_do_lider(n2, "R$ 89")
            out["edicao_meio"] = _textos(c, PRINCIPAL)
            out["cupons_intocado"] = c.ops_em(CANAL)[ops_cupons:]
            out["falhas_2"] = falha.n
            # COMENTÁRIO pendente: responde à mensagem que existe
            await saida.responder(antiga, "Esgotou")
            out["resposta_meio"] = list(c.respostas)
            out["orfa_meio"] = _sem_orfa(c, _chaves_vivas() + [out["nova"]])
        finally:
            transferencia.db_mover_post = _MOVER_REAL
        # RETOMADA (o banco voltou)
        out["retomada"] = await transferencia.retomar()
        out["depois"] = _foto(c, antiga)
        out["banco_nova"] = db_get_post(out["nova"])
        out["origens"] = (E.principal_de(c, n1), E.principal_de(c, n2))
        out["midia"] = (g.midia_aceita_get(antiga), g.midia_aceita_get(out["nova"]))
        # depois: edição, comentário e EXCLUSÃO DO DONO na chave nova
        await _edicao_do_lider(n2, "R$ 79")
        out["edicao_depois"] = _textos(c, PRINCIPAL)
        await saida.responder(out["origens"][1], "Voltou")
        out["resposta_depois"] = c.respostas[-1]
        out["orfa_depois"] = _sem_orfa(c, _chaves_vivas())
        c.msgs.pop((PRINCIPAL, canais.real(out["nova"])), None)       # o dono apaga
        out["dono"] = await post_apagado.apagados([out["nova"]], "TELEGRAM")
    c = E.cenario(corpo, cli=_cliente())
    return out, c


def _checar_falha_real(r, out, c, t):
    antiga, nova, meio = out["antiga"], out["nova"], out["meio"]
    real = canais.id_da_chave(nova) if nova else None
    # o estado intermediário
    r.check(out["falhas"] >= 1, f"{t}.db_mover_post_falhou", str(out["falhas"]))
    r.check(len(meio["principal"]) == 1 and not meio["cupons"]
            and "R$ 99" in next(iter(meio["principal"].values()), ""),
            f"{t}.meio.uma_mensagem_so_no_canal_novo_sem_perda",
            f"{meio['principal']} {meio['cupons']}")
    r.check(meio["banco_antiga"] and out["origem_meio"] == antiga,
            f"{t}.meio.banco_ainda_na_chave_antiga", str(out["origem_meio"]))
    d = meio["diario"] or {}
    r.check(d.get("fase") == "apagada" and d.get("nova") == nova and d.get("canal") == "principal",
            f"{t}.meio.diario_em_apagada", str(d))
    r.check(meio["rota"] == ("principal", real), f"{t}.meio.rota_desviada_para_a_que_existe",
            str(meio["rota"]))
    r.check(out["um"] == "em_transferencia" and out["confirmar"] == []
            and out["vivo_meio"] is None, f"{t}.meio.conferencia_nao_julga",
            f"{out['um']} {out['confirmar']} {out['vivo_meio']}")
    r.check(list(out["edicao_meio"]) == [real] and "R$ 89" in out["edicao_meio"][real]
            and out["cupons_intocado"] == [], f"{t}.meio.edicao_na_mensagem_que_existe",
            f"{out['edicao_meio']} {out['cupons_intocado']}")
    r.check(out["falhas_2"] > out["falhas"], f"{t}.meio.a_escrita_tenta_fechar",
            f"{out['falhas']}→{out['falhas_2']}")
    r.check(out["resposta_meio"] == [(PRINCIPAL, real, "Esgotou")],
            f"{t}.meio.comentario_na_mensagem_que_existe", str(out["resposta_meio"]))
    r.check(out["orfa_meio"][0], f"{t}.meio.nenhuma_orfa", str(out["orfa_meio"][1]))
    # a recuperação
    dep = out["depois"]
    r.check(out["retomada"] == [(antiga, nova)], f"{t}.retomada_troca_a_chave",
            str(out["retomada"]))
    r.check(not dep["banco_antiga"] and out["banco_nova"] is not None
            and "R$ 89" in out["banco_nova"]["texto"], f"{t}.banco_na_chave_nova",
            str(out["banco_nova"] and out["banco_nova"]["texto"][:40]))
    r.check(dep["diario"] is None and not canais.desviado(antiga) and db_transferencias() == [],
            f"{t}.diario_fechado_e_rota_normal", str(dep["diario"]))
    r.check(out["origens"] == (nova, nova), f"{t}.origens_na_chave_nova", str(out["origens"]))
    r.check(out["midia"] == ("", "k-midia-46738"), f"{t}.midia_aceita_na_chave_nova",
            str(out["midia"]))
    r.check(list(out["edicao_depois"]) == [real] and "R$ 79" in out["edicao_depois"][real],
            f"{t}.depois.edicao_na_mesma_mensagem", str(out["edicao_depois"]))
    r.check(out["resposta_depois"] == (PRINCIPAL, real, "Voltou"),
            f"{t}.depois.comentario_na_mesma_mensagem", str(out["resposta_depois"]))
    r.check(out["orfa_depois"][0], f"{t}.depois.nenhuma_orfa", str(out["orfa_depois"][1]))
    r.check(len(out["dono"]) == 1 and out["dono"][0][0] == nova
            and out["dono"][0][1] in ("silenciado", "fundido", "fora_da_vida"),
            f"{t}.depois.exclusao_do_dono_na_chave_certa", str(out["dono"]))


def test_T02_falha_real_db_mover_post_devolve_false(r):
    out, c = _falha_real("false")
    _checar_falha_real(r, out, c, "T02")


def test_T03_falha_real_db_mover_post_levanta(r):
    out, c = _falha_real("excecao")
    _checar_falha_real(r, out, c, "T03")


# ── T04 ────────────────────────────────────────────────────────────
async def _drenar_remocoes():
    """As tasks da exclusão pela fonte e da remoção física."""
    for _ in range(200):
        ts = [t for t in list(origem_apagada._TAREFAS)
              + list(convergencia._EM_CURSO.values()) if not t.done()]
        if not ts:
            return
        await asyncio.gather(*ts, return_exceptions=True)


def test_T04_pendente_as_fontes_apagam(r):
    out = {}

    async def corpo(c):
        n1, n2, antiga = await _campanha_no_canal_de_cupons(c)
        transferencia.db_mover_post = _Falha()
        try:
            await _edicao_do_lider(n2, "R$ 99")
            out["nova"] = canais.chave(canais.PRINCIPAL, next(iter(c.no_canal(PRINCIPAL))))
            await origem_apagada.apagadas(n2.chat, [n2.msg_id])
            await origem_apagada.apagadas(n1.chat, [n1.msg_id])
            await _drenar_remocoes()
            out["meio"] = (_textos(c, PRINCIPAL), _textos(c, CANAL),
                           (db_get_post(antiga) or {}).get("delete_status"))
        finally:
            transferencia.db_mover_post = _MOVER_REAL
        out["retomada"] = await transferencia.retomar()
        out["fim"] = (db_get_post(antiga), db_get_post(out["nova"]), db_transferencias(),
                      dict(canais._DESVIO), E.publicados(c))
    E.cenario(corpo, cli=_cliente())
    principal, cupons, status = out["meio"]
    r.check(not principal and not cupons and status == "ok",
            "T04.a_remocao_saiu_da_mensagem_que_existe", f"{principal} {cupons} {status}")
    velho, novo, diario, rota, no_ar = out["fim"]
    r.check(velho is None and novo is not None and novo["delete_status"] == "ok"
            and diario == [] and rota == {}, "T04.retomada_fecha_o_post_encerrado",
            f"{velho} {novo and novo['delete_status']} {diario} {rota}")
    r.check(no_ar == {}, "T04.nada_orfao", str(no_ar))


# ── T05 ────────────────────────────────────────────────────────────
def test_T05_reinicio_na_fase_apagada(r):
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        transferencia.db_mover_post = _Falha()
        try:
            await _edicao_do_lider(n2, "R$ 99")
        finally:
            transferencia.db_mover_post = _MOVER_REAL
        real = next(iter(c.no_canal(PRINCIPAL)))
        _reiniciar()
        out["sem_carregar"] = (canais.canal(antiga), canais.real(antiga))
        out["carregou"] = transferencia.carregar()                  # o boot
        out["com_carregar"] = (canais.canal(antiga), canais.real(antiga), real)
        transferencia.db_mover_post = _Falha()                       # o banco ainda falha
        try:
            await _edicao_do_lider(n2, "R$ 89")                      # o 1º update do boot
        finally:
            transferencia.db_mover_post = _MOVER_REAL
        out["edicao"] = _textos(c, PRINCIPAL)
        out["retomada"] = await transferencia.retomar()
        out["fim"] = (db_get_post(antiga), E.principal_de(c, n2), db_transferencias())
        out["real"], out["antiga"] = real, antiga
    c = E.cenario(corpo, cli=_cliente())
    real = out["real"]
    r.check(out["sem_carregar"] == ("cupons", canais.id_da_chave(out["antiga"])),
            "T05.sem_o_boot_a_rota_iria_ao_canal_antigo", str(out["sem_carregar"]))
    r.check(out["carregou"] == 1 and out["com_carregar"][:2] == ("principal", real),
            "T05.o_boot_refaz_a_rota", str(out["com_carregar"]))
    r.check(list(out["edicao"]) == [real] and "R$ 89" in out["edicao"][real]
            and not c.no_canal(CANAL), "T05.edicao_do_boot_na_mensagem_que_existe",
            str(out["edicao"]))
    velho, dono, diario = out["fim"]
    r.check(velho is None and dono == real and diario == [],
            "T05.retomada_conclui_depois_do_reinicio", f"{velho} {dono} {diario}")


# ── T06 / T07 ──────────────────────────────────────────────────────
def _queda_no_delete(apaga_antes_de_cair):
    """O processo cai DURANTE a exclusão do antigo: o delete sai (ou não)
    e a task morre antes do registro seguinte."""
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        apagar = saida.apagar_em

        async def cai(canal, msg_id):
            if canal == canais.CUPONS:
                if apaga_antes_de_cair:
                    await apagar(canal, msg_id)
                raise asyncio.CancelledError()
            return await apagar(canal, msg_id)
        saida.apagar_em = cai
        try:
            out["caiu"] = await _morre_depois(_edicao_do_lider(n2, "R$ 99"))
        finally:
            saida.apagar_em = apagar
        out["no_meio"] = (db_transferencia(antiga), _textos(c, PRINCIPAL), _textos(c, CANAL))
        _reiniciar()
        out["carregou"] = transferencia.carregar()
        out["retomada"] = await transferencia.retomar()
        out["fim"] = (db_get_post(antiga), E.principal_de(c, n2), db_transferencias(),
                      _textos(c, PRINCIPAL), _textos(c, CANAL), _chaves_vivas())
        out["antiga"] = antiga
        out["copia"] = (out["no_meio"][0] or {}).get("nova")
        out["copia_anotada"] = apagados_pelo_worker.foi_o_worker(out["copia"])
        if not apaga_antes_de_cair:
            # a próxima escrita do post o muda de canal, agora sem queda
            await _edicao_do_lider(n2, "R$ 89")
            out["depois"] = (E.principal_de(c, n2), _textos(c, PRINCIPAL), _textos(c, CANAL))
    c = E.cenario(corpo, cli=_cliente())
    return out, c


def test_T06_reinicio_na_fase_copiada_antigo_ja_apagado(r):
    out, c = _queda_no_delete(apaga_antes_de_cair=True)
    d, principal, cupons = out["no_meio"]
    r.check(out["caiu"] and d and d["fase"] == "copiada" and len(principal) == 1 and not cupons,
            "T06.queda_com_o_antigo_apagado_e_o_diario_em_copiada", f"{d} {principal} {cupons}")
    r.check(out["carregou"] == 0, "T06.copiada_nao_desvia_no_boot", str(out["carregou"]))
    velho, dono, diario, principal, cupons, vivas = out["fim"]
    nova = canais.chave(canais.PRINCIPAL, next(iter(principal), 0))
    r.check(out["retomada"] == [(out["antiga"], nova)] and velho is None and dono == nova
            and diario == [], "T06.retomada_le_o_antigo_sumido_e_conclui",
            f"{out['retomada']} {dono} {diario}")
    r.check(len(principal) == 1 and not cupons and set(vivas) == {nova},
            "T06.uma_mensagem_sem_orfa_sem_perda", f"{principal} {cupons} {vivas}")


def test_T07_reinicio_na_fase_copiada_antigo_no_ar(r):
    out, c = _queda_no_delete(apaga_antes_de_cair=False)
    d, principal, cupons = out["no_meio"]
    r.check(out["caiu"] and d and d["fase"] == "copiada" and len(principal) == 1
            and len(cupons) == 1, "T07.queda_com_os_dois_no_ar_e_o_diario_em_copiada",
            f"{d} {principal} {cupons}")
    velho, dono, diario, principal, cupons, vivas = out["fim"]
    antiga = out["antiga"]
    r.check(out["retomada"] == [(antiga, antiga)] and velho is not None and dono == antiga
            and diario == [], "T07.retomada_desfaz_e_o_post_fica", f"{out['retomada']} {dono}")
    r.check(not principal and len(cupons) == 1 and set(vivas) == {antiga},
            "T07.a_copia_saiu_sem_duplicata", f"{principal} {cupons} {vivas}")
    r.check(out["copia_anotada"], "T07.a_retirada_da_copia_e_anotada_como_do_worker",
            str(out["copia"]))
    dono2, principal2, cupons2 = out["depois"]
    r.check(dono2 is not None and dono2 > 0 and len(principal2) == 1 and not cupons2
            and "R$ 89" in next(iter(principal2.values())),
            "T07.a_proxima_escrita_muda_de_canal", f"{dono2} {principal2} {cupons2}")


# ── T08 ────────────────────────────────────────────────────────────
def test_T08_reinicio_na_fase_pedida_com_a_copia_orfa(r):
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        copiar = saida.copiar_para

        async def cai(canal, mensagem):
            await copiar(canal, mensagem)                # a cópia SAI…
            raise asyncio.CancelledError()               # …e o processo cai
        saida.copiar_para = cai
        try:
            out["caiu"] = await _morre_depois(_edicao_do_lider(n2, "R$ 99"))
        finally:
            saida.copiar_para = copiar
        out["no_meio"] = (db_transferencia(antiga), _textos(c, PRINCIPAL), _textos(c, CANAL))
        orfa = next(iter(c.no_canal(PRINCIPAL)))
        texto = c.no_canal(PRINCIPAL)[orfa].message
        # um post DO BANCO com o mesmo texto e uma mensagem de outro texto:
        # nenhum dos dois é a órfã
        gemeo = c._registrar(PRINCIPAL, texto, None)
        db_registrar_post(gemeo.id, ["shopee|url|https://shopee.com.br/m/outra"], 4, texto,
                          "shopee", "x", 9e9, 0)
        outro = c._registrar(PRINCIPAL, "outra coisa", None)
        _reiniciar()
        out["carregou"] = transferencia.carregar()
        out["retomada"] = await transferencia.retomar()
        out["fim"] = (db_get_post(antiga), E.principal_de(c, n2), db_transferencias(),
                      set(c.no_canal(PRINCIPAL)), _textos(c, CANAL))
        out["ids"] = (antiga, orfa, gemeo.id, outro.id)
    E.cenario(corpo, cli=_cliente())
    antiga, orfa, gemeo, outro = out["ids"]
    d, principal, cupons = out["no_meio"]
    r.check(out["caiu"] and d and d["fase"] == "pedida" and d["nova"] is None
            and len(principal) == 1 and len(cupons) == 1,
            "T08.queda_com_a_copia_no_ar_e_o_diario_em_pedida", f"{d} {principal} {cupons}")
    velho, dono, diario, no_principal, cupons = out["fim"]
    r.check(out["retomada"] == [(antiga, antiga)] and velho is not None and dono == antiga
            and diario == [], "T08.retomada_fecha_e_o_post_fica", f"{out['retomada']} {dono}")
    r.check(orfa not in no_principal and {gemeo, outro} <= no_principal and len(cupons) == 1,
            "T08.so_a_orfa_saiu", f"{no_principal} {cupons}")


# ── T09 / T10 ──────────────────────────────────────────────────────
def test_T09_banco_nao_registra_a_copia(r):
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        registrar = transferencia.db_transferencia_copiada
        transferencia.db_transferencia_copiada = lambda a, n: False
        try:
            await _edicao_do_lider(n2, "R$ 99")
        finally:
            transferencia.db_transferencia_copiada = registrar
        out["fim"] = (antiga, E.principal_de(c, n2), db_transferencias(),
                      _textos(c, PRINCIPAL), _textos(c, CANAL), dict(transferencia._EM_CURSO))
    c = E.cenario(corpo, cli=_cliente())
    antiga, dono, diario, principal, cupons, memoria = out["fim"]
    r.check(dono == antiga and diario == [] and memoria == {}, "T09.o_post_fica_e_o_diario_fecha",
            f"{dono} {diario} {memoria}")
    r.check(not principal and len(cupons) == 1 and "R$ 99" in next(iter(cupons.values())),
            "T09.o_antigo_nao_saiu_e_a_copia_saiu", f"{principal} {cupons}")
    r.check(("delete", canais.id_da_chave(antiga)) not in c.ops_em(CANAL),
            "T09.nenhum_delete_do_antigo", str(c.ops_em(CANAL)))


def test_T10_banco_nao_abre_o_diario(r):
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        abrir = transferencia.db_transferencia_abrir
        transferencia.db_transferencia_abrir = lambda *a: False
        try:
            await _edicao_do_lider(n2, "R$ 99")
        finally:
            transferencia.db_transferencia_abrir = abrir
        out["fim"] = (antiga, E.principal_de(c, n2), db_transferencias())
    c = E.cenario(corpo, cli=_cliente())
    antiga, dono, diario = out["fim"]
    r.check(dono == antiga and diario == [] and not c.ops_em(PRINCIPAL),
            "T10.nenhum_passo_no_telegram", f"{dono} {c.ops_em(PRINCIPAL)}")


# ── T11 / T12 ──────────────────────────────────────────────────────
def _exclusao_estranha(modo):
    """modo: 'erro_no_ar' (delete levanta; antigo fica), 'erro_saiu' (o
    delete saiu e a resposta se perdeu), 'zero' (pts_count 0: o dono já
    tinha apagado o antigo)."""
    out = {"suspeitas": []}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        apagar = saida.apagar_em
        apagados_pelo_worker.ao_suspeitar(lambda mid, via: out["suspeitas"].append((mid, via)))

        async def estranho(canal, msg_id):
            if canal != canais.CUPONS or msg_id != canais.id_da_chave(antiga):
                return await apagar(canal, msg_id)
            if modo == "erro_saiu":
                await apagar(canal, msg_id)
                raise ConnectionError("a resposta se perdeu")
            if modo == "zero":
                c.msgs.pop((CANAL, msg_id), None)          # o dono apagou antes
                return E.afetadas([msg_id], 0)
            raise ConnectionError("sem resposta")
        saida.apagar_em = estranho
        try:
            await _edicao_do_lider(n2, "R$ 99")
        finally:
            saida.apagar_em = apagar
            apagados_pelo_worker._AO_SUSPEITAR.clear()
        out["fim"] = (antiga, E.principal_de(c, n2), db_transferencias(),
                      _textos(c, PRINCIPAL), _textos(c, CANAL),
                      apagados_pelo_worker.foi_o_worker(antiga))
    c = E.cenario(corpo, cli=_cliente())
    return out, c


def test_T11_exclusao_sem_resposta(r):
    out, _c = _exclusao_estranha("erro_no_ar")
    antiga, dono, diario, principal, cupons, marcado = out["fim"]
    r.check(dono == antiga and diario == [] and not principal and len(cupons) == 1
            and not marcado, "T11.antigo_no_ar_desfaz", f"{dono} {principal} {cupons} {marcado}")
    out, _c = _exclusao_estranha("erro_saiu")
    antiga, dono, diario, principal, cupons, _m = out["fim"]
    r.check(dono is not None and dono > 0 and diario == [] and len(principal) == 1
            and not cupons, "T11.antigo_saiu_conclui", f"{dono} {principal} {cupons}")


def test_T12_pts_count_zero_e_exclusao_do_dono(r):
    out, _c = _exclusao_estranha("zero")
    antiga, dono, diario, principal, cupons, marcado = out["fim"]
    r.check(not principal and not cupons, "T12.a_copia_nao_ressuscita", f"{principal} {cupons}")
    r.check(dono == antiga and diario == [] and not marcado, "T12.o_post_fica_na_chave_antiga",
            f"{dono} {diario} {marcado}")
    r.check((antiga, "MUDANCA_DE_CANAL") in out["suspeitas"],
            "T12.a_conferencia_por_id_e_chamada", str(out["suspeitas"]))


# ── T13 ────────────────────────────────────────────────────────────
def test_T13_idempotencia(r):
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        falha = _Falha()
        transferencia.db_mover_post = falha
        try:
            await _edicao_do_lider(n2, "R$ 99")
            nova = canais.chave(canais.PRINCIPAL, next(iter(c.no_canal(PRINCIPAL))))
            # com a mudança pendente, a escrita seguinte NÃO abre outra, nem copia
            ops = len(c.ops)
            out["no_canal"] = await transferencia.no_canal(antiga, canais.CUPONS)
            out["sem_io"] = [o for o in c.ops[ops:]]
        finally:
            transferencia.db_mover_post = _MOVER_REAL
        out["r1"] = await transferencia.retomar()
        out["r2"] = await transferencia.retomar()
        out["repetido"] = db_mover_post(antiga, nova)
        out["fim"] = (db_get_post(antiga), db_get_post(nova) is not None, db_transferencias(),
                      E.publicados(c))
        out["nova"], out["antiga"] = nova, antiga
    E.cenario(corpo, cli=_cliente())
    antiga, nova = out["antiga"], out["nova"]
    r.check(out["no_canal"] == antiga and out["sem_io"] == [],
            "T13.pendente_nao_abre_outra", f"{out['no_canal']} {out['sem_io']}")
    r.check(out["r1"] == [(antiga, nova)] and out["r2"] == [], "T13.retomar_duas_vezes",
            f"{out['r1']} {out['r2']}")
    velho, tem_nova, diario, no_ar = out["fim"]
    r.check(out["repetido"] is True and velho is None and tem_nova and diario == []
            and set(no_ar) == {nova}, "T13.db_mover_post_repetido_e_no_op",
            f"{out['repetido']} {velho} {diario} {list(no_ar)}")


# ── T14 ────────────────────────────────────────────────────────────
def test_T14_conferencia_periodica_retoma(r):
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        transferencia.db_mover_post = _Falha()
        try:
            await _edicao_do_lider(n2, "R$ 99")
        finally:
            transferencia.db_mover_post = _MOVER_REAL
        real = next(iter(c.no_canal(PRINCIPAL)))
        nova = canais.chave(canais.PRINCIPAL, real)
        c.msgs.pop((PRINCIPAL, real))                  # o dono apaga DURANTE a pendência
        out["feitos"] = await post_apagado.conferir()
        out["fim"] = (db_get_post(antiga), db_get_post(nova), db_transferencias())
        out["nova"] = nova
    E.cenario(corpo, cli=_cliente())
    velho, novo, diario = out["fim"]
    nova = out["nova"]
    r.check(velho is None and novo is not None and diario == [],
            "T14.a_conferencia_retoma_antes", f"{velho} {diario}")
    r.check([f[0] for f in out["feitos"]] == [nova], "T14.o_dono_visto_na_chave_certa",
            str(out["feitos"]))


# ── T15 ────────────────────────────────────────────────────────────
def test_T15_conferencia_que_esperava_o_lock_nao_julga(r):
    """A conferência por id passou pela guarda ANTES de a mudança começar e
    ficou esperando o lock do post; quando o pega, a mudança está pendente:
    a guarda de novo, sob o lock, segura."""
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        # o conteúdo vira produto com a mudança SEGURADA (ela é feita aqui, à mão)
        transferir = transferencia._transferir

        async def segura(chave, alvo, identity):
            return chave
        transferencia._transferir = segura
        try:
            await _edicao_do_lider(n2, "R$ 99")
        finally:
            transferencia._transferir = transferir
        if E.principal_de(c, n2) != antiga or not c.no_canal(CANAL):
            out["pulou"] = True                   # já mudou: o cenário não vale
            return
        lock = await exclusao.lock_post(antiga)
        await lock.acquire()
        apagados_pelo_worker._ANOTADOS.clear()
        um = asyncio.get_running_loop().create_task(post_apagado._um(antiga))
        await asyncio.sleep(0.01)                 # passou pela 1ª guarda; espera o lock
        transferencia.db_mover_post = _Falha()
        try:
            await transferencia.no_canal(antiga, canais.PRINCIPAL)
        finally:
            transferencia.db_mover_post = _MOVER_REAL
        apagados_pelo_worker._ANOTADOS.clear()    # vencida a anotação do worker
        lock.release()
        out["um"] = (await um)[0]
        out["pendente"] = transferencia.pendente(antiga)
        out["vivo"] = (db_get_post(antiga) or {}).get("delete_status")
    E.cenario(corpo, cli=_cliente())
    r.check(not out.get("pulou"), "T15.cenario_valido")
    r.check(out.get("um") == "em_transferencia" and out.get("pendente")
            and out.get("vivo") is None, "T15.a_guarda_sob_o_lock_segura",
            f"{out.get('um')} {out.get('pendente')} {out.get('vivo')}")


# ── T16 ────────────────────────────────────────────────────────────
def test_T16_ausencia_so_vale_lida_duas_vezes(r):
    """Fase 'copiada' depois de uma queda, o antigo NO AR, e a 1ª leitura
    dele volta vazia (Telegram, rede): a retomada não conclui com uma
    leitura só — a 2ª o vê, e a cópia sai."""
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        apagar = saida.apagar_em

        async def cai(canal, msg_id):
            if canal == canais.CUPONS:
                raise asyncio.CancelledError()
            return await apagar(canal, msg_id)
        saida.apagar_em = cai
        try:
            await _morre_depois(_edicao_do_lider(n2, "R$ 99"))
        finally:
            saida.apagar_em = apagar
        _reiniciar()
        ler = c.get_messages
        vazias = {"n": 1}

        async def uma_vazia(dest, ids=None, limit=None):
            if dest == CANAL and ids == canais.id_da_chave(antiga) and vazias["n"]:
                vazias["n"] -= 1
                return None
            return await ler(dest, ids=ids, limit=limit)
        c.get_messages = uma_vazia
        out["retomada"] = await transferencia.retomar()
        out["fim"] = (E.principal_de(c, n2), db_transferencias(), _textos(c, PRINCIPAL),
                      _textos(c, CANAL), _chaves_vivas())
        out["antiga"] = antiga
    E.cenario(corpo, cli=_cliente())
    antiga = out["antiga"]
    dono, diario, principal, cupons, vivas = out["fim"]
    r.check(dono == antiga and diario == [] and not principal and len(cupons) == 1
            and set(vivas) == {antiga}, "T16.uma_leitura_vazia_nao_conclui",
            f"{dono} {diario} {principal} {cupons} {vivas}")


# ── T17 ────────────────────────────────────────────────────────────
def test_T17_sem_leitura_do_banco_a_busca_nao_retira_nada(r):
    """Fase 'pedida' (a cópia órfã no ar) e o banco sem responder quem é post:
    nada sai — nem a órfã, nem o post do banco com o mesmo texto; o diário
    fica. Com o banco de volta, só a órfã sai."""
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        copiar = saida.copiar_para

        async def cai(canal, mensagem):
            await copiar(canal, mensagem)
            raise asyncio.CancelledError()
        saida.copiar_para = cai
        try:
            await _morre_depois(_edicao_do_lider(n2, "R$ 99"))
        finally:
            saida.copiar_para = copiar
        orfa = next(iter(c.no_canal(PRINCIPAL)))
        gemeo = c._registrar(PRINCIPAL, c.no_canal(PRINCIPAL)[orfa].message, None)
        db_registrar_post(gemeo.id, ["shopee|url|https://shopee.com.br/m/outra"], 4,
                          gemeo.message, "shopee", "x", 9e9, 0)
        _reiniciar()
        ocupadas = transferencia.db_chaves_ocupadas
        transferencia.db_chaves_ocupadas = lambda chaves: None
        try:
            await transferencia.retomar()
        finally:
            transferencia.db_chaves_ocupadas = ocupadas
        out["sem_banco"] = (set(c.no_canal(PRINCIPAL)), db_transferencia(antiga))
        await transferencia.retomar()
        out["com_banco"] = (set(c.no_canal(PRINCIPAL)), db_transferencia(antiga))
        out["ids"] = (orfa, gemeo.id)
    E.cenario(corpo, cli=_cliente())
    orfa, gemeo = out["ids"]
    no_ar, diario = out["sem_banco"]
    r.check(no_ar == {orfa, gemeo} and diario is not None and diario["fase"] == "pedida",
            "T17.sem_banco_nada_sai_e_o_diario_fica", f"{no_ar} {diario}")
    no_ar, diario = out["com_banco"]
    r.check(no_ar == {gemeo} and diario is None, "T17.com_banco_so_a_orfa_sai",
            f"{no_ar} {diario}")


# ── T18 ────────────────────────────────────────────────────────────
def _dono_apagou_e_a_retirada_falhou(reinicia):
    """O dono apagou o antigo (pts_count 0) e a 1ª retirada da cópia falha:
    a decisão de DESFAZER fica no diário; a retomada — no mesmo processo ou
    depois de um reinício — tira a cópia e nunca a "conclui" (o antigo
    sumido não a transforma no post)."""
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        apagar = saida.apagar_em
        falhas = {"copia": 1}

        async def estranho(canal, msg_id):
            if canal == canais.CUPONS and msg_id == canais.id_da_chave(antiga):
                c.msgs.pop((CANAL, msg_id), None)          # o dono apagou antes
                return E.afetadas([msg_id], 0)
            if canal == canais.PRINCIPAL and falhas["copia"]:
                falhas["copia"] -= 1
                raise ConnectionError("a retirada da cópia caiu")
            return await apagar(canal, msg_id)
        saida.apagar_em = estranho
        try:
            await _edicao_do_lider(n2, "R$ 99")
        finally:
            saida.apagar_em = apagar
        out["meio"] = (db_transferencia(antiga), _textos(c, PRINCIPAL), _textos(c, CANAL))
        if reinicia:
            _reiniciar()
            transferencia.carregar()
        out["retomada"] = await transferencia.retomar()
        out["fim"] = (antiga, E.principal_de(c, n2), db_transferencias(), E.publicados(c))
    E.cenario(corpo, cli=_cliente())
    return out


def test_T18_desfazer_decidido_nao_vira_conclusao(r):
    for reinicia, t in ((False, "T18"), (True, "T18.reinicio")):
        out = _dono_apagou_e_a_retirada_falhou(reinicia)
        d, principal, cupons = out["meio"]
        r.check(d is not None and d["fase"] == "desfazer" and len(principal) == 1
                and not cupons, f"{t}.meio.desfazer_no_diario_com_a_copia_no_ar",
                f"{d} {principal} {cupons}")
        antiga, dono, diario, no_ar = out["fim"]
        r.check(no_ar == {} and diario == [] and dono == antiga,
                f"{t}.a_copia_sai_e_o_post_nao_ressuscita", f"{no_ar} {diario} {dono}")


# ── T19 ────────────────────────────────────────────────────────────
def test_T19_substituicao_com_midia_muda_de_canal_pela_transferencia(r):
    """O 46738 pelo outro caminho: a SEGUIDORA (Fada dos Cupons) edita a
    mensagem dela para o produto COM foto e score maior → EVOLUI exigindo a
    imagem → a edição não põe mídia em texto → SUBSTITUIÇÃO no canal onde o
    post vive (cupons) e, como a natureza agora é produto, a transferência
    recuperável o leva ao principal. Uma mensagem só no fim, com a foto."""
    out = {}

    async def corpo(c):
        n1, n2, antiga = await _campanha_no_canal_de_cupons(c)
        out["antes"] = antiga
        e = E.foto(S._produto(S.FADA_CUPONS, PRODUTO.format("R$ 99"), msg_id=n1.msg_id))
        await E.pub(e, score=10, is_edit=True)
        await E.drenar()
        out["depois"] = (E.principal_de(c, n1), E.principal_de(c, n2))
        out["fim"] = (db_transferencias(), E.publicados(c), dict(canais._DESVIO),
                      db_get_post(antiga))
    c = E.cenario(corpo, cli=_cliente())
    antes = out["antes"]
    p1, p2 = out["depois"]
    diario, no_ar, rota, velho = out["fim"]
    r.check(antes is not None and antes < 0, "T19.nasceu_no_canal_de_cupons", str(antes))
    r.check(("delete", canais.id_da_chave(antes)) in c.ops_em(CANAL)
            and ("novo", canais.id_da_chave(antes) + 1) in c.ops_em(CANAL),
            "T19.substituiu_no_canal_onde_vivia", str(c.ops_em(CANAL)))
    r.check(p1 == p2 and p1 is not None and p1 > 0 and set(no_ar) == {p1}
            and no_ar[p1].media is not None and diario == [] and rota == {} and velho is None,
            "T19.o_produto_com_foto_vive_so_no_principal",
            f"{p1} {p2} {list(no_ar)} {diario} {rota}")


# ── T20 ────────────────────────────────────────────────────────────
def test_T20_boot_refaz_a_rota_antes_dos_handlers(r):
    """main._preparar_processo chama transferencia.carregar UMA vez, depois
    de ligar os canais (espelho_cupons.iniciar) e antes dos handlers."""
    import ast
    raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    arv = ast.parse(open(os.path.join(raiz, "main.py"), encoding="utf-8").read())
    prep = next(n for n in ast.walk(arv)
                if isinstance(n, ast.AsyncFunctionDef) and n.name == "_preparar_processo")
    chamadas = [ast.unparse(n.func) for n in ast.walk(prep) if isinstance(n, ast.Call)]
    linhas = {nome: [n.lineno for n in ast.walk(prep) if isinstance(n, ast.Call)
                     and ast.unparse(n.func) == nome]
              for nome in ("espelho_cupons.iniciar", "transferencia.carregar",
                           "_registrar_handlers")}
    r.check(chamadas.count("transferencia.carregar") == 1, "T20.uma_vez",
            str(chamadas.count("transferencia.carregar")))
    r.check(all(linhas.values()) and linhas["espelho_cupons.iniciar"][0]
            < linhas["transferencia.carregar"][0] < linhas["_registrar_handlers"][0],
            "T20.depois_dos_canais_antes_dos_handlers", str(linhas))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "MUDANÇA DE CANAL RECUPERÁVEL · pipeline.transferencia"))
