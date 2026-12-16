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
  T06  REINÍCIO na fase 'apagando' com o antigo JÁ apagado (queda logo
       depois do delete): sem prova de quem apagou → CONGELA, com o alerta
  T07  REINÍCIO na fase 'apagando' com o antigo AINDA no ar (queda antes de
       o delete sair): a cópia sai, o post fica; a próxima escrita muda
  T08  REINÍCIO na fase 'pedida' com a cópia já no canal novo (queda antes
       do registro dela): a órfã é achada pela assinatura e sai; o post do
       banco com o MESMO texto e a mensagem de outro texto ficam
  T09  o banco não registra a cópia ('copiada'): o antigo NÃO sai, a cópia
       sai, o post fica
  T10  o banco não abre o diário: nenhum passo no Telegram
  T11  exclusão sem resposta: o antigo no ar → desfaz; o antigo sumido (a
       resposta se perdeu) → CONGELA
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
  T20  o boot (main._preparar_processo) lê o diário logo depois do banco,
       antes do Telegram e dos handlers; ilegível, o boot para

REVISÃO 2 e COMANDO MESTRE (16/12):
  T21  queda logo depois do delete do antigo → reinício (só o boot, SEM
       retomar nem a conferência) → a PRIMEIRA operação — edição,
       comentário, exclusão, substituição, conferência, editar_por_id e a
       substituição chamada direto — encontra a mudança sem prova de quem
       apagou o antigo: CONGELA; nada sai no Telegram para o post
  T21b resolução manual 'adotar' (TRANSFERENCIA_RESOLVER no boot): a
       operação seguinte acha a cópia e a mudança conclui
  T21c resolução do dono que apagou de propósito: apaga a cópia → fecha
       sem adotar, a conferência por id julga
  T21d resolução manual 'desfazer': a cópia sai e fecha
  T22  queda antes de o delete sair (o antigo no ar) → a primeira operação
       tira a cópia e segue no antigo (edição e comentário)
  T23  o banco não grava o desfazer (False): a cópia NÃO sai, o diário não
       fecha, a cópia não é adotada, a retomada sem banco não age; com o
       banco — com ou sem reinício — a cópia sai e o post nunca ressuscita
  T24  o mesmo, com o banco levantando exceção
  T25  desfazer sem gravar + retirada da cópia falhando + reinício: nunca
       conclui, o diário não fecha com a cópia no ar, e ela sai no fim
  T26  o antigo NO AR com o banco falhando (sem 'apagando', sem desfazer):
       o antigo não é apagado; o post não se perde e muda depois
  T27  pts_count 0 com o desfazer sem gravar: sem reinício, nunca
       ressuscita; com reinício antes de o banco voltar, CONGELA — e o dono
       apaga a cópia: fica apagado
  T28  a cópia órfã FORA das 100 mensagens mais novas é achada (a busca
       cobre todo o intervalo acima do topo) e só ela sai
  T29  um lote da busca falha: a órfã fica e o diário NÃO fecha; na
       próxima retomada ela sai (T29b: resposta estranha, o mesmo)
  T32  'apagando' com o antigo E a cópia sumidos: nunca conclui (nada a
       adotar); fecha sem trocar a chave e a conferência por id julga
  T30  sem o topo do canal novo, a mudança não começa
  T31  diário ilegível LEVANTA (não vira "nada pendente"); carregar levanta
  T33  o banco só aceita as transições do diário (a 2ª barreira da ordem)
  T34  'copiada' com a leitura falhando (antigo no ar ou sumido): rota
       INCERTA — nem edição nem comentário saem, o diário fica; o Telegram
       volta → a mudança se resolve (desfaz; o antigo sumido → a
       conferência por id julga)
  T35  a cópia some antes do pedido de exclusão: o antigo não sai
  T36  a resolução manual só vale para a mudança CONGELADA

CONVERGÊNCIA × MUDANÇA PENDENTE (16/12) — em todas as fases abertas e no
desvio; cada um com o controle sem a pendência; o BANCO conferido:
  T37  escrito em mudança: nenhuma fusão, nenhuma mudança no banco, nenhuma
       remoção agendada
  T38  vizinho em mudança: não vira perdedor nem sobrevivente
  T39  a mudança começa enquanto consolidar() espera o lock (do vizinho ou
       do próprio escrito): a revalidação sob os locks impede a mutação —
       com o escrito em mudança, nem os vizinhos entre si fundem
  T40  dois posts normais convergem com um terceiro congelado na região; o
       congelado fica intocado
  T41  resolvida a mudança, a convergência volta
  T42  avaliar(): sem conflito falso e sem permissão que dependa do post em
       mudança (o veredito é o de um mundo sem ele)
  T44  o post fundido durante o I/O da mudança não muda de canal

AVALIAÇÃO E AUDITORIA × MUDANÇA PENDENTE; A VIDA DO POST (16/12) — em
todas as fases abertas e no desvio; com o controle sem a pendência e a
volta ao normal depois de resolvida; o BANCO conferido:
  T45  avaliar() com o próprio ALVO em mudança: sem veredito sobre ele —
       nem conflito registrado nem plano montado com ele; a rota da saída
       decide a operação real
  T46  auditar_composicao() com o RÓTULO em mudança: ele não volta ao grupo
       como prova de cobertura nem gera conflito — o desfecho não depende
       do que ele exibe
  T47  só o post VIVO (janela aberta, não fundido, sem remoção marcada)
       muda de canal: expirado, fundido ou com remoção — antes da chamada
       ou durante o I/O dela — fica, sem diário, cópia, exclusão nem órfã;
       com o banco fora na pergunta da vida, também fica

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
import time                                                    # noqa: E402

CANAL, PRINCIPAL = E.CANAL, E.GRUPO_DESTINO
transferencia._CONFIRMAR_S = 0.0
post_apagado._CONFIRMAR_S = 0.0

PRODUTO = "🔥 Fone Bluetooth X\n\n💵 {}\n\nhttps://s.shopee.com.br/1c"
_MOVER_REAL = transferencia.db_mover_post
_DESFAZER_REAL = transferencia.db_transferencia_desfazer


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


class _Alertas:
    """Captura as linhas do log_out (para conferir o ALERTA da congelada)."""

    def __enter__(self):
        import logging
        from logger import log_out
        self.linhas, self._log = [], log_out
        self._h = logging.Handler()
        self._h.emit = lambda rec: self.linhas.append(rec.getMessage())
        log_out.addHandler(self._h)
        return self

    def __exit__(self, *_exc):
        self._log.removeHandler(self._h)

    def com(self, marca):
        return [x for x in self.linhas if marca in x]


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


def _reiniciar(boot=True):
    """Um processo novo: o banco reaberto do ARQUIVO, a memória do processo
    vazia (diário em curso, travas, desvio, anotações do worker, mídia) e,
    como no boot (main._preparar_processo), o diário carregado."""
    _fechar_db()
    _init_db()
    transferencia._EM_CURSO.clear()
    transferencia._TRAVAS.clear()
    canais._DESVIO.clear()
    apagados_pelo_worker._ANOTADOS.clear()
    g._MIDIA_ACEITA.clear()
    if boot:
        return transferencia.carregar()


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
        _reiniciar(boot=False)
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
        out["carregou"] = _reiniciar()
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


def test_T06_reinicio_na_fase_apagando_antigo_ja_apagado_congela(r):
    """Queda logo DEPOIS do delete do antigo (sem a resposta): no reinício,
    o antigo sumiu e a cópia está no ar — não há prova de que foi o worker
    (pode ter sido o dono): CONGELA. Não adota, não apaga a cópia, o diário
    fica, o post fica na chave antiga e sai o alerta com as chaves, os
    canais, as mensagens e a fase."""
    with _Alertas() as al:
        out, c = _queda_no_delete(apaga_antes_de_cair=True)
    d, principal, cupons = out["no_meio"]
    r.check(out["caiu"] and d and d["fase"] == "apagando" and len(principal) == 1 and not cupons,
            "T06.queda_com_o_antigo_apagado_e_o_diario_em_apagando", f"{d} {principal} {cupons}")
    r.check(out["carregou"] == 0, "T06.apagando_nao_desvia_no_boot", str(out["carregou"]))
    velho, dono, diario, principal, cupons, vivas = out["fim"]
    antiga = out["antiga"]
    copia = next(iter(principal), None)
    r.check(out["retomada"] == [(antiga, antiga)] and velho is not None and dono == antiga
            and len(diario) == 1 and diario[0]["fase"] == "congelada",
            "T06.congela_sem_adotar", f"{out['retomada']} {dono} {diario}")
    r.check(len(principal) == 1 and not cupons and set(vivas) == {antiga}
            and not canais.desviado(antiga), "T06.a_copia_fica_e_nao_e_adotada",
            f"{principal} {cupons} {vivas}")
    alerta = " ".join(al.com("CONGELADA"))
    r.check(f"post:{antiga}" in alerta and f"post:{canais.chave(canais.PRINCIPAL, copia)}" in alerta
            and "cupons" in alerta and "principal" in alerta and "apagando→congelada" in alerta
            and f"TRANSFERENCIA_RESOLVER={antiga}:adotar" in alerta,
            "T06.alerta_com_chaves_canais_fase_e_resolucao", alerta[:300])


def test_T07_reinicio_na_fase_apagando_antigo_no_ar(r):
    out, c = _queda_no_delete(apaga_antes_de_cair=False)
    d, principal, cupons = out["no_meio"]
    r.check(out["caiu"] and d and d["fase"] == "apagando" and len(principal) == 1
            and len(cupons) == 1, "T07.queda_com_os_dois_no_ar_e_o_diario_em_apagando",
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
        out["carregou"] = _reiniciar()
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
    r.check(dono == antiga and len(diario) == 1 and diario[0]["fase"] == "congelada"
            and len(principal) == 1 and not cupons,
            "T11.antigo_sumiu_sem_resposta_congela", f"{dono} {diario} {principal} {cupons}")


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
    r.check(no_ar == {orfa, gemeo} and diario is not None and diario["fase"] == "desfazer",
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
def test_T20_boot_le_o_diario_antes_do_telegram_e_para_se_ilegivel(r):
    """main._preparar_processo chama transferencia.carregar UMA vez, logo
    depois do banco e ANTES de conectar ao Telegram e dos handlers; se o
    diário não pode ser lido, o boot devolve False (para) — nunca segue."""
    import ast
    raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    arv = ast.parse(open(os.path.join(raiz, "main.py"), encoding="utf-8").read())
    prep = next(n for n in ast.walk(arv)
                if isinstance(n, ast.AsyncFunctionDef) and n.name == "_preparar_processo")
    chamadas = [ast.unparse(n.func) for n in ast.walk(prep) if isinstance(n, ast.Call)]

    def linha(nome):
        return [n.lineno for n in ast.walk(prep) if isinstance(n, ast.Call)
                and ast.unparse(n.func) == nome]
    linhas = {nome: linha(nome) for nome in ("_init_db", "transferencia.carregar",
                                             "client.connect", "_registrar_handlers")}
    r.check(chamadas.count("transferencia.carregar") == 1, "T20.uma_vez",
            str(chamadas.count("transferencia.carregar")))
    r.check(all(linhas.values()) and linhas["_init_db"][0] < linhas["transferencia.carregar"][0]
            < linhas["client.connect"][0] < linhas["_registrar_handlers"][0],
            "T20.depois_do_banco_antes_do_telegram_e_dos_handlers", str(linhas))
    # o try que envolve a chamada PARA o boot (return False) — não engole
    tentativa = next(n for n in ast.walk(prep) if isinstance(n, ast.Try)
                     and any(isinstance(x, ast.Call) and ast.unparse(x.func) ==
                             "transferencia.carregar" for b in n.body for x in ast.walk(b)))
    para = all(any(isinstance(x, ast.Return) and isinstance(x.value, ast.Constant)
                   and x.value.value is False for b in h.body for x in ast.walk(b))
               for h in tentativa.handlers)
    r.check(para, "T20.diario_ilegivel_para_o_boot", ast.unparse(tentativa)[:200])


# ══════════════════════════════════════════════════════════════════
# REVISÃO 2 (16/12) — preparo antes de toda operação, desfazer gravado,
# busca por todo o intervalo, boot sem diário
# ══════════════════════════════════════════════════════════════════
async def _queda_no_delete_do_antigo(c, n2, delete_saiu):
    """A edição do líder dispara a mudança e o processo CAI no pedido de
    exclusão do antigo: o delete sai (ou não) e a task morre ali."""
    apagar = saida.apagar_em

    async def cai(canal, msg_id):
        if canal == canais.CUPONS:
            if delete_saiu:
                await apagar(canal, msg_id)
            raise asyncio.CancelledError()
        return await apagar(canal, msg_id)
    saida.apagar_em = cai
    try:
        return await _morre_depois(_edicao_do_lider(n2, "R$ 99"))
    finally:
        saida.apagar_em = apagar


# ── T21 ────────────────────────────────────────────────────────────
async def _fazer(c, operacao, n1, n2, antiga, out, rotulo):
    """Uma operação no post; o que saiu no Telegram fica em out[rotulo]."""
    ops, resp = len(c.ops), len(c.respostas)
    res = erro = None
    try:
        if operacao == "edicao":
            await _edicao_do_lider(n2, "R$ 89")
        elif operacao == "comentario":
            res = await saida.responder(antiga, "Esgotou")
        elif operacao == "exclusao":
            await origem_apagada.apagadas(n2.chat, [n2.msg_id])
            await origem_apagada.apagadas(n1.chat, [n1.msg_id])
            await _drenar_remocoes()
        elif operacao == "substituicao":
            await E.pub(E.foto(S._produto(S.FADA_CUPONS, PRODUTO.format("R$ 79"),
                                          msg_id=n1.msg_id)), score=10, is_edit=True)
            await E.drenar()
        elif operacao == "conferencia":
            apagados_pelo_worker._ANOTADOS.clear()
            res = await post_apagado.confirmar([antiga], "CONFERENCIA")
        elif operacao == "editar_por_id":
            res = await saida.editar_por_id(antiga, "texto direto")
        elif operacao == "substituicao_direta":
            from pipeline.mensagem_montada import MensagemMontada
            res = await saida._substituir_post_com_midia(antiga, MensagemMontada(
                msg_id=1, chat="x", plat="shopee", sku="", texto="reenvio direto",
                imagem=types.SimpleNamespace(tag="m-direta"), mapa={}, msg_id_origem=1))
    except RuntimeError as e:
        erro = str(e)
    out[rotulo] = {"ops": [(cc, op, i) for _t, cc, op, i in c.ops[ops:]],
                   "respostas": c.respostas[resp:], "res": res, "erro": erro,
                   "principal": _textos(c, PRINCIPAL), "cupons": _textos(c, CANAL),
                   "fase": (transferencia._EM_CURSO.get(antiga) or {}).get("fase"),
                   "est": db_get_post(antiga), "dono": E.principal_de(c, n2),
                   "midias": {i: m.media is not None for i, m in c.no_canal(PRINCIPAL).items()}}


def _primeira_operacao_depois_do_reinicio(operacao, delete_saiu=True, resolucao=None):
    """Queda no delete do antigo (o delete sai, ou não) → REINÍCIO (o boot
    carrega o diário) → SEM retomar e sem a conferência periódica, a
    PRIMEIRA operação no post. `resolucao`: depois, a resolução manual da
    mudança congelada — 'adotar' / 'desfazer' (TRANSFERENCIA_RESOLVER no
    boot) ou 'dono_apaga_copia' — e a operação de novo."""
    out = {"suspeitas": []}

    async def corpo(c):
        n1, n2, antiga = await _campanha_no_canal_de_cupons(c)
        out["caiu"] = await _queda_no_delete_do_antigo(c, n2, delete_saiu)
        out["fase_queda"] = (db_transferencia(antiga) or {}).get("fase")
        out["copia"] = next(iter(c.no_canal(PRINCIPAL)), None)
        out["antiga"] = antiga
        _reiniciar()
        await _fazer(c, operacao, n1, n2, antiga, out, "primeira")
        out["diario_1"] = db_transferencias()
        if resolucao in ("adotar", "desfazer"):
            os.environ["TRANSFERENCIA_RESOLVER"] = f"{antiga}:{resolucao}"
            try:
                _reiniciar()
            finally:
                os.environ.pop("TRANSFERENCIA_RESOLVER", None)
            await _fazer(c, operacao, n1, n2, antiga, out, "depois")
            await transferencia.retomar()
        elif resolucao == "dono_apaga_copia":
            c.msgs.pop((PRINCIPAL, out["copia"]), None)
            apagados_pelo_worker.ao_suspeitar(lambda mid, via: out["suspeitas"].append(mid))
            try:
                await transferencia.retomar()
            finally:
                apagados_pelo_worker._AO_SUSPEITAR.clear()
        out["fim"] = (db_transferencias(), E.publicados(c), E.principal_de(c, n2),
                      dict(canais._DESVIO))
    E.cenario(corpo, cli=_cliente())
    return out


_OPERACOES = ("edicao", "comentario", "exclusao", "substituicao", "conferencia",
              "editar_por_id", "substituicao_direta")


def test_T21_reinicio_com_o_antigo_sumido_sem_prova_congela_e_nada_sai(r):
    """A 1ª operação depois do reinício — qualquer uma — prepara a rota: o
    antigo sumiu sem prova de que foi o worker → CONGELA. Nenhuma edição,
    resposta, exclusão ou substituição sai (nem para a mensagem apagada,
    nem para a cópia não adotada); a conferência não julga."""
    for op in _OPERACOES:
        out = _primeira_operacao_depois_do_reinicio(op)
        t, p, antiga = f"T21.{op}", out["primeira"], out["antiga"]
        r.check(out["caiu"] and out["fase_queda"] == "apagando" and out["copia"] is not None,
                f"{t}.queda_depois_do_delete", f"{out['fase_queda']} {out['copia']}")
        r.check(p["ops"] == [] and p["respostas"] == [], f"{t}.nada_saiu_no_telegram",
                f"{p['ops']} {p['respostas']}")
        # (na exclusão as fontes apagaram: o vínculo de origem saiu com elas)
        r.check(p["fase"] == "congelada" and len(out["diario_1"]) == 1
                and out["diario_1"][0]["fase"] == "congelada"
                and (p["dono"] == antiga or op == "exclusao")
                and out["copia"] in p["principal"], f"{t}.congelou_sem_adotar",
                f"{p['fase']} {out['diario_1']} {p['dono']}")
        if op == "exclusao":
            r.check(p["est"]["delete_status"] == "falhou", f"{t}.remocao_recusada_e_retomada_no_boot",
                    str(p["est"]))
        if op == "comentario":
            r.check(p["erro"] and "rota incerta" in p["erro"], f"{t}.resposta_recusada",
                    str(p["erro"]))
        if op == "conferencia":
            r.check(p["res"] == [] and p["est"]["delete_status"] is None,
                    f"{t}.nao_julgou", f"{p['res']} {p['est']}")
        if op == "editar_por_id":
            r.check(p["res"] is not None and not p["res"].ok, f"{t}.edicao_recusada",
                    str(p["res"]))
        if op == "substituicao_direta":
            r.check(p["res"] is None, f"{t}.substituicao_recusada", str(p["res"]))


def test_T21b_resolucao_adotar_e_a_operacao_acha_a_copia(r):
    """O dono decide que foi o worker: TRANSFERENCIA_RESOLVER=<antiga>:adotar
    e redeploy → o boot passa a mudança a 'apagada' → a operação seguinte
    acha a cópia e a mudança conclui."""
    for op in ("edicao", "comentario"):
        out = _primeira_operacao_depois_do_reinicio(op, resolucao="adotar")
        t, d, copia = f"T21b.{op}", out["depois"], out["copia"]
        if op == "edicao":
            r.check((PRINCIPAL, "edit", copia) in d["ops"] and "R$ 89" in d["principal"][copia],
                    f"{t}.editou_a_copia", str(d["ops"]))
        else:
            r.check(d["respostas"] == [(PRINCIPAL, copia, "Esgotou")],
                    f"{t}.respondeu_a_copia", str(d["respostas"]))
        diario, no_ar, dono, rota = out["fim"]
        r.check(diario == [] and set(no_ar) == {canais.chave(canais.PRINCIPAL, copia)}
                and dono == canais.chave(canais.PRINCIPAL, copia) and rota == {},
                f"{t}.concluiu", f"{diario} {list(no_ar)} {dono} {rota}")


def test_T21c_resolucao_o_dono_apaga_a_copia_e_fica_apagado(r):
    out = _primeira_operacao_depois_do_reinicio("edicao", resolucao="dono_apaga_copia")
    antiga = out["antiga"]
    diario, no_ar, dono, rota = out["fim"]
    r.check(diario == [] and no_ar == {} and dono == antiga and rota == {},
            "T21c.fecha_sem_adotar_nada_no_ar", f"{diario} {no_ar} {dono} {rota}")
    r.check(out["suspeitas"] == [antiga], "T21c.a_conferencia_por_id_julga",
            str(out["suspeitas"]))


def test_T21d_resolucao_desfazer_retira_a_copia(r):
    out = _primeira_operacao_depois_do_reinicio("comentario", resolucao="desfazer")
    antiga = out["antiga"]
    diario, no_ar, dono, _rota = out["fim"]
    r.check(diario == [] and no_ar == {} and dono == antiga,
            "T21d.desfaz_e_a_copia_sai", f"{diario} {no_ar} {dono}")


def test_T22_reinicio_com_o_antigo_no_ar_a_copia_sai_e_a_operacao_fica_no_antigo(r):
    for op in ("edicao", "comentario"):
        out = _primeira_operacao_depois_do_reinicio(op, delete_saiu=False)
        t, p = f"T22.{op}", out["primeira"]
        copia, antiga = out["copia"], out["antiga"]
        real = canais.id_da_chave(antiga)
        r.check(out["caiu"] and out["fase_queda"] == "apagando" and copia is not None,
                f"{t}.queda_antes_do_delete_sair", f"{out['fase_queda']} {copia}")
        ops = p["ops"]
        r.check((PRINCIPAL, "delete", copia) in ops and copia not in p["principal"],
                f"{t}.a_copia_saiu", f"{ops} {p['principal']}")
        if op == "edicao":
            # a edição sai no ANTIGO; depois, a mesma escrita reavalia o canal
            # (o conteúdo é produto) e muda o post de novo, agora sem queda
            i_edit = ops.index((CANAL, "edit", real)) if (CANAL, "edit", real) in ops else None
            novos = [i for i, (cc, o, _x) in enumerate(ops) if cc == PRINCIPAL and o == "novo"]
            r.check(i_edit is not None and all(i > i_edit for i in novos)
                    and ops.index((PRINCIPAL, "delete", copia)) < i_edit,
                    f"{t}.a_copia_sai_e_so_entao_edita_o_antigo", str(ops))
            r.check(len(p["principal"]) == 1 and not p["cupons"]
                    and "R$ 89" in next(iter(p["principal"].values())),
                    f"{t}.depois_a_escrita_muda_de_canal", f"{p['principal']} {p['cupons']}")
        else:
            r.check(p["respostas"] == [(CANAL, real, "Esgotou")] and list(p["cupons"]) == [real]
                    and not p["principal"], f"{t}.respondeu_o_antigo",
                    f"{p['respostas']} {p['cupons']}")


# ── T23 / T24 / T25 / T26 ──────────────────────────────────────────
def _dono_apaga_durante_a_copia(c, antiga):
    """O DONO apaga o antigo enquanto a cópia sai (a releitura vê)."""
    copiar = saida.copiar_para

    async def copia_e_o_dono_apaga(canal, mensagem):
        enviada = await copiar(canal, mensagem)
        c.msgs.pop((CANAL, canais.id_da_chave(antiga)), None)
        return enviada
    saida.copiar_para = copia_e_o_dono_apaga
    return copiar


class _FalhaDesfazer:
    def __init__(self, modo, vezes=10 ** 6):
        self.modo, self.vezes, self.n = modo, vezes, 0
        self.real = _DESFAZER_REAL

    def __call__(self, antiga):
        self.n += 1
        if self.n > self.vezes:
            return self.real(antiga)
        if self.modo == "excecao":
            raise sqlite3.OperationalError("disk I/O error")
        return False


def _desfazer_sem_gravar(modo, reinicia):
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        copiar = _dono_apaga_durante_a_copia(c, antiga)
        transferencia.db_transferencia_desfazer = _FalhaDesfazer(modo)
        try:
            await _edicao_do_lider(n2, "R$ 99")
            out["meio"] = (db_transferencia(antiga), _textos(c, PRINCIPAL), _textos(c, CANAL),
                           E.principal_de(c, n2), dict(canais._DESVIO))
            await transferencia.retomar()          # o banco ainda não grava
            out["meio2"] = (db_transferencia(antiga), _textos(c, PRINCIPAL))
        finally:
            saida.copiar_para = copiar
            transferencia.db_transferencia_desfazer = _DESFAZER_REAL
        if reinicia:
            _reiniciar()
        out["retomada"] = await transferencia.retomar()
        out["fim"] = (antiga, E.principal_de(c, n2), db_transferencias(), E.publicados(c))
    E.cenario(corpo, cli=_cliente())
    return out


def _checar_desfazer_sem_gravar(r, out, t):
    d, principal, cupons, dono, rota = out["meio"]
    antiga = out["fim"][0]
    r.check(d is not None and d["fase"] == "copiada" and len(principal) == 1 and not cupons,
            f"{t}.meio.a_copia_fica_e_o_diario_nao_fecha", f"{d} {principal} {cupons}")
    r.check(dono == antiga and rota == {}, f"{t}.meio.a_copia_nao_e_adotada", f"{dono} {rota}")
    d2, principal2 = out["meio2"]
    r.check(d2 is not None and d2["fase"] == "copiada" and len(principal2) == 1,
            f"{t}.meio.retomada_sem_banco_nao_age", f"{d2} {principal2}")
    _a, dono, diario, no_ar = out["fim"]
    r.check(no_ar == {} and diario == [] and dono == antiga,
            f"{t}.com_o_banco_a_copia_sai_e_nunca_ressuscita", f"{no_ar} {diario} {dono}")


def test_T23_desfazer_nao_grava_false(r):
    for reinicia in (False, True):
        _checar_desfazer_sem_gravar(r, _desfazer_sem_gravar("false", reinicia),
                                    "T23" + (".reinicio" if reinicia else ""))


def test_T24_desfazer_nao_grava_excecao(r):
    for reinicia in (False, True):
        _checar_desfazer_sem_gravar(r, _desfazer_sem_gravar("excecao", reinicia),
                                    "T24" + (".reinicio" if reinicia else ""))


def test_T25_desfazer_sem_gravar_e_retirada_da_copia_falhando_com_reinicio(r):
    """1º o banco não grava o desfazer (nada sai); depois grava, mas a
    retirada da cópia falha; o processo reinicia; só então a cópia sai.
    Em nenhum momento a mudança é concluída nem o diário fecha com a cópia
    no ar."""
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        copiar = _dono_apaga_durante_a_copia(c, antiga)
        transferencia.db_transferencia_desfazer = _FalhaDesfazer("false", vezes=1)
        apagar = saida.apagar_em

        async def nao_retira(canal, msg_id):
            if canal == canais.PRINCIPAL:
                raise ConnectionError("a retirada da cópia caiu")
            return await apagar(canal, msg_id)
        saida.apagar_em = nao_retira
        try:
            await _edicao_do_lider(n2, "R$ 99")
            out["passo1"] = ((db_transferencia(antiga) or {}).get("fase"), len(c.no_canal(PRINCIPAL)))
            await transferencia.retomar()          # grava o desfazer; a retirada cai
            out["passo2"] = ((db_transferencia(antiga) or {}).get("fase"), len(c.no_canal(PRINCIPAL)))
        finally:
            saida.copiar_para = copiar
            saida.apagar_em = apagar
            transferencia.db_transferencia_desfazer = _DESFAZER_REAL
        out["carregou"] = _reiniciar()
        out["fase_boot"] = (transferencia._EM_CURSO.get(antiga) or {}).get("fase")
        await transferencia.retomar()
        out["fim"] = (antiga, E.principal_de(c, n2), db_transferencias(), E.publicados(c))
    E.cenario(corpo, cli=_cliente())
    r.check(out["passo1"] == ("copiada", 1), "T25.sem_gravar_nada_sai", str(out["passo1"]))
    r.check(out["passo2"] == ("desfazer", 1), "T25.gravou_e_a_retirada_caiu_o_diario_fica",
            str(out["passo2"]))
    r.check(out["carregou"] == 0 and out["fase_boot"] == "desfazer",
            "T25.o_boot_traz_o_desfazer_sem_desvio", f"{out['carregou']} {out['fase_boot']}")
    antiga, dono, diario, no_ar = out["fim"]
    r.check(no_ar == {} and diario == [] and dono == antiga,
            "T25.depois_do_reinicio_a_copia_sai_e_nunca_ressuscita", f"{no_ar} {diario} {dono}")


def test_T26_post_legitimo_com_o_banco_falhando_nao_se_perde(r):
    """O antigo NO AR: o banco não grava o pedido de exclusão ('apagando')
    nem o desfazer → o antigo NÃO é apagado e a cópia fica; reinício → a
    retomada (o antigo no ar) tira a cópia; o post segue inteiro no antigo
    e a escrita seguinte o muda de canal."""
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        apagando = transferencia.db_transferencia_apagando
        transferencia.db_transferencia_apagando = lambda a: False
        transferencia.db_transferencia_desfazer = _FalhaDesfazer("excecao")
        try:
            await _edicao_do_lider(n2, "R$ 99")
            out["meio"] = ((db_transferencia(antiga) or {}).get("fase"), _textos(c, PRINCIPAL),
                           _textos(c, CANAL), [op for op in c.ops_em(CANAL) if op[0] == "delete"])
        finally:
            transferencia.db_transferencia_apagando = apagando
            transferencia.db_transferencia_desfazer = _DESFAZER_REAL
        _reiniciar()
        await transferencia.retomar()
        out["depois"] = (E.principal_de(c, n2), db_transferencias(), _textos(c, PRINCIPAL),
                         _textos(c, CANAL))
        await _edicao_do_lider(n2, "R$ 89")
        out["fim"] = (E.principal_de(c, n2), _textos(c, PRINCIPAL), _textos(c, CANAL))
        out["antiga"] = antiga
    E.cenario(corpo, cli=_cliente())
    fase, principal, cupons, deletes = out["meio"]
    r.check(fase == "copiada" and len(principal) == 1 and len(cupons) == 1 and deletes == [],
            "T26.o_antigo_nao_e_apagado_sem_o_diario", f"{fase} {principal} {cupons} {deletes}")
    dono, diario, principal, cupons = out["depois"]
    r.check(dono == out["antiga"] and diario == [] and not principal and len(cupons) == 1
            and "R$ 99" in next(iter(cupons.values())), "T26.o_post_segue_inteiro_no_antigo",
            f"{dono} {diario} {principal} {cupons}")
    dono, principal, cupons = out["fim"]
    r.check(dono > 0 and len(principal) == 1 and not cupons
            and "R$ 89" in next(iter(principal.values())), "T26.a_escrita_seguinte_muda",
            f"{dono} {principal} {cupons}")


# ── T27 ────────────────────────────────────────────────────────────
def test_T27_dono_apaga_no_instante_do_delete_com_o_banco_falhando(r):
    """pts_count 0 (o dono apagou o antigo entre a releitura e o delete) e o
    banco não grava o desfazer. SEM reinício: a cópia fica, nunca é adotada,
    e sai quando o banco volta. COM reinício antes de o banco voltar: o
    diário diz 'apagando', o antigo sumiu e a cópia está no ar — não há
    prova de quem apagou: CONGELA (não adota, não apaga); o dono apaga a
    cópia e o post fica apagado — nunca ressuscita."""
    resultados = {}
    for reinicia in (False, True):
        out = {}

        async def corpo(c, reinicia=reinicia):
            _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
            apagar = saida.apagar_em

            async def dono_antes(canal, msg_id):
                if canal == canais.CUPONS:
                    c.msgs.pop((CANAL, msg_id), None)
                    return E.afetadas([msg_id], 0)
                return await apagar(canal, msg_id)
            saida.apagar_em = dono_antes
            transferencia.db_transferencia_desfazer = _FalhaDesfazer("false")
            try:
                await _edicao_do_lider(n2, "R$ 99")
                out["meio"] = ((db_transferencia(antiga) or {}).get("fase"),
                               len(c.no_canal(PRINCIPAL)), E.principal_de(c, n2))
                if reinicia:
                    _reiniciar()
            finally:
                saida.apagar_em = apagar
                transferencia.db_transferencia_desfazer = _DESFAZER_REAL
            await transferencia.retomar()
            out["fim"] = (antiga, E.principal_de(c, n2), db_transferencias(), E.publicados(c))
            if reinicia:
                # a resolução do dono: ele apagou de propósito → apaga a cópia
                c.msgs.pop((PRINCIPAL, next(iter(c.no_canal(PRINCIPAL)))), None)
                await transferencia.retomar()
                out["resolvido"] = (E.principal_de(c, n2), db_transferencias(), E.publicados(c))
        E.cenario(corpo, cli=_cliente())
        resultados[reinicia] = out
    out = resultados[False]
    antiga = out["fim"][0]
    r.check(out["meio"] == ("apagando", 1, antiga), "T27.meio.a_copia_fica_sem_ser_adotada",
            str(out["meio"]))
    _a, dono, diario, no_ar = out["fim"]
    r.check(no_ar == {} and diario == [] and dono == antiga,
            "T27.sem_reinicio_nunca_ressuscita", f"{no_ar} {diario} {dono}")
    _a, dono, diario, no_ar = resultados[True]["fim"]
    r.check(dono == antiga and len(no_ar) == 1 and len(diario) == 1
            and diario[0]["fase"] == "congelada",
            "T27.reinicio.congela_e_nao_ressuscita", f"{dono} {list(no_ar)} {diario}")
    dono, diario, no_ar = resultados[True]["resolvido"]
    r.check(dono == antiga and diario == [] and no_ar == {},
            "T27.reinicio.o_dono_apaga_a_copia_e_fica_apagado", f"{dono} {diario} {no_ar}")


# ── T28 / T29 / T30 ────────────────────────────────────────────────
def _orfa_fora_das_100(falhar_lote):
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
        for i in range(150):                       # 150 mensagens DEPOIS da órfã
            c._registrar(PRINCIPAL, f"outro post {i}", None)
        recentes = sorted(c.no_canal(PRINCIPAL), reverse=True)[:100]
        _reiniciar()
        ler = c.get_messages
        falhas = {"n": 1 if falhar_lote else 0}

        async def um_lote_cai(dest, ids=None, limit=None):
            if isinstance(ids, list) and falhas["n"]:
                falhas["n"] -= 1
                raise RuntimeError("lote caiu")     # não transitória: operar não repete
            return await ler(dest, ids=ids, limit=limit)
        c.get_messages = um_lote_cai
        await transferencia.retomar()
        out["1a"] = (orfa in c.no_canal(PRINCIPAL), db_transferencia(antiga))
        await transferencia.retomar()
        out["2a"] = (orfa in c.no_canal(PRINCIPAL), db_transferencias(), len(c.no_canal(PRINCIPAL)))
        out["orfa_fora_das_100"] = orfa not in recentes
    E.cenario(corpo, cli=_cliente())
    return out


def test_T28_orfa_fora_das_100_mais_novas_e_achada(r):
    out = _orfa_fora_das_100(falhar_lote=False)
    r.check(out["orfa_fora_das_100"], "T28.a_orfa_esta_fora_das_100_mais_novas")
    no_ar, diario = out["1a"]
    r.check(not no_ar and diario is None, "T28.a_busca_cobre_o_intervalo_e_a_orfa_sai",
            f"{no_ar} {diario}")
    _no_ar, diario, n = out["2a"]
    r.check(diario == [] and n == 150, "T28.os_150_posts_ficam", f"{diario} {n}")


def test_T29_lote_da_busca_falha_o_diario_nao_fecha(r):
    out = _orfa_fora_das_100(falhar_lote=True)
    no_ar, diario = out["1a"]
    r.check(no_ar and diario is not None and diario["fase"] == "desfazer",
            "T29.sem_prova_do_intervalo_a_orfa_fica_e_o_diario_tambem", f"{no_ar} {diario}")
    no_ar, diario, n = out["2a"]
    r.check(not no_ar and diario == [] and n == 150, "T29.na_proxima_a_orfa_sai",
            f"{no_ar} {diario} {n}")


def test_T29b_resposta_estranha_na_busca_nao_prova_o_intervalo(r):
    """Um lote devolve uma mensagem que NÃO foi pedida: a resposta não prova
    nada — a órfã fica e o diário não fecha; na próxima, ela sai."""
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
        _reiniciar()
        ler = c.get_messages
        estranhas = {"n": 1}

        async def estranha(dest, ids=None, limit=None):
            res = await ler(dest, ids=ids, limit=limit)
            if isinstance(ids, list) and estranhas["n"]:
                estranhas["n"] -= 1
                return list(res) + [types.SimpleNamespace(id=max(ids) + 999, message="x")]
            return res
        c.get_messages = estranha
        await transferencia.retomar()
        out["1a"] = (orfa in c.no_canal(PRINCIPAL), (db_transferencia(antiga) or {}).get("fase"))
        await transferencia.retomar()
        out["2a"] = (orfa in c.no_canal(PRINCIPAL), db_transferencias())
    E.cenario(corpo, cli=_cliente())
    r.check(out["1a"] == (True, "desfazer"), "T29b.resposta_estranha_nao_fecha", str(out["1a"]))
    r.check(out["2a"] == (False, []), "T29b.na_proxima_a_orfa_sai", str(out["2a"]))


# ── T32 ────────────────────────────────────────────────────────────
def test_T32_apagando_com_o_antigo_e_a_copia_sumidos_nunca_conclui(r):
    """Queda logo depois do delete do antigo e, antes do reinício, o DONO
    apaga a cópia: 'apagando', os dois sumidos → nada a adotar: desfaz (o
    diário fecha sem trocar a chave) e a conferência por id julga o post."""
    out = {"suspeitas": []}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        await _queda_no_delete_do_antigo(c, n2, delete_saiu=True)
        copia = next(iter(c.no_canal(PRINCIPAL)))
        c.msgs.pop((PRINCIPAL, copia))                 # o dono apaga a cópia
        _reiniciar()
        apagados_pelo_worker.ao_suspeitar(lambda mid, via: out["suspeitas"].append(mid))
        try:
            await transferencia.retomar()
        finally:
            apagados_pelo_worker._AO_SUSPEITAR.clear()
        out["fim"] = (antiga, E.principal_de(c, n2), db_transferencias(), E.publicados(c),
                      canais.desviado(antiga))
    E.cenario(corpo, cli=_cliente())
    antiga, dono, diario, no_ar, desviado = out["fim"]
    r.check(dono == antiga and diario == [] and no_ar == {} and not desviado,
            "T32.nunca_conclui_para_a_copia_sumida", f"{dono} {diario} {desviado}")
    r.check(out["suspeitas"] == [antiga], "T32.a_conferencia_por_id_julga",
            str(out["suspeitas"]))


def test_T30_sem_o_topo_do_canal_novo_a_mudanca_nao_comeca(r):
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        recentes = saida.recentes

        async def sem_topo(canal, limite):
            raise ConnectionError("sem leitura")
        saida.recentes = sem_topo
        try:
            await _edicao_do_lider(n2, "R$ 99")
        finally:
            saida.recentes = recentes
        out["fim"] = (antiga, E.principal_de(c, n2), db_transferencias(), c.ops_em(PRINCIPAL))
    E.cenario(corpo, cli=_cliente())
    antiga, dono, diario, ops = out["fim"]
    r.check(dono == antiga and diario == [] and ops == [], "T30.nenhum_passo_sem_o_topo",
            f"{dono} {diario} {ops}")


# ── T31 ────────────────────────────────────────────────────────────
def test_T31_diario_ilegivel_nao_vira_diario_vazio(r):
    """Leitura do diário com o banco fora: db_transferencias LEVANTA (não
    devolve [], que seria "nada pendente") e carregar levanta — o boot
    (T20) para em vez de subir os handlers."""
    from database import _init_db as reabrir
    _fechar_db()
    try:
        try:
            db_transferencias()
            r.check(False, "T31.db_transferencias_levanta", "devolveu sem levantar")
        except Exception as e:
            r.check(True, "T31.db_transferencias_levanta", type(e).__name__)
        try:
            transferencia.carregar()
            r.check(False, "T31.carregar_levanta", "devolveu sem levantar")
        except Exception as e:
            r.check(True, "T31.carregar_levanta", type(e).__name__)
    finally:
        reabrir()
    r.check(db_transferencias() == [], "T31.com_o_banco_de_volta_le_vazio")


# ── T33 ────────────────────────────────────────────────────────────
def test_T33_o_banco_so_aceita_as_transicoes_do_diario(r):
    """A ordem do diário vale também NO BANCO (a 2ª barreira): sem
    'copiada' não há 'apagando'; sem 'apagando' não há 'apagada'; a
    'apagada' não volta a 'desfazer'; um post não abre duas mudanças."""
    from database import (db_transferencia_abrir, db_transferencia_apagada,
                          db_transferencia_apagando, db_transferencia_congelada,
                          db_transferencia_copiada, db_transferencia_desfazer)
    out = {}

    async def corpo(c):
        b = 901                                   # congelada: só a partir de 'apagando'
        db_transferencia_abrir(b, "cupons", "x", 1.0, 10)
        out["congela_de_pedida"] = db_transferencia_congelada(b)
        db_transferencia_copiada(b, -6)
        out["congela_de_copiada"] = db_transferencia_congelada(b)
        db_transferencia_apagando(b)
        out["congela_de_apagando"] = db_transferencia_congelada(b)
        out["congelada_adota"] = db_transferencia_apagada(b)
        a = 900
        out["abre"] = db_transferencia_abrir(a, "cupons", "x", 1.0, 10)
        out["abre_de_novo"] = db_transferencia_abrir(a, "cupons", "x", 1.0, 10)
        out["apagando_sem_copiada"] = db_transferencia_apagando(a)
        out["apagada_sem_apagando"] = db_transferencia_apagada(a)
        out["copiada"] = db_transferencia_copiada(a, -5)
        out["apagada_de_copiada"] = db_transferencia_apagada(a)
        out["apagando"] = db_transferencia_apagando(a)
        out["apagada"] = db_transferencia_apagada(a)
        out["desfazer_de_apagada"] = db_transferencia_desfazer(a)
        out["fase"] = (db_transferencia(a) or {}).get("fase")
    E.cenario(corpo, cli=_cliente())
    r.check(out["abre"] and not out["abre_de_novo"], "T33.uma_mudanca_por_post", str(out))
    r.check(not out["apagando_sem_copiada"] and not out["apagada_sem_apagando"]
            and not out["apagada_de_copiada"], "T33.sem_pular_fase", str(out))
    r.check(out["copiada"] and out["apagando"] and out["apagada"]
            and not out["desfazer_de_apagada"] and out["fase"] == "apagada",
            "T33.a_ordem_e_a_apagada_so_conclui", str(out))
    r.check(not out["congela_de_pedida"] and not out["congela_de_copiada"]
            and out["congela_de_apagando"] and out["congelada_adota"],
            "T33.congelada_so_de_apagando_e_so_ela_adota", str(out))


# ══════════════════════════════════════════════════════════════════
# COMANDO MESTRE (16/12) — COPIADA com leitura incerta; a cópia confirmada
# antes de apagar o antigo
# ══════════════════════════════════════════════════════════════════
def _copiada_com_leitura_falhando(antigo_no_ar):
    """Queda logo antes de gravar 'apagando' (o diário em 'copiada') →
    REINÍCIO com o Telegram SEM leitura → a 1ª edição e o 1º comentário
    não saem; o Telegram volta → a mudança se resolve."""
    out = {"suspeitas": []}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        apagando = transferencia.db_transferencia_apagando

        def cai(_a):
            raise asyncio.CancelledError()
        transferencia.db_transferencia_apagando = cai
        try:
            out["caiu"] = await _morre_depois(_edicao_do_lider(n2, "R$ 99"))
        finally:
            transferencia.db_transferencia_apagando = apagando
        out["fase_queda"] = (db_transferencia(antiga) or {}).get("fase")
        copia = next(iter(c.no_canal(PRINCIPAL)), None)
        if not antigo_no_ar:
            c.msgs.pop((CANAL, canais.id_da_chave(antiga)), None)   # o dono apagou
        _reiniciar()
        ler = saida.ler_em

        async def sem_leitura(canal, msg_id):
            raise RuntimeError("Telegram sem leitura")
        saida.ler_em = sem_leitura
        ops = len(c.ops)
        erro = None
        try:
            await _edicao_do_lider(n2, "R$ 89")
            try:
                await saida.responder(antiga, "Esgotou")
            except RuntimeError as e:
                erro = str(e)
            await transferencia.retomar()          # a retomada também não decide
        finally:
            saida.ler_em = ler
        out["sem_leitura"] = ([(cc, op, i) for _t, cc, op, i in c.ops[ops:]], list(c.respostas),
                              erro, (db_transferencia(antiga) or {}).get("fase"),
                              E.principal_de(c, n2))
        apagados_pelo_worker.ao_suspeitar(lambda mid, via: out["suspeitas"].append(mid))
        try:
            if antigo_no_ar:
                await _edicao_do_lider(n2, "R$ 79")     # o Telegram voltou: a 1ª operação
            else:
                await transferencia.retomar()
        finally:
            apagados_pelo_worker._AO_SUSPEITAR.clear()
        out["voltou"] = (db_transferencias(), _textos(c, PRINCIPAL), _textos(c, CANAL),
                         E.principal_de(c, n2), copia)
        out["antiga"] = antiga
    E.cenario(corpo, cli=_cliente())
    return out


def test_T34_copiada_com_leitura_falhando_rota_incerta(r):
    for no_ar in (True, False):
        out = _copiada_com_leitura_falhando(no_ar)
        t = "T34.antigo_no_ar" if no_ar else "T34.antigo_sumido"
        antiga = out["antiga"]
        r.check(out["caiu"] and out["fase_queda"] == "copiada", f"{t}.queda_em_copiada",
                str(out["fase_queda"]))
        ops, respostas, erro, fase, dono = out["sem_leitura"]
        r.check(ops == [] and respostas == [] and erro and "rota incerta" in erro,
                f"{t}.sem_leitura_nada_sai_no_post", f"{ops} {respostas} {erro}")
        r.check(fase == "copiada" and dono == antiga, f"{t}.sem_leitura_o_diario_fica",
                f"{fase} {dono}")
        diario, principal, cupons, dono, copia = out["voltou"]
        if no_ar:
            # a cópia sai, a edição sai no antigo e a escrita muda de canal sem queda
            r.check(diario == [] and copia not in principal and len(principal) == 1
                    and not cupons and "R$ 79" in next(iter(principal.values()))
                    and dono > 0, f"{t}.com_leitura_resolve_e_segue",
                    f"{diario} {principal} {cupons} {dono}")
        else:
            r.check(diario == [] and principal == {} and cupons == {} and dono == antiga
                    and out["suspeitas"] == [antiga], f"{t}.com_leitura_desfaz_e_a_conferencia_julga",
                    f"{diario} {principal} {cupons} {dono} {out['suspeitas']}")


def test_T35_a_copia_sumida_antes_da_exclusao_o_antigo_fica(r):
    """A cópia some logo depois de sair (o dono a apagou): a confirmação da
    cópia antes do pedido de exclusão vê — o antigo NÃO é apagado, a
    mudança é desfeita e o post segue inteiro no canal de antes."""
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        copiar = saida.copiar_para

        async def copia_some(canal, mensagem):
            enviada = await copiar(canal, mensagem)
            c.msgs.pop((PRINCIPAL, enviada.id), None)
            return enviada
        saida.copiar_para = copia_some
        try:
            await _edicao_do_lider(n2, "R$ 99")
        finally:
            saida.copiar_para = copiar
        out["fim"] = (antiga, E.principal_de(c, n2), db_transferencias(), _textos(c, PRINCIPAL),
                      _textos(c, CANAL), [op for op in c.ops_em(CANAL) if op[0] == "delete"])
    E.cenario(corpo, cli=_cliente())
    antiga, dono, diario, principal, cupons, deletes = out["fim"]
    r.check(deletes == [] and dono == antiga and diario == [] and not principal
            and len(cupons) == 1 and "R$ 99" in next(iter(cupons.values())),
            "T35.o_antigo_nao_sai_sem_a_copia_confirmada",
            f"{deletes} {dono} {diario} {principal} {cupons}")


def test_T36_resolucao_manual_so_vale_para_a_congelada(r):
    """TRANSFERENCIA_RESOLVER para uma mudança que NÃO está congelada é
    ignorada no boot: a fase fica, nada é adotado — a decisão do dono só
    substitui a dúvida JÁ congelada, nunca a prova nem a leitura. Vale para
    'copiada' (queda antes do pedido de exclusão) e para 'apagando' (queda
    logo depois dele, ainda não lida: a 1ª operação ou a retomada é que
    decide — e congela)."""
    resultados = {}
    for fase in ("copiada", "apagando"):
        out = {}

        async def corpo(c, fase=fase):
            _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
            if fase == "copiada":
                apagando = transferencia.db_transferencia_apagando

                def cai(_a):
                    raise asyncio.CancelledError()
                transferencia.db_transferencia_apagando = cai
                try:
                    await _morre_depois(_edicao_do_lider(n2, "R$ 99"))
                finally:
                    transferencia.db_transferencia_apagando = apagando
            else:
                await _queda_no_delete_do_antigo(c, n2, delete_saiu=True)
            os.environ["TRANSFERENCIA_RESOLVER"] = f"{antiga}:adotar"
            try:
                out["desvios"] = _reiniciar()
            finally:
                os.environ.pop("TRANSFERENCIA_RESOLVER", None)
            out["fase"] = ((transferencia._EM_CURSO.get(antiga) or {}).get("fase"),
                           (db_transferencia(antiga) or {}).get("fase"))
            out["rota"] = canais.desviado(antiga)
        E.cenario(corpo, cli=_cliente())
        resultados[fase] = out
    for fase, out in resultados.items():
        r.check(out["fase"] == (fase, fase) and out["desvios"] == 0 and not out["rota"],
                f"T36.{fase}.ignorada_fora_da_congelada", f"{out}")


# ══════════════════════════════════════════════════════════════════
# CONVERGÊNCIA × MUDANÇA DE CANAL PENDENTE (revisão de 16/12)
# Post com mudança em aberto (qualquer fase, o desvio inclusive) fica FORA
# da convergência: não funde, não é fundido, não bloqueia, não cobre. Cada
# teste tem o CONTROLE sem a pendência (prova que o cenário fundiria) e
# confere o BANCO (post_estado, post_exibida, oferta_index).
# ══════════════════════════════════════════════════════════════════
from database_posts import db_registrar_conflito  # noqa: E402,F401  (o módulo real)
from pipeline import convergencia as CV                             # noqa: E402

_FASES_ABERTAS = ("pedida", "copiada", "apagando", "congelada", "desfazer", "apagada",
                  "so_desvio")


def _produto_no_banco(mid, pids, score=5):
    """Post vivo do principal exibindo os produtos `pids` (âncoras fortes)."""
    chaves = [f"shopee|{p}" for p in pids]
    db_registrar_post(mid, chaves, score, f"post {mid}", "shopee", "-1009100000001",
                      time.time() + 3600, 0, exibidas=chaves)
    return chaves


def _pendente_no_banco(antiga, fase, nova=-77001):
    """A mudança de canal de `antiga` aberta até `fase` — no diário (banco) e
    na memória, como o boot (carregar) a deixa."""
    from database import (db_transferencia_abrir, db_transferencia_apagada,
                          db_transferencia_apagando, db_transferencia_congelada,
                          db_transferencia_copiada, db_transferencia_desfazer)
    if fase == "so_desvio":                      # o desvio ainda não concluído
        canais.desviar(antiga, nova)
        return
    db_transferencia_abrir(antiga, "cupons", "x", time.time(), 0)
    if fase != "pedida":
        db_transferencia_copiada(antiga, nova)
    if fase in ("apagando", "congelada", "apagada"):
        db_transferencia_apagando(antiga)
    if fase == "congelada":
        db_transferencia_congelada(antiga)
    if fase == "apagada":
        db_transferencia_apagada(antiga)
        canais.desviar(antiga, nova)
    if fase == "desfazer":
        db_transferencia_desfazer(antiga)
    transferencia._EM_CURSO[antiga] = db_transferencia(antiga)


def _banco(mids, chaves):
    """O estado lógico: (fused_into, delete_status) e a composição exibida de
    cada post, e o dono de cada âncora."""
    with _db() as db:
        posts = {m: tuple(db.execute("SELECT fused_into, delete_status FROM post_estado"
                                     " WHERE msg_id_dest=?", (m,)).fetchone() or ())
                 for m in mids}
        exib = {m: sorted(r[0] for r in db.execute(
            "SELECT identity FROM post_exibida WHERE msg_id_dest=?", (m,))) for m in mids}
        donos = {k: (db.execute("SELECT msg_id_dest FROM oferta_index WHERE identity=?",
                                (k,)).fetchone() or [None])[0] for k in chaves}
    return posts, exib, donos


def _conflitos(alvo):
    with _db() as db:
        return [r[0] for r in db.execute(
            "SELECT exclusivas FROM conflito_estrutural WHERE alvo=?", (alvo,))]


def _consolidar(montar, escrito, pendente=None, fase="congelada"):
    """Monta os posts, abre (ou não) a mudança, consolida; devolve
    (fundidos, banco antes, banco depois, remoções agendadas)."""
    out = {}

    async def corpo(c):
        mids, chaves = montar()
        if pendente is not None:
            _pendente_no_banco(pendente, fase)
        antes = _banco(mids, chaves)
        out["fundidos"] = await CV.consolidar(escrito)
        out["remocoes"] = sorted(CV._EM_CURSO)
        out["depois"] = _banco(mids, chaves)
        out["antes"] = antes
        await _drenar_remocoes()
    E.cenario(corpo, cli=_cliente())
    return out


# ── T37 ────────────────────────────────────────────────────────────
def test_T37_escrito_em_mudanca_nao_consolida(r):
    def montar():
        return [41001, 41002], (_produto_no_banco(41001, ["37A", "37B"])
                                + _produto_no_banco(41002, ["37A"]))
    ctl = _consolidar(montar, 41001)
    r.check(ctl["fundidos"] == [41002] and ctl["depois"][0][41002][0] == 41001,
            "T37.controle_funde", str(ctl["fundidos"]))
    for fase in _FASES_ABERTAS:
        out = _consolidar(montar, 41001, pendente=41001, fase=fase)
        r.check(out["fundidos"] == [] and out["depois"] == out["antes"]
                and out["remocoes"] == [], f"T37.{fase}.nada_muda_no_banco_nem_agenda",
                f"{out['fundidos']} {out['remocoes']} {out['depois']}")
    # o escrito em mudança nem disputa os locks dos vizinhos: com o lock do
    # vizinho preso por outra tarefa, consolidar volta na hora
    out = {}

    async def corpo(c):
        montar()
        _pendente_no_banco(41001, "congelada")
        trava = await exclusao.lock_post(41002)
        await trava.acquire()
        try:
            out["r"] = await asyncio.wait_for(CV.consolidar(41001), 0.5)
        except asyncio.TimeoutError:
            out["r"] = "esperou o lock do vizinho"
        finally:
            trava.release()
    E.cenario(corpo, cli=_cliente())
    r.check(out["r"] == [], "T37.nem_espera_o_lock_do_vizinho", str(out["r"]))


# ── T38 ────────────────────────────────────────────────────────────
def test_T38_vizinho_em_mudanca_nem_perde_nem_fica(r):
    def perde():            # 41011 (pendente) contido no escrito 41012 → seria o perdedor
        return [41011, 41012], (_produto_no_banco(41011, ["38A"])
                                + _produto_no_banco(41012, ["38A", "38B"]))

    def fica():             # o escrito 41014 contido no 41013 (pendente) → 41013 ficaria
        return [41013, 41014], (_produto_no_banco(41013, ["38C", "38D"])
                                + _produto_no_banco(41014, ["38C"]))
    ctl1, ctl2 = _consolidar(perde, 41012), _consolidar(fica, 41014)
    r.check(ctl1["fundidos"] == [41011] and ctl2["fundidos"] == [41014]
            and ctl2["depois"][0][41014][0] == 41013, "T38.controle_funde",
            f"{ctl1['fundidos']} {ctl2['fundidos']}")
    for fase in _FASES_ABERTAS:
        o1 = _consolidar(perde, 41012, pendente=41011, fase=fase)
        o2 = _consolidar(fica, 41014, pendente=41013, fase=fase)
        r.check(o1["fundidos"] == [] and o1["depois"] == o1["antes"] and o1["remocoes"] == [],
                f"T38.{fase}.nao_vira_perdedor", f"{o1['fundidos']} {o1['depois']}")
        r.check(o2["fundidos"] == [] and o2["depois"] == o2["antes"] and o2["remocoes"] == [],
                f"T38.{fase}.nao_vira_sobrevivente", f"{o2['fundidos']} {o2['depois']}")


# ── T39 ────────────────────────────────────────────────────────────
def _corrida_no_lock(quem):
    """consolidar(41022) monta o plano (41021 perderia) e ESPERA o lock do
    41021; a mudança de canal começa (o diário abre) durante a espera — do
    vizinho (`quem`='vizinho') ou do próprio escrito ('escrito') — ou não
    (None, o controle)."""
    out = {}

    async def corpo(c):
        chaves = _produto_no_banco(41021, ["39A"]) + _produto_no_banco(41022, ["39A", "39B"])
        trava = await exclusao.lock_post(41021)
        await trava.acquire()
        tarefa = asyncio.get_running_loop().create_task(CV.consolidar(41022))
        await asyncio.sleep(0.01)                  # plano feito; esperando o lock
        out["esperando"] = not tarefa.done()
        if quem == "vizinho":
            _pendente_no_banco(41021, "pedida")
        elif quem == "escrito":
            _pendente_no_banco(41022, "pedida")
        antes = _banco([41021, 41022], chaves)
        trava.release()
        out["fundidos"] = await tarefa
        out["remocoes"] = sorted(CV._EM_CURSO)
        out["antes"], out["depois"] = antes, _banco([41021, 41022], chaves)
        await _drenar_remocoes()
    E.cenario(corpo, cli=_cliente())
    return out


def _corrida_tres(pendente):
    """O escrito 41027 {A,B,C} cobriria os dois vizinhos, que também se
    contêm (41025 {A} ⊂ 41026 {A,B}). Ele entra em mudança enquanto espera
    o lock: NENHUMA fusão sai — nem entre os vizinhos."""
    out = {}

    async def corpo(c):
        chaves = (_produto_no_banco(41025, ["39C"]) + _produto_no_banco(41026, ["39C", "39D"])
                  + _produto_no_banco(41027, ["39C", "39D", "39E"]))
        trava = await exclusao.lock_post(41025)
        await trava.acquire()
        tarefa = asyncio.get_running_loop().create_task(CV.consolidar(41027))
        await asyncio.sleep(0.01)
        if pendente:
            _pendente_no_banco(41027, "pedida")
        antes = _banco([41025, 41026, 41027], chaves)
        trava.release()
        out["fundidos"] = await tarefa
        out["antes"], out["depois"] = antes, _banco([41025, 41026, 41027], chaves)
        out["remocoes"] = sorted(CV._EM_CURSO)
        await _drenar_remocoes()
    E.cenario(corpo, cli=_cliente())
    return out


def test_T39_mudanca_que_comeca_na_espera_do_lock_impede_a_fusao(r):
    ctl = _corrida_no_lock(None)
    r.check(ctl["esperando"] and ctl["fundidos"] == [41021]
            and ctl["depois"][0][41021][0] == 41022, "T39.controle_funde", str(ctl["fundidos"]))
    for quem in ("vizinho", "escrito"):
        out = _corrida_no_lock(quem)
        r.check(out["esperando"] and out["fundidos"] == [] and out["depois"] == out["antes"]
                and out["remocoes"] == [], f"T39.{quem}.revalidado_sob_o_lock_nada_muda",
                f"{out['fundidos']} {out['remocoes']} {out['depois']}")
    ctl3, out3 = _corrida_tres(False), _corrida_tres(True)
    r.check(sorted(ctl3["fundidos"]) == [41025, 41026], "T39.tres.controle_funde_os_dois",
            str(ctl3["fundidos"]))
    r.check(out3["fundidos"] == [] and out3["depois"] == out3["antes"] and out3["remocoes"] == [],
            "T39.tres.escrito_em_mudanca_nem_entre_os_vizinhos_funde",
            f"{out3['fundidos']} {out3['depois']}")


# ── T40 ────────────────────────────────────────────────────────────
def test_T40_normais_convergem_com_um_terceiro_congelado_na_regiao(r):
    def montar():
        return [41031, 41032, 41033], (_produto_no_banco(41031, ["40A", "40B", "40C"])
                                       + _produto_no_banco(41032, ["40A"])
                                       + _produto_no_banco(41033, ["40A", "40B"]))
    ctl = _consolidar(montar, 41033)
    r.check(sorted(ctl["fundidos"]) == [41032, 41033]
            and ctl["depois"][0][41032][0] == 41031 and ctl["depois"][0][41033][0] == 41031,
            "T40.controle_tudo_no_container", str(ctl["fundidos"]))
    out = _consolidar(montar, 41033, pendente=41031, fase="congelada")
    posts, exib, _donos = out["depois"]
    r.check(out["fundidos"] == [41032] and posts[41032][0] == 41033 and posts[41033][0] is None
            and out["remocoes"] == [41032], "T40.os_normais_convergem",
            f"{out['fundidos']} {posts} {out['remocoes']}")
    r.check(posts[41031] == out["antes"][0][41031] and exib[41031] == out["antes"][1][41031],
            "T40.o_congelado_intocado", f"{posts[41031]} {exib[41031]}")


# ── T41 ────────────────────────────────────────────────────────────
def test_T41_resolvida_a_mudanca_a_convergencia_volta(r):
    out = {}

    async def corpo(c):
        chaves = _produto_no_banco(41041, ["41A", "41B"]) + _produto_no_banco(41042, ["41A"])
        _pendente_no_banco(41041, "congelada")
        out["pendente"] = await CV.consolidar(41041)
        from database import db_transferencia_fechar
        db_transferencia_fechar(41041)             # resolvida (desfeita): a linha fecha
        transferencia._fechado(41041)
        out["resolvida"] = await CV.consolidar(41041)
        out["banco"] = _banco([41041, 41042], chaves)
        await _drenar_remocoes()
    E.cenario(corpo, cli=_cliente())
    posts = out["banco"][0]
    r.check(out["pendente"] == [] and out["resolvida"] == [41042] and posts[41042][0] == 41041,
            "T41.depois_de_resolvida_funde", f"{out['pendente']} {out['resolvida']} {posts}")


# ── T42 ────────────────────────────────────────────────────────────
def _avaliar(montar, alvo, exibidas, pendente=None, fase="congelada"):
    out = {}

    async def corpo(c):
        montar()
        if pendente is not None:
            _pendente_no_banco(pendente, fase)
        v = CV.avaliar(alvo, [f"shopee|{p}" for p in exibidas], 5, chat="t", msg_id=1)
        out["v"] = (v.permitido, v.motivo, sorted(v.plano.fusoes))
        out["conflitos"] = _conflitos(alvo)
    E.cenario(corpo, cli=_cliente())
    return out


def test_T42_avaliar_nao_ve_o_post_em_mudanca(r):
    """O post em mudança não cria conflito falso (bloquear a escrita do
    vizinho por causa dele) nem autoriza por ele (a escrita que só seria
    resolvida fundindo-o): o veredito é o de um mundo sem ele."""
    def falso_conflito():   # 41051 (pendente) {A,B} × a escrita de 41052 {A,C}: parcial
        _produto_no_banco(41051, ["42A", "42B"])
        _produto_no_banco(41052, ["42A", "42C"])
    ctl = _avaliar(falso_conflito, 41052, ["42A", "42C"])
    r.check(ctl["v"][0] is False and ctl["conflitos"], "T42.controle_bloqueia",
            str(ctl))
    for fase in _FASES_ABERTAS:
        out = _avaliar(falso_conflito, 41052, ["42A", "42C"], pendente=41051, fase=fase)
        r.check(out["v"][0] is True and out["conflitos"] == [],
                f"T42.{fase}.sem_conflito_falso_nem_registro", str(out))

    def permissao():        # 41061 (pendente) {A,B,C} cobriria a escrita de 41063 {A,B} e o 41062 {B,C}
        _produto_no_banco(41061, ["43A", "43B", "43C"])
        _produto_no_banco(41062, ["43B", "43C"])
        _produto_no_banco(41063, ["43A"])
    ctl = _avaliar(permissao, 41063, ["43A", "43B"])
    r.check(ctl["v"][0] is True and any(41061 in f for f in ctl["v"][2]),
            "T42.controle_permite_porque_o_container_resolve", str(ctl))
    for fase in _FASES_ABERTAS:
        out = _avaliar(permissao, 41063, ["43A", "43B"], pendente=41061, fase=fase)
        # sem o post em mudança, a escrita de 41063 {A,B} × 41062 {B,C} é
        # parcial: bloqueia pelo conflito LEGÍTIMO entre os dois normais
        r.check(out["v"][0] is False and not any(41061 in f for f in out["v"][2])
                and len(out["conflitos"]) == 1 and "shopee|43C" in out["conflitos"][0]
                and "43A" not in out["conflitos"][0],
                f"T42.{fase}.sem_permissao_que_dependa_do_post_em_mudanca", str(out))


# ── T44 ────────────────────────────────────────────────────────────
def test_T44_post_fundido_durante_a_mudanca_nao_muda_de_canal(r):
    """A convergência funde o post enquanto a mudança faz I/O antes de abrir
    o diário (o caso da substituição, que muda a chave nova sem o lock
    dela): a mudança confere que o post segue vivo, sem await até o diário
    abrir, e NÃO começa — nada copiado, nada apagado, diário vazio."""
    out = {}

    async def corpo(c):
        _n1_, n2, antiga = await _campanha_no_canal_de_cupons(c)
        recentes = saida.recentes

        async def funde_no_meio(canal, limite):
            with _db() as db:                       # a fusão que se intercalou
                db.execute("UPDATE post_estado SET fused_into=99999 WHERE msg_id_dest=?",
                           (antiga,))
            return await recentes(canal, limite)
        saida.recentes = funde_no_meio
        ops = len(c.ops)
        try:
            out["chave"] = await transferencia.no_canal(antiga, canais.PRINCIPAL)
        finally:
            saida.recentes = recentes
        out["fim"] = (antiga, db_transferencias(), [(cc, op) for _t, cc, op, _i in c.ops[ops:]],
                      len(c.no_canal(PRINCIPAL)), len(c.no_canal(CANAL)))
    E.cenario(corpo, cli=_cliente())
    antiga, diario, ops, np_, nc = out["fim"]
    r.check(out["chave"] == antiga and diario == [] and ops == [] and np_ == 0 and nc == 1,
            "T44.post_morto_nao_muda", f"{out['chave']} {diario} {ops} {np_} {nc}")



def _resolvida(antiga):
    """A mudança resolvida (desfeita): a linha do diário fecha; memória e
    desvio também."""
    from database import db_transferencia_fechar
    db_transferencia_fechar(antiga)
    transferencia._fechado(antiga)


def _veredito(v):
    return (v.permitido, v.motivo, sorted(map(str, v.plano.fusoes)), list(v.plano.conflitos))


# ── T45 ────────────────────────────────────────────────────────────
def _avaliar_alvo(montar, alvo, exibidas, fase=None):
    """avaliar() da escrita em `alvo` — com a mudança do PRÓPRIO alvo aberta
    até `fase` (None = sem mudança) — e, depois de resolvida, de novo."""
    out = {}

    async def corpo(c):
        mids, chaves = montar()
        if fase is not None:
            _pendente_no_banco(alvo, fase)
        antes = _banco(mids, chaves)
        out["v"] = _veredito(CV.avaliar(alvo, [f"shopee|{p}" for p in exibidas], 5,
                                        chat="t", msg_id=1))
        out["conflitos"] = _conflitos(alvo)
        out["banco_igual"] = _banco(mids, chaves) == antes
        if fase is not None:
            _resolvida(alvo)
            out["depois"] = _veredito(CV.avaliar(alvo, [f"shopee|{p}" for p in exibidas], 5,
                                                 chat="t", msg_id=2))
            out["conflitos_depois"] = _conflitos(alvo)
    E.cenario(corpo, cli=_cliente())
    return out


def test_T45_avaliar_com_o_proprio_alvo_em_mudanca(r):
    """O alvo em mudança não é avaliado: o veredito não bloqueia por ele nem
    autoriza contando com a fusão dele (a consolidação o deixa de fora); nada
    é gravado. Resolvida a mudança, o veredito volta a ser o de sempre."""
    def conflito():        # 41071 {A,B} × a escrita de 41072 {A,C}: parcial
        return [41071, 41072], (_produto_no_banco(41071, ["45A", "45B"])
                                + _produto_no_banco(41072, ["45A", "45C"]))

    def redundante():      # a escrita de 41074 {A,B} fica contida no 41073 {A,B,C}
        return [41073, 41074], (_produto_no_banco(41073, ["46A", "46B", "46C"])
                                + _produto_no_banco(41074, ["46A"]))
    c1 = _avaliar_alvo(conflito, 41072, ["45A", "45C"])
    r.check(c1["v"][0] is False and c1["v"][3] and len(c1["conflitos"]) == 1
            and "shopee|45B" in c1["conflitos"][0], "T45.controle_bloqueia_e_registra", str(c1))
    c2 = _avaliar_alvo(redundante, 41074, ["46A", "46B"])
    r.check(c2["v"][0] is True and any("(41074, 41073" in f for f in c2["v"][2])
            and c2["conflitos"] == [], "T45.controle_permite_pela_fusao_do_alvo", str(c2))
    for fase in _FASES_ABERTAS:
        o1 = _avaliar_alvo(conflito, 41072, ["45A", "45C"], fase)
        r.check(o1["v"] == (True, "", [], []) and o1["conflitos"] == [] and o1["banco_igual"],
                f"T45.{fase}.sem_conflito_nem_registro", str(o1))
        r.check(o1["depois"] == c1["v"] and len(o1["conflitos_depois"]) == 1,
                f"T45.{fase}.resolvida_volta_a_bloquear", str(o1))
        o2 = _avaliar_alvo(redundante, 41074, ["46A", "46B"], fase)
        r.check(o2["v"] == (True, "", [], []) and o2["conflitos"] == [] and o2["banco_igual"],
                f"T45.{fase}.sem_plano_que_conte_com_a_fusao_dele", str(o2))
        r.check(o2["depois"] == c2["v"] and o2["conflitos_depois"] == [],
                f"T45.{fase}.resolvida_volta_o_plano", str(o2))


# ── T46 ────────────────────────────────────────────────────────────
_ROTULOS = {                       # o que o RÓTULO 41081 exibe → o controle
    "cobre": ["47A", "47B", "47C"],        # prova de cobertura: sem conflito
    "parcial": ["47A", "47C"],             # duplica A, exclusiva C: conflito
    "falta": ["47A"],                      # B sem representação: conflito
}


def _auditar(rotulo_exibe, fase=None):
    out = {}

    async def corpo(c):
        chaves = _produto_no_banco(41081, rotulo_exibe)
        if fase is not None:
            _pendente_no_banco(41081, fase)
        antes = _banco([41081], chaves)
        cand = ["shopee|47A", "shopee|47B"]
        out["v"] = _veredito(CV.auditar_composicao(41081, cand, 5, chat="t", msg_id=1))
        out["conflitos"] = _conflitos(41081)
        out["banco_igual"] = _banco([41081], chaves) == antes
        if fase is not None:
            _resolvida(41081)
            out["depois"] = _veredito(CV.auditar_composicao(41081, cand, 5, chat="t", msg_id=2))
            out["conflitos_depois"] = _conflitos(41081)
    E.cenario(corpo, cli=_cliente())
    return out


def test_T46_auditoria_com_o_rotulo_em_mudanca(r):
    """O rótulo em mudança não volta ao grupo pela porta do `chave !=
    rotulo`: nem como prova de que o candidato está coberto, nem como o
    post com quem ele duplicaria. Prova pelo desfecho: com o rótulo em
    mudança, a auditoria dá o MESMO resultado vazio qualquer que seja o que
    ele exibe — no controle, o desfecho muda com isso."""
    ctl = {k: _auditar(v) for k, v in _ROTULOS.items()}
    r.check(ctl["cobre"]["conflitos"] == []
            and any(f.startswith("(-1, 41081,") for f in ctl["cobre"]["v"][2]),
            "T46.controle_o_rotulo_prova_a_cobertura", str(ctl["cobre"]))
    r.check(len(ctl["parcial"]["conflitos"]) == 1 and len(ctl["falta"]["conflitos"]) == 1,
            "T46.controle_o_rotulo_decide_o_conflito",
            f"{ctl['parcial']['conflitos']} {ctl['falta']['conflitos']}")
    for fase in _FASES_ABERTAS:
        for nome, exibe in _ROTULOS.items():
            o = _auditar(exibe, fase)
            r.check(o["v"] == (True, "", [], []) and o["conflitos"] == [] and o["banco_igual"],
                    f"T46.{fase}.{nome}.nao_volta_ao_grupo_nem_registra", str(o))
            r.check(o["depois"] == ctl[nome]["v"]
                    and len(o["conflitos_depois"]) == len(ctl[nome]["conflitos"]),
                    f"T46.{fase}.{nome}.resolvida_volta_ao_controle", str(o))


# ── T47 ────────────────────────────────────────────────────────────
_SEM_VIDA = {                      # o post deixa de estar VIVO no banco
    "expirado": ("janela_fim", lambda: time.time() - 1),     # o ciclo acabou
    "fundido": ("fused_into", lambda: 99999),
    "remocao_pendente": ("delete_status", lambda: "pendente"),
    "remocao_falhou": ("delete_status", lambda: "falhou"),
}


def _matar(antiga, como):
    coluna, valor = _SEM_VIDA[como]
    with _db() as db:
        db.execute(f"UPDATE post_estado SET {coluna}=? WHERE msg_id_dest=?", (valor(), antiga))


def _vida_sem_banco(antiga):
    """A pergunta da vida com o banco FORA: a função real do banco, com a
    conexão levantando (o ramo de falha dela, não um dublê)."""
    import database_posts as DP
    real = transferencia.db_post_vivo

    def pergunta(chave, agora):
        conexao = DP._db

        def fora():
            raise sqlite3.OperationalError("disk I/O error")
        DP._db = fora
        try:
            return real(chave, agora)
        finally:
            DP._db = conexao
    return pergunta


def _mudanca_de_post(como=None, quando="antes"):
    """A campanha no canal de cupons é pedida no principal: o post `como`
    (None = vivo; "banco_fora" = a pergunta da vida falha) — morto ANTES da
    chamada ou no I/O que precede o diário."""
    out = {}

    async def corpo(c):
        _n1_, _n2, antiga = await _campanha_no_canal_de_cupons(c)
        if como in _SEM_VIDA and quando == "antes":
            _matar(antiga, como)
        recentes, vivo = saida.recentes, transferencia.db_post_vivo

        async def morre_no_meio(canal, limite):
            _matar(antiga, como)
            return await recentes(canal, limite)
        if como in _SEM_VIDA and quando == "no_meio":
            saida.recentes = morre_no_meio
        if como == "banco_fora":
            transferencia.db_post_vivo = _vida_sem_banco(antiga)
        estado = db_get_post(antiga)
        ops = len(c.ops)
        try:
            out["chave"] = await transferencia.no_canal(antiga, canais.PRINCIPAL)
        finally:
            saida.recentes, transferencia.db_post_vivo = recentes, vivo
        out["antiga"] = antiga
        out["ops"] = [(cc, op) for _t, cc, op, _i in c.ops[ops:]]
        out["diario"] = db_transferencias()
        out["memoria"] = (dict(transferencia._EM_CURSO), dict(canais._DESVIO))
        out["principal"], out["cupons"] = len(c.no_canal(PRINCIPAL)), len(c.no_canal(CANAL))
        out["post_antiga"] = db_get_post(antiga)
        out["post_chave"] = db_get_post(out["chave"])
        out["estado_antes"] = estado
        out["sem_orfa"] = _sem_orfa(c, _chaves_vivas() + [antiga])
    E.cenario(corpo, cli=_cliente())
    return out


def test_T47_so_o_post_vivo_muda_de_canal(r):
    vivo = _mudanca_de_post()
    r.check(vivo["chave"] != vivo["antiga"] and vivo["chave"] > 0 and vivo["diario"] == []
            and vivo["memoria"] == ({}, {}) and vivo["principal"] == 1 and vivo["cupons"] == 0
            and vivo["post_antiga"] is None and vivo["post_chave"] is not None
            and vivo["post_chave"]["texto"] == vivo["estado_antes"]["texto"]
            and vivo["sem_orfa"][0], "T47.vivo_muda",
            f"{vivo['chave']} {vivo['diario']} {vivo['principal']} {vivo['cupons']} "
            f"{vivo['sem_orfa']}")
    for como, quando in [(k, q) for k in _SEM_VIDA for q in ("antes", "no_meio")] + [
            ("banco_fora", "antes")]:
        o = _mudanca_de_post(como, quando)
        antes, depois = o["estado_antes"], o["post_antiga"]
        r.check(o["chave"] == o["antiga"] and o["diario"] == [] and o["memoria"] == ({}, {}),
                f"T47.{como}.{quando}.sem_diario_nem_rota",
                f"{o['chave']} {o['diario']} {o['memoria']}")
        r.check(o["ops"] == [] and o["principal"] == 0 and o["cupons"] == 1 and o["sem_orfa"][0],
                f"T47.{como}.{quando}.nada_copiado_nem_apagado_sem_orfa",
                f"{o['ops']} {o['principal']} {o['cupons']} {o['sem_orfa']}")
        r.check(depois is not None and depois["msg_id_dest"] == o["antiga"]
                and depois["texto"] == antes["texto"],
                f"T47.{como}.{quando}.post_fica_na_chave_antiga", str(depois))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "MUDANÇA DE CANAL RECUPERÁVEL · pipeline.transferencia"))
