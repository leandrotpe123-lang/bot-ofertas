"""
CANAIS SEPARADOS — o canal principal só tem produto; a linha da Fada (cupom
com e sem código, campanha, lista, cashback) vive SÓ no canal de cupons.

Decisão do dono (15/12/2026): "No meu canal de promoção, só vai passar
produto … os cupons sem código, com código, as campanhas lá da Amazon … vai
sair tudo no de cupom … e o de cupom não passa produto." Antes, o post da
linha da Fada saía nos DOIS canais (cópia, pipeline.espelho_cupons).

Família, identidade, decisão, score e montagem não mudam (os testes de
família rodam com a regra ligada e contam os posts nos dois canais —
test_espelho_cupons.publicados). Muda ONDE o post vive (pipeline.canais):

  C01  nasce no canal da natureza: produto, produto com cupom e live no
       principal (chave positiva); PSP, cupom e cashback no de cupons
       (chave negativa), sem nada no principal
  C02  a edição do post do canal de cupons sai lá (evolução), nunca no
       principal
  C03  caso real 46738 (12/12/2026): a campanha da Fada dos Cupons vira
       produto pela edição do líder (Fada Promoções) → MUDA para o
       principal (copia, apaga com prova, a chave muda no banco inteiro);
       e volta para o canal de cupons quando volta a ser campanha
  C04  o dono apaga o post no canal de cupons: é a exclusão do post (como
       no principal)
  C05  a conferência pergunta cada chave no canal onde o post vive
  C06  o comentário repassado responde o post no canal dele
  C07  a convergência não cruza canais: o produto com o cupom X não funde o
       post do cupom X (com a regra desligada, funde — o controle)
  C08  db_mover_post: tudo que aponta para o post, numa transação; recusa
       sem origem ou com destino ocupado
  C09  mudar de canal sem prova de que o antigo saiu: a cópia nova é
       retirada e o post fica onde estava
  C10  o post antigo com cópia (nasceu nos dois canais) não muda de canal
  C11  CANAIS_SEPARADOS=0: o modo anterior (principal + cópia)
  C12  a remoção do post do canal de cupons sai lá (anotada como do worker);
       sem o canal de cupons, a edição dele falha sem levantar
  C07b a convergência FUNDE dentro do canal de cupons (a releitura da
       composição descartava toda chave negativa)

    python tests/test_canais_separados.py
"""
import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_espelho_cupons as E                                 # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402

import config                                                   # noqa: E402
from database import (db_espelho_get, db_espelho_set, db_get_post,  # noqa: E402
                      db_mover_post, db_registrar_post)
from database_conexao import _db                                # noqa: E402
from pipeline import (canais, convergencia, espelho_cupons, origem,  # noqa: E402
                      post_apagado, publicacao_aplicadores, saida)

CANAL, PRINCIPAL = E.CANAL, E.GRUPO_DESTINO
FADA_CUPONS = config.GRUPO_ID["fadadoscupons"]
FADA_PROMOS = config.GRUPO_ID["fadapromos"]
PROMOTOM = config.GRUPO_ID["promotom"]

M_1212 = "https://shopee.com.br/m/cupom-de-desconto"
PRODUTO_46738 = "https://shopee.com.br/product/811034337/58204705757"
# A identidade dos dois é a PÁGINA da campanha (shopee|url|…/m/…), como no
# log de produção do 46738 (OVERLAP_MATCH por shopee|url|…/m/cupom-de-desconto).
CAMPANHA_19409 = "🔥 Shopee 12.12\n\nhttps://s.shopee.com.br/1a"
CAMPANHA_15945 = "🔥 Shopee 12.12 — aproveite hoje\n\nhttps://s.shopee.com.br/1b"
PRODUTO_15945 = "🔥 Fone Bluetooth X\n\n💵 R$ 99\n\nhttps://s.shopee.com.br/1c"


def _campanha(chat, texto, msg_id=None):
    return E.msg(chat, texto, urls_longas=[M_1212], msg_id=msg_id)


def _produto(chat, texto, msg_id=None):
    return E.msg(chat, texto, urls_longas=[PRODUTO_46738], msg_id=msg_id)


def _lista_ids(c):
    """get_messages com lista de ids (a conferência pergunta em lote)."""
    um = c.get_messages

    async def get_messages(dest, ids=None):
        if isinstance(ids, (list, tuple)):
            return [await um(dest, ids=i) for i in ids]
        return await um(dest, ids=ids)
    c.get_messages = get_messages


# ── C01 ────────────────────────────────────────────────────────────
def test_C01_nasce_no_canal_da_natureza(r):
    import test_cupons_campanhas as K
    casos = {
        "psp_19170": (K.psp_19170(), CANAL),
        "cashback_19172": (K.cash_19172(), CANAL),
        "cupom_ml_codigos": (E.msg(PROMOTOM, E.ML_110373, cupons=["PROMOAQU", "PROMOML"],
                                   plat="mercadolivre"), CANAL),
        "produto_shopee": (_produto(FADA_PROMOS, PRODUTO_15945), PRINCIPAL),
        "tv_na_live": (E.msg(PROMOTOM, K.TV_115973, urls_longas=[K.LIVE_8388256]), PRINCIPAL),
    }
    for nome, (n, onde) in casos.items():
        out = {}

        async def corpo(c, n=n):
            await E.pub(n, score=6)
            await E.drenar()
            out["chave"] = E.principal_de(c, n)
        c = E.cenario(corpo)
        outro = PRINCIPAL if onde == CANAL else CANAL
        r.check(len(c.no_canal(onde)) == 1 and not c.no_canal(outro),
                f"C01.{nome}.so_no_canal_certo",
                f"{len(c.no_canal(PRINCIPAL))} {len(c.no_canal(CANAL))}")
        r.check((out["chave"] < 0) is (onde == CANAL)
                and canais.real(out["chave"]) in c.no_canal(onde),
                f"C01.{nome}.chave_do_canal", str(out["chave"]))


# ── C02 ────────────────────────────────────────────────────────────
def test_C02_edicao_do_post_de_cupons_sai_la(r):
    out = {}

    async def corpo(c):
        await E.pub(_campanha(FADA_CUPONS, CAMPANHA_19409), score=4)
        await E.pub(_campanha(FADA_PROMOS, CAMPANHA_15945), score=8)   # evolui
        await E.drenar()
        out["chave"] = E.principal_de(c, _campanha(FADA_CUPONS, CAMPANHA_19409))
    c = E.cenario(corpo)
    edits_la = [i for op, i in c.ops_em(CANAL) if op == "edit"]
    r.check(not c.no_canal(PRINCIPAL) and not c.ops_em(PRINCIPAL), "C02.nada_no_principal",
            str(c.ops_em(PRINCIPAL)))
    r.check(len(c.no_canal(CANAL)) == 1 and edits_la, "C02.editou_la", str(c.ops_em(CANAL)))
    texto = list(c.no_canal(CANAL).values())[0].message if c.no_canal(CANAL) else ""
    r.check("aproveite hoje" in texto, "C02.o_texto_novo", repr(texto[:60]))


# ── C03 ────────────────────────────────────────────────────────────
def test_C03_caso_46738_campanha_vira_produto_e_volta(r):
    out = {}
    n1 = _campanha(FADA_CUPONS, CAMPANHA_19409)
    n2 = _campanha(FADA_PROMOS, CAMPANHA_15945)

    async def corpo(c):
        await E.pub(n1, score=4)
        await E.pub(n2, score=8)                                       # o líder: Fada Promoções
        await E.drenar()
        out["antes"] = E.principal_de(c, n1)
        await E.pub(_produto(FADA_PROMOS, PRODUTO_15945, msg_id=n2.msg_id), is_edit=True)
        await E.drenar()
        # os TEXTOS agora (a mensagem do fake é mutada pelas edições seguintes)
        out["virou"] = (E.principal_de(c, n1), E.principal_de(c, n2),
                        {i: m.message for i, m in c.no_canal(PRINCIPAL).items()},
                        {i: m.message for i, m in c.no_canal(CANAL).items()},
                        db_get_post(out["antes"]))
        await E.pub(_campanha(FADA_PROMOS, CAMPANHA_15945, msg_id=n2.msg_id), is_edit=True)
        await E.drenar()
        out["voltou"] = (E.principal_de(c, n1), dict(c.no_canal(PRINCIPAL)), dict(c.no_canal(CANAL)))
    E.cenario(corpo)
    antes = out["antes"]
    p1, p2, principal, cupons, velho = out["virou"]
    r.check(antes is not None and antes < 0, "C03.nasceu_no_canal_de_cupons", str(antes))
    r.check(p1 == p2 and p1 is not None and p1 > 0, "C03.virou_produto_foi_ao_principal",
            f"{antes} → {p1} {p2}")
    r.check(len(principal) == 1 and not cupons and "Fone Bluetooth" in
            list(principal.values())[0], "C03.so_no_principal_com_o_produto",
            f"{list(principal)} {list(cupons)}")
    r.check(velho is None, "C03.chave_antiga_fora_do_banco", str(velho and velho.get("texto")))
    q1, principal2, cupons2 = out["voltou"]
    r.check(q1 is not None and q1 < 0 and not principal2 and len(cupons2) == 1,
            "C03.voltou_a_ser_campanha_voltou_ao_canal_de_cupons",
            f"{q1} {list(principal2)} {list(cupons2)}")


# ── C04 ────────────────────────────────────────────────────────────
def test_C04_dono_apaga_no_canal_de_cupons(r):
    import test_cupons_campanhas as K
    out = {}

    async def corpo(c):
        n = K.psp_19170()
        await E.pub(n, score=8)
        await E.drenar()
        chave = E.principal_de(c, n)
        out["chave"] = chave
        c.msgs.pop((CANAL, canais.real(chave)), None)                  # o dono apagou lá
        out["feitos"] = await post_apagado.copias_apagadas([canais.real(chave)])
        out["estado"] = db_get_post(chave)
        out["ops_principal"] = list(c.ops_em(PRINCIPAL))
    E.cenario(corpo)
    feitos, estado = out["feitos"], out["estado"] or {}
    r.check([f[0] for f in feitos] == [out["chave"]], "C04.tratado_como_exclusao_do_post",
            str(feitos))
    r.check(estado.get("delete_status") == "ok", "C04.post_fechado", str(estado))
    r.check(out["ops_principal"] == [], "C04.principal_intocado", str(out["ops_principal"]))


# ── C05 ────────────────────────────────────────────────────────────
def test_C05_conferencia_pergunta_no_canal_de_cada_post(r):
    import test_cupons_campanhas as K
    out = {}

    async def corpo(c):
        _lista_ids(c)
        a, b = _produto(FADA_PROMOS, PRODUTO_15945), K.psp_19170()
        await E.pub(a, score=6)
        await E.pub(b, score=8)
        await E.drenar()
        pa, pb = E.principal_de(c, a), E.principal_de(c, b)
        perguntas = []
        um = c.get_messages

        async def espia(dest, ids=None):
            perguntas.append((dest, tuple(ids) if isinstance(ids, (list, tuple)) else ids))
            return await um(dest, ids=ids)
        c.get_messages = espia
        antes, post_apagado._CONFIRMAR_S = post_apagado._CONFIRMAR_S, 0
        try:
            out["no_ar"] = await post_apagado._perguntar([pa, pb], "TESTE")
            c.msgs.pop((CANAL, canais.real(pb)), None)                 # some o do canal de cupons
            out["sumiu"] = await post_apagado._perguntar([pa, pb], "TESTE")
        finally:
            post_apagado._CONFIRMAR_S = antes
        out.update(pa=pa, pb=pb, perguntas=perguntas)
    E.cenario(corpo)
    pa, pb = out["pa"], out["pb"]
    r.check(out["no_ar"] == ([], {pa, pb}), "C05.os_dois_no_ar", str(out["no_ar"]))
    r.check(out["sumiu"][0] == [pb], "C05.sumiu_o_do_canal_de_cupons", str(out["sumiu"]))
    r.check((PRINCIPAL, (pa,)) in out["perguntas"]
            and (CANAL, (canais.real(pb),)) in out["perguntas"],
            "C05.cada_um_no_seu_canal", str(out["perguntas"][:3]))


# ── C06 ────────────────────────────────────────────────────────────
def test_C06_comentario_responde_no_canal_do_post(r):
    import test_cupons_campanhas as K
    out = {}

    async def corpo(c):
        n = K.psp_19170()
        await E.pub(n, score=8)
        await E.drenar()
        chave = E.principal_de(c, n)
        enviar, respostas = c.send_message, []

        async def com_resposta(dest, texto, reply_to=None, silent=None, **kw):
            respostas.append((dest, reply_to))
            return await enviar(dest, texto, **kw)
        c.send_message = com_resposta
        out["resp"] = await saida.responder(chave, "Ainda tem!")
        out["respostas"] = respostas
        out["chave"] = chave
    c = E.cenario(corpo)
    textos = [m.message for m in c.no_canal(CANAL).values()]
    r.check("Ainda tem!" in textos and not c.no_canal(PRINCIPAL), "C06.respondeu_la",
            f"{textos} {list(c.no_canal(PRINCIPAL))}")
    r.check(out["respostas"] == [(CANAL, canais.real(out["chave"]))], "C06.marcando_o_post",
            str(out["respostas"]))


# ── C07 ────────────────────────────────────────────────────────────
def _convergir(separados):
    """Dois posts vivos: o do cupom X e o do produto com o cupom X."""
    out = {}

    async def corpo(c):
        agora = time.time()
        cupom = -11 if separados else 11
        db_registrar_post(cupom, ["mercadolivre|cup|PROMOML"], 4, "cupom", "mercadolivre",
                          "x", agora + 3600, 0, exibidas=["mercadolivre|cup|PROMOML"])
        db_registrar_post(70, ["mercadolivre|MLB1", "mercadolivre|cup|PROMOML"], 9, "produto",
                          "mercadolivre", "y", agora + 3600, 0,
                          exibidas=["mercadolivre|MLB1", "mercadolivre|cup|PROMOML"])
        antes = convergencia.agendar_remocao
        convergencia.agendar_remocao = lambda *a, **k: None
        try:
            out["fundidos"] = await convergencia.consolidar(70)
        finally:
            convergencia.agendar_remocao = antes
        out["cupom"] = db_get_post(cupom)
    sep = E.SEPARADOS
    E.SEPARADOS = separados
    try:
        E.cenario(corpo)
    finally:
        E.SEPARADOS = sep
    return out


def test_C07b_convergencia_funde_dentro_do_canal_de_cupons(r):
    """A duplicata DENTRO do canal de cupons funde, como no principal: o
    post do cupom X+Y cobre o do cupom X. (Antes da correção, a releitura da
    composição descartava toda chave negativa — a convergência não via o
    canal de cupons.)"""
    out = {}

    async def corpo(c):
        agora = time.time()
        db_registrar_post(-21, ["mercadolivre|cup|PROMOML"], 4, "x", "mercadolivre", "a",
                          agora + 3600, 0, exibidas=["mercadolivre|cup|PROMOML"])
        db_registrar_post(-22, ["mercadolivre|cup|PROMOML", "mercadolivre|cup|PROMOAQU"], 9,
                          "x+y", "mercadolivre", "b", agora + 3600, 0,
                          exibidas=["mercadolivre|cup|PROMOML", "mercadolivre|cup|PROMOAQU"])
        antes = convergencia.agendar_remocao
        convergencia.agendar_remocao = lambda *a, **k: None
        try:
            out["fundidos"] = await convergencia.consolidar(-22)
        finally:
            convergencia.agendar_remocao = antes
        out["coberto"] = db_get_post(-21)
    E.cenario(corpo)
    r.check(out["fundidos"] == [-21] and (out["coberto"] or {}).get("fused_into") == -22,
            "C07b.funde_no_canal_de_cupons", str(out))


def test_C07_convergencia_nao_cruza_canais(r):
    sep, junto = _convergir(True), _convergir(False)
    r.check(sep["fundidos"] == [] and not (sep["cupom"] or {}).get("fused_into"),
            "C07.separados_o_cupom_fica", str(sep))
    r.check(junto["fundidos"] == [11], "C07.controle_sem_a_regra_funde", str(junto))


# ── C08 ────────────────────────────────────────────────────────────
def test_C08_db_mover_post(r):
    async def corpo(c):
        agora = time.time()
        db_registrar_post(500, ["shopee|url|" + M_1212], 4, "t", "shopee", "x", agora + 3600, 0,
                          chat_origem="-100", msg_id_origem=7,
                          exibidas=["shopee|url|" + M_1212])
        db_registrar_post(501, ["shopee|cupb|geral"], 4, "u", "shopee", "x", agora + 3600, 0)
        with _db() as db:
            db.execute("UPDATE post_estado SET fused_into=500 WHERE msg_id_dest=501")
            db.execute("INSERT INTO comentario_dono(dest,chat,msg_id,ts) VALUES(500,'-100',9,?)",
                       (agora,))
            db.execute("INSERT INTO comentario_lote(chat,msg_id,dest) VALUES('-100',9,500)")
        r.check(db_mover_post(500, -500) is True, "C08.moveu")
        with _db() as db:
            r.check(db.execute("SELECT COUNT(*) FROM post_estado WHERE msg_id_dest=500")
                    .fetchone()[0] == 0
                    and db.execute("SELECT texto FROM post_estado WHERE msg_id_dest=-500")
                    .fetchone()[0] == "t", "C08.estado")
            r.check(db.execute("SELECT dest FROM origem_post WHERE chat='-100' AND msg_id=7")
                    .fetchone()[0] == -500, "C08.origem")
            r.check({x for (x,) in db.execute("SELECT msg_id_dest FROM oferta_index")} >= {-500}
                    and db.execute("SELECT COUNT(*) FROM oferta_index WHERE msg_id_dest=500")
                    .fetchone()[0] == 0, "C08.indice")
            r.check(db.execute("SELECT COUNT(*) FROM post_exibida WHERE msg_id_dest=-500")
                    .fetchone()[0] == 1, "C08.exibida")
            r.check(db.execute("SELECT fused_into FROM post_estado WHERE msg_id_dest=501")
                    .fetchone()[0] == -500, "C08.fundido_aponta_para_a_chave_nova")
            r.check(db.execute("SELECT dest FROM comentario_dono").fetchone()[0] == -500
                    and db.execute("SELECT dest FROM comentario_lote").fetchone()[0] == -500,
                    "C08.comentarios")
        r.check(db_mover_post(500, -501) is False, "C08.sem_origem_recusa")
        r.check(db_mover_post(-500, 501) is False and db_get_post(-500) is not None,
                "C08.destino_ocupado_recusa_e_nada_muda")
    E.cenario(corpo)


# ── C09 ────────────────────────────────────────────────────────────
def test_C09_mudar_sem_prova_fica_onde_estava(r):
    import test_cupons_campanhas as K
    out = {}

    async def corpo(c):
        n = K.psp_19170()
        await E.pub(n, score=8)
        await E.drenar()
        chave = E.principal_de(c, n)
        apagar = c.delete_messages

        async def sem_prova(dest, ids):
            if dest == CANAL:
                return E.afetadas(list(ids) if isinstance(ids, (list, tuple)) else [ids], 0)
            return await apagar(dest, ids)
        c.delete_messages = sem_prova
        out["nova"] = await saida.mover(chave, canais.PRINCIPAL)
        out["chave"] = chave
    c = E.cenario(corpo)
    r.check(out["nova"] is None, "C09.nao_mudou", str(out["nova"]))
    r.check(not c.no_canal(PRINCIPAL) and len(c.no_canal(CANAL)) == 1,
            "C09.a_copia_nova_foi_retirada", f"{list(c.no_canal(PRINCIPAL))}")


# ── C10 ────────────────────────────────────────────────────────────
def test_C10_post_antigo_com_copia_nao_muda_de_canal(r):
    async def corpo(c):
        db_espelho_set(321, 9)
        r.check(publicacao_aplicadores._canal_alvo(321, ["shopee|url|" + M_1212])
                == canais.PRINCIPAL, "C10.com_copia_fica_no_principal")
        r.check(publicacao_aplicadores._canal_alvo(322, ["shopee|url|" + M_1212])
                == canais.CUPONS, "C10.sem_copia_iria_para_o_de_cupons")
        r.check(espelho_cupons.tem_copia(321) and not espelho_cupons.tem_copia(-321)
                and db_espelho_get(321) == 9, "C10.tem_copia")
        # o post do canal de cupons (com âncora da linha da Fada) nunca ganha
        # cópia: nem a reconciliação começa
        db_registrar_post(-321, ["mercadolivre|cup|PROMOML"], 4, "x", "mercadolivre", "a",
                          time.time() + 3600, 0, exibidas=["mercadolivre|cup|PROMOML"])
        espelho_cupons.conteudo(-321)
        r.check(-321 not in espelho_cupons._pedidos and -321 not in espelho_cupons._cadeia,
                "C10.conteudo_nao_agenda_para_o_post_de_la")
    E.cenario(corpo)


# ── C12 ────────────────────────────────────────────────────────────
def test_C12_remocao_do_post_de_cupons_sai_la(r):
    import test_cupons_campanhas as K
    from pipeline import apagados_pelo_worker
    out = {}

    async def corpo(c):
        n = K.psp_19170()
        await E.pub(n, score=8)
        await E.drenar()
        chave = E.principal_de(c, n)
        out["ok"] = await saida.apagar_post(chave)
        out["chave"] = chave
        out["do_worker"] = apagados_pelo_worker.foi_o_worker(chave)
        out["edicao_sem_canal"] = None
        canais.ligar(None)                                 # canal de cupons desligado
        try:
            out["edicao_sem_canal"] = await saida.editar_msg(chave, "x")
        finally:
            espelho_cupons.iniciar()
    c = E.cenario(corpo)
    r.check(out["ok"] and not c.no_canal(CANAL) and not c.ops_em(PRINCIPAL),
            "C12.apagou_no_canal_de_cupons", f"{c.ops_em(CANAL)} {c.ops_em(PRINCIPAL)}")
    r.check(out["do_worker"], "C12.anotado_como_do_worker")
    r.check(out["edicao_sem_canal"] is not None and out["edicao_sem_canal"].ok is False,
            "C12.sem_o_canal_a_edicao_falha_sem_levantar", str(out["edicao_sem_canal"]))


# ── C11 ────────────────────────────────────────────────────────────
def test_C11_regra_desligada_volta_o_modo_anterior(r):
    import test_cupons_campanhas as K

    async def corpo(c):
        await E.pub(K.psp_19170(), score=8)
        await E.drenar()
    sep = E.SEPARADOS
    E.SEPARADOS = False
    try:
        c = E.cenario(corpo)
    finally:
        E.SEPARADOS = sep
    principal, cupons = list(c.no_canal(PRINCIPAL).values()), list(c.no_canal(CANAL).values())
    r.check(len(principal) == 1 and len(cupons) == 1
            and principal[0].message == cupons[0].message, "C11.principal_e_copia",
            f"{len(principal)} {len(cupons)}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CANAIS SEPARADOS — principal só produto (15/12/2026)"))
