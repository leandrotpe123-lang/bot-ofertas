"""
CANAL DE CUPONS — o PRIMEIRO vencedor, independente da FONTE.

Regra do dono (30/11/2026): a Fada dos Cupons é só REFERÊNCIA DE CONTEÚDO
(que tipo de post vai ao canal de cupons) — nunca fonte prioritária nem
exclusiva:
  1. qualquer fonte monitorada pode trazer o cupom/cashback/campanha da linha;
  2. a PRIMEIRA publicação válida de uma identidade canônica prevalece,
     qualquer que seja a fonte;
  3. a posterior com a mesma identidade respeita a deduplicação de sempre —
     não substitui a primeira só por vir de outra fonte;
  4. mudança real (conteúdo mais rico: preço, cupom, mecânica) segue as
     regras de atualização de sempre — no MESMO post, nos dois canais;
  5. produto não entra no canal de cupons (nem com cupom, campanha ou live);
  6. live sozinha não entra; live como meio de resgate não impede.

Nenhuma regra nova: é o caminho REAL de publicação (familia →
decisao → aplicadores → espelho_cupons), com a identidade canônica, o score
de conteúdo (pipeline.score: "NÃO participam do score: origem/grupo") e a
deduplicação de sempre. Tudo é medido nas DUAS ordens: invertida a ordem
das fontes, o vencedor tem de se inverter.

CASOS REAIS (t.me/s e logs da Railway):
  · BFMP100, 28/11 (UTC): fadadoscupons/19136 02:08:12 → post 43474;
    promotom/116447 02:08:19 (EVOLUI 9→10); samuelf3lipepromo/131020 02:08:26
    (SCORE_NAO_EVOLUI). Textos fiéis.
  · PSP A3FYKSNZYLX09K (Nivea): promotom/116526 (28/11 12:16:51) e
    fadadoscupons/19170 (29/11 14:23:38) — mesma identidade, mesmo score.
  · Cashback 50%: fadadoscupons/19172 (29/11 16:10:49).
  · Live: promotom/115427 "Live de Ofertas Shopee"; o 19000 (cashback
    resgatado NA live).

  01  conteúdo de mesmo score (Fada 19136 × Samuel 131020): o primeiro
      vence — nas duas ordens; a cópia no canal de cupons é a do vencedor
  02  PSP real (Fada 19170 × Promotom 116526): o primeiro vence, nas duas
      ordens; um post em cada canal
  03  cashback 19172 de duas fontes, texto igual: o primeiro vence; a
      segunda não edita nada em canal nenhum (sem mudança real)
  04  a sequência REAL do BFMP100 nas três ordens: um post por canal; o
      score menor nunca substitui; o maior atualiza o MESMO post (regra de
      sempre) e a cópia acompanha
  05  a atualização é por CONTEÚDO: trocados os textos entre as fontes, na
      MESMA ordem, o resultado acompanha o texto — nunca a fonte
  06  nenhuma fonte é bloqueada: cupom de cada uma das seis fontes, sozinho,
      sai nos dois canais
  07  produto (e produto com cupom) de cada fonte — a Fada incluída —
      nunca vai ao canal de cupons
  08  live sozinha não entra, nem da Fada; cashback resgatado na live entra,
      de qualquer fonte
  09  pela ENTRADA real da pipeline (orchestrator_pipeline._pipeline — só a
      ingestão e a normalização entregam a mensagem pronta; idempotência,
      curadoria, deduplicação, montagem e publicação são as de sempre): o
      cupom de cada fonte sai nos dois canais; Fada × Samuel nas duas
      ordens → o primeiro vence

    python tests/test_cupons_primeiro_vencedor.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_espelho_cupons import (CANAL, PRODUTO_COM_CUPOM, PRODUTO_URL,  # noqa: E402
                                 cenario, drenar, msg, principal_de, pub,
                                 publicados)
from _harness_e5 import rodar                                   # noqa: E402
import config                                                   # noqa: E402
from config import GRUPO_DESTINO                                # noqa: E402
from database import db_get_post                                # noqa: E402
from pipeline.score import calcular_score                       # noqa: E402

G = config.GRUPO_ID
FADA_CUPONS, PROMOTOM, SAMUEL = G["fadadoscupons"], G["promotom"], G["SamuelF3lipePromo"]
FONTES = ("promotom", "fumotom", "SamuelF3lipePromo", "fadapromos", "fadadoscupons",
          "ofertasconvertidas")

F19136 = ("🔥 Cupom Mercado Livre\n\n🎟 R$100 OFF acima de R$500: BFMP100 (Use o cartão "
          "Mercado Pago)\n\n✅ Resgate aqui: https://meli.la/2XoB7wc")
P116447 = ("Cupom Mercado Livre\n\nR$ 200 OFF em R$ 500: BFMP100\n\n-Resgate o cupom aqui: "
           "https://mercadolivre.com/sec/2U6U32Q")
S131020 = ("🔥 Cupom Mercado Livre\n\n🎟 R$ 200 OFF acima de R$ 500: BFMP100\n(Use o cartão "
           "Mercado Pago)\n\n⭐️ Ative por aqui para ajudar o grupo:\n"
           "https://mercadolivre.com/sec/2QHVXjk\n\nanúncio")
PSP = "https://www.amazon.com.br/promotion/psp/A3FYKSNZYLX09K?tag=fullpromotion02-20"
F19170 = "🔥 Compre R$99 em ganhe 25% OFF em Nivea\n\nhttps://link.amazon/B0aPJcrlR"
P116526 = "25% off a cada R$ 99 em Nivea\nhttps://link.amazon/B068rXkjD"
F19172 = "🔥 Cupom Shopee 50% Cashback\n\n✅ Resgate aqui:\nhttps://s.shopee.com.br/9KjyXQRaU5"
CASH_NA_LIVE = ("🚨 CUPOM 100% DE CASHBACK \n\n👉 Resgate na live: \n"
                "https://s.shopee.com.br/7KyrlehbTy\n\nVálido para todo APP!")
LIVE_115427 = "Live de Ofertas Shopee\n\n-Link Live: https://s.shopee.com.br/4B1nwyyqw3"
LIVE_8388256 = "https://live.shopee.com.br/live/8388256"
LIVE_8357939 = "https://live.shopee.com.br/live/8357939"


def bfmp(chat, texto):
    return msg(chat, texto, cupons=["BFMP100"], plat="mercadolivre")


def psp(chat, texto):
    return msg(chat, texto, urls_longas=[PSP], plat="amazon")


def cash(chat, texto=F19172):
    return msg(chat, texto, urls_longas=["https://shopee.com.br/m/cashback"])


def disputa(mensagens):
    """Publica as mensagens NESSA ordem pelo caminho real e devolve o que
    ficou: posts e cópias, o post, o vencedor (líder e mensagem do texto no
    ar), o texto, as edições e as operações de cada canal."""
    out = {}

    async def corpo(c):
        for n in mensagens:
            await pub(n)
            await drenar()
        destino = principal_de(c, mensagens[0])
        p = db_get_post(destino) or {}
        out.update(dests=[principal_de(c, n) for n in mensagens], lider=p.get("lider"),
                   lider_msg=p.get("lider_msg"), texto=p.get("texto", ""),
                   edicoes=p.get("edit_count"))
    c = cenario(corpo)
    principal = list(c.no_canal(GRUPO_DESTINO).values())
    cupons = list(c.no_canal(CANAL).values())
    # [Canais] o texto no ar é o da mensagem do POST, no canal onde ele vive
    no_ar = publicados(c).get(out.get("dests", [None])[0])
    out.update(n_principal=len(principal), n_cupons=len(cupons),
               ops_principal=c.ops_em(GRUPO_DESTINO), ops_cupons=c.ops_em(CANAL),
               no_ar=no_ar.message if no_ar is not None else None)
    return out


def _um_post_so_no_canal_de_cupons(r, rot, d):
    """[Canais, decisão do dono 15/12/2026] O post da linha da Fada vive SÓ no
    canal de cupons: nada no principal, nenhuma cópia."""
    r.check(d["n_principal"] == 0 and d["n_cupons"] == 1, f"{rot}.so_no_canal_de_cupons",
            f"{d['n_principal']} {d['n_cupons']}")
    r.check(len(set(d["dests"])) == 1, f"{rot}.todas_as_origens_no_mesmo_post", str(d["dests"]))
    r.check(d["no_ar"] is not None and d["dests"][0] < 0, f"{rot}.o_post_e_a_mensagem_de_la",
            str(d["dests"]))


def _venceu(r, rot, d, n):
    r.check(d["lider"] == str(n.chat) and d["lider_msg"] == n.msg_id,
            f"{rot}.vencedor_e_a_primeira", f"lider={d['lider']} msg={d['lider_msg']} "
            f"esperado={n.chat}/{n.msg_id}")
    r.check(d["edicoes"] == 0 and all(op != "edit" for op, _ in d["ops_principal"])
            and all(op != "edit" for op, _ in d["ops_cupons"]),
            f"{rot}.nenhuma_edicao", f"{d['edicoes']} {d['ops_principal']} {d['ops_cupons']}")


# ══════════════════════════════════════════════════════════════════
def test_01_mesmo_score_o_primeiro_vence_nas_duas_ordens(r):
    a, b = bfmp(FADA_CUPONS, F19136), bfmp(SAMUEL, S131020)
    r.check(calcular_score(a) == calcular_score(b), "01.mesmo_score",
            f"{calcular_score(a)} {calcular_score(b)}")
    for rot, ordem in (("fada_antes", (a, b)), ("samuel_antes", (b, a))):
        ordem = tuple(bfmp(n.chat, n.texto_limpo) for n in ordem)   # ids novos a cada cenário
        d = disputa(ordem)
        _um_post_so_no_canal_de_cupons(r, f"01.{rot}", d)
        _venceu(r, f"01.{rot}", d, ordem[0])
        r.check(("R$100 OFF" in d["no_ar"]) is (ordem[0].chat == str(FADA_CUPONS))
                and ("R$ 200 OFF" in d["no_ar"]) is (ordem[0].chat == str(SAMUEL)),
                f"01.{rot}.texto_no_ar_e_o_do_primeiro", repr(d["no_ar"][:70]))


def test_02_psp_real_o_primeiro_vence_nas_duas_ordens(r):
    a, b = psp(PROMOTOM, P116526), psp(FADA_CUPONS, F19170)
    r.check(calcular_score(a) == calcular_score(b), "02.mesmo_score",
            f"{calcular_score(a)} {calcular_score(b)}")
    for rot, (x, y) in (("promotom_antes", (a, b)), ("fada_antes", (b, a))):
        x, y = psp(x.chat, x.texto_limpo), psp(y.chat, y.texto_limpo)
        d = disputa((x, y))
        _um_post_so_no_canal_de_cupons(r, f"02.{rot}", d)
        _venceu(r, f"02.{rot}", d, x)


def test_03_mesmo_texto_sem_mudanca_real(r):
    for rot, (cx, cy) in (("samuel_antes", (SAMUEL, FADA_CUPONS)),
                          ("fada_antes", (FADA_CUPONS, SAMUEL))):
        x, y = cash(cx), cash(cy)
        d = disputa((x, y))
        _um_post_so_no_canal_de_cupons(r, f"03.{rot}", d)
        _venceu(r, f"03.{rot}", d, x)


def test_04_sequencia_real_bfmp100_nas_tres_ordens(r):
    f, p, s = (lambda: bfmp(FADA_CUPONS, F19136), lambda: bfmp(PROMOTOM, P116447),
               lambda: bfmp(SAMUEL, S131020))
    r.check(calcular_score(p()) < calcular_score(f()) == calcular_score(s()),
            "04.promotom_tem_menos_conteudo",
            f"F={calcular_score(f())} P={calcular_score(p())} S={calcular_score(s())}")
    # ordem real (28/11): Fada, Promotom, Samuel → a Fada fica
    ordem = (f(), p(), s())
    d = disputa(ordem)
    _um_post_so_no_canal_de_cupons(r, "04.real", d)
    _venceu(r, "04.real", d, ordem[0])
    # Samuel, Promotom, Fada → o Samuel fica (a Fada, igual, não o tira)
    ordem = (s(), p(), f())
    d = disputa(ordem)
    _um_post_so_no_canal_de_cupons(r, "04.samuel_primeiro", d)
    _venceu(r, "04.samuel_primeiro", d, ordem[0])
    # Promotom primeiro: o post é DELE; o conteúdo mais rico que chega depois
    # (a Fada) atualiza o MESMO post — uma edição, nos dois canais; o Samuel,
    # igual à Fada, não muda nada
    ordem = (p(), f(), s())
    d = disputa(ordem)
    _um_post_so_no_canal_de_cupons(r, "04.promotom_primeiro", d)
    r.check(d["dests"][0] == d["dests"][1] == d["dests"][2] and d["edicoes"] == 1
            and d["lider"] == str(FADA_CUPONS) and d["lider_msg"] == ordem[1].msg_id,
            "04.promotom_primeiro.mais_rico_atualiza_o_mesmo_post",
            f"{d['dests']} edicoes={d['edicoes']} lider={d['lider']}/{d['lider_msg']}")
    r.check([op for op, _ in d["ops_principal"]].count("novo") == 0
            and [op for op, _ in d["ops_cupons"]].count("novo") == 1,
            "04.promotom_primeiro.nenhuma_segunda_publicacao",
            f"{d['ops_principal']} {d['ops_cupons']}")


def test_05_atualizacao_segue_o_conteudo_nunca_a_fonte(r):
    # MESMA ordem (Fada → Promotom), textos trocados entre as fontes:
    # a) Fada com o texto rico, Promotom com o pobre → nada muda
    d = disputa((bfmp(FADA_CUPONS, F19136), bfmp(PROMOTOM, P116447)))
    r.check(d["edicoes"] == 0 and d["lider"] == str(FADA_CUPONS), "05.rico_primeiro_fica",
            f"{d['edicoes']} {d['lider']}")
    # b) Fada com o texto pobre, Promotom com o rico → o Promotom atualiza
    ordem = (bfmp(FADA_CUPONS, P116447), bfmp(PROMOTOM, F19136))
    d = disputa(ordem)
    r.check(d["edicoes"] == 1 and d["lider"] == str(PROMOTOM)
            and d["lider_msg"] == ordem[1].msg_id and d["n_principal"] == 0
            and d["n_cupons"] == 1 and d["no_ar"] is not None,
            "05.rico_depois_atualiza_qualquer_fonte",
            f"{d['edicoes']} {d['lider']} {d['n_principal']} {d['n_cupons']}")


def test_06_nenhuma_fonte_bloqueada(r):
    for nome in FONTES:
        d = disputa((bfmp(G[nome], F19136),))
        r.check(d["n_principal"] == 0 and d["n_cupons"] == 1 and d["no_ar"] is not None,
                f"06.{nome}.so_no_canal_de_cupons", f"{d['n_principal']} {d['n_cupons']}")


def test_07_produto_nunca_vai_ao_canal_de_cupons(r):
    for nome in FONTES:
        d = disputa((msg(G[nome], PRODUTO_COM_CUPOM, urls_longas=[PRODUTO_URL],
                         cupons=["FONE10"]),))
        r.check(d["n_principal"] == 1 and d["ops_cupons"] == [],
                f"07.{nome}.produto_com_cupom_so_no_principal", str(d["ops_cupons"]))
    d = disputa((msg(FADA_CUPONS, PRODUTO_COM_CUPOM, urls_longas=[PRODUTO_URL, LIVE_8388256],
                     cupons=["FONE10"]),))
    r.check(d["n_principal"] == 1 and d["ops_cupons"] == [],
            "07.produto_na_live_da_fada_so_no_principal", str(d["ops_cupons"]))


def test_08_live_sozinha_fora_resgate_na_live_dentro(r):
    for nome in ("fadadoscupons", "promotom"):
        d = disputa((msg(G[nome], LIVE_115427, urls_longas=[LIVE_8357939]),))
        r.check(d["n_principal"] == 1 and d["ops_cupons"] == [],
                f"08.{nome}.live_sozinha_so_no_principal", str(d["ops_cupons"]))
        d = disputa((msg(G[nome], CASH_NA_LIVE, urls_longas=[LIVE_8388256]),))
        r.check(d["n_principal"] == 0 and d["n_cupons"] == 1 and d["no_ar"] is not None,
                f"08.{nome}.cashback_resgatado_na_live_so_no_canal_de_cupons",
                str(d["ops_cupons"]))


def _evento(n):
    import datetime as dt
    agora = dt.datetime.now(dt.timezone.utc)
    m = type("M", (), {"id": n.msg_id, "date": agora, "edit_date": None})()
    return type("E", (), {"chat_id": int(n.chat), "message": m})()


async def _pela_entrada(n):
    """`n` entra pela ENTRADA real (orchestrator_pipeline._pipeline). Só a
    ingestão e a normalização (rede) são trocadas: entregam esta mensagem."""
    from pipeline import orchestrator_pipeline as op
    bruta = type("B", (), {"chat": str(n.chat), "msg_id": n.msg_id, "links": ["x"],
                           "texto": n.texto_limpo})()

    async def ingerir(_ev):
        return bruta

    async def normalizar(_b):
        return n
    antes = (op.ingerir, op.normalizar)
    op.ingerir, op.normalizar = ingerir, normalizar
    try:
        await op._pipeline(_evento(n), is_edit=False)
    finally:
        op.ingerir, op.normalizar = antes
    await drenar()


def disputa_pela_entrada(mensagens):
    out = {}

    async def corpo(c):
        for n in mensagens:
            await _pela_entrada(n)
        destino = principal_de(c, mensagens[0])
        p = db_get_post(destino) or {} if destino else {}
        out.update(dests=[principal_de(c, n) for n in mensagens], lider=p.get("lider"),
                   lider_msg=p.get("lider_msg"), edicoes=p.get("edit_count"))
    c = cenario(corpo)
    out.update(n_principal=len(c.no_canal(GRUPO_DESTINO)), n_cupons=len(c.no_canal(CANAL)))
    return out


def test_09_pela_entrada_real(r):
    for nome in FONTES:
        d = disputa_pela_entrada((bfmp(G[nome], F19136),))
        r.check(d["n_principal"] == 0 and d["n_cupons"] == 1,
                f"09.{nome}.entrada_ate_o_canal_de_cupons", f"{d['n_principal']} {d['n_cupons']}")
    for rot, (cx, tx, cy, ty) in (("fada_antes", (FADA_CUPONS, F19136, SAMUEL, S131020)),
                                  ("samuel_antes", (SAMUEL, S131020, FADA_CUPONS, F19136))):
        x, y = bfmp(cx, tx), bfmp(cy, ty)
        d = disputa_pela_entrada((x, y))
        r.check(d["n_principal"] == 0 and d["n_cupons"] == 1 and d["dests"][0] == d["dests"][1]
                and d["lider"] == str(x.chat) and d["lider_msg"] == x.msg_id
                and d["edicoes"] == 0, f"09.{rot}.primeiro_vence",
                f"{d['n_principal']} {d['n_cupons']} {d['dests']} {d['lider']}/{d['lider_msg']} "
                f"edicoes={d['edicoes']}")


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "CANAL DE CUPONS · primeiro vencedor, independente da fonte"))
