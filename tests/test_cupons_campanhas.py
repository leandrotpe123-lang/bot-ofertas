"""
CANAL DE CUPONS — leva tudo o que NÃO é produto (a linha da Fada dos Cupons).

Pedido do dono (29/11/2026): o @FullPromotionCupons segue a linha dos posts
da Fada dos Cupons — cupom E campanha (a da Amazon, principalmente o PSP)
passam; PRODUTO não passa (nem produto com cupom: o cupom é atributo dele).
Regra geral, de qualquer fonte — a Fada dos Cupons é o exemplo, não o filtro.

CASO REAL (produção): a regra era "composição de CUPOM"
(resolucao_identidade.eh_identidade_cupom) e campanha ficava só no principal.
  · Fada dos Cupons 19170 (29/11 14:23:38 UTC → post 43917), texto fiel
    (t.me/s/fadadoscupons/19170): "🔥 Compre R$99 em ganhe 25% OFF em Nivea"
    + link.amazon/B0aPJcrlR → identity=amazon|url|…/promotion/psp/
    A3FYKSNZYLX09K — só no principal. O mesmo PSP saiu do Promotom 116526
    (28/11 12:16:51).
  · Fada dos Cupons 19172 (29/11 16:10:49 → 43921): "🔥 Cupom Shopee 50%
    Cashback" → identity=shopee|cash|50 — só no principal.
  · 22–29/11, campanhas só no principal: PSP Amazon 14 (Promotom 9, Fumotom
    2, Fada dos Cupons 2, Fada Promoções 1); amazon.com.br/blackfriday,
    páginas /b e /s da Amazon; shopee.com.br/m/…; listas do Mercado Livre;
    lives da Shopee; cashback; texto sem link.

A classificação é pelo que o post EXIBE (post_exibida), como sempre: o post
que passa a exibir produto sai do canal de cupons; o que deixa de exibir,
entra. LISTA FECHADA das espécies que vão ao canal — chave de espécie nova
no núcleo não entra calada (teste 01).

  01  classificação: cupom, campanha (PSP, /blackfriday, /m/, lista ML,
      live), cashback e texto → canal; produto e produto com cupom → não;
      vazio e espécie desconhecida → não; fato exibido (página, código
      escrito) não decide; a composição de cupom de sempre não regride; as
      listas fechadas são as do núcleo
  02  PSP real 19170, sem mídia → principal e canal de cupons, mesmo texto
  03  cashback real 19172 COM foto → principal sozinho, cópia depois
  04  produto (e produto com cupom) → zero operação no canal de cupons
  05  campanha que passa a exibir produto → sai do canal; volta → entra
  06  reconciliação de campanha sem cópia → cria (não é "não cupom")
  07  A LINHA DA FADA (dono, 30/11/2026: "se a Fada não solta, não é legal pra
      grupo de cupom"). Fada dos Cupons, 500 posts de 16 a 30/11 (t.me/s) e as
      266 mensagens processadas de 23 a 30/11: cupom 243, Shopee /m/ 6, PSP 5,
      Amazon /blackfriday 2, cashback 2, lista ML 1, texto 1, produto 6 —
      LIVE ZERO (a única menção é o 19000, cupom de cashback resgatado NA
      live → shopee|cash|100). Com as chaves REAIS da produção (22–30/11):
        vai   — o que a Fada solta (e página de evento da Amazon futura,
                /primeday: um nome só no caminho, sem filtro); cashback sem
                percentual (`<plat>|cash`, chave de duas partes do núcleo);
                cupom, cashback (19000) ou campanha resgatados NA live (a
                live é só o container: junto de outra âncora, não decide)
        não   — live SOZINHA (Fumotom 52622 e Promotom 115973 são PRODUTO na
                live: "R$ 298", "R$ 1407", só o link da live; Promotom 115427,
                "Live de Ofertas Shopee"), vitrine/busca da Amazon (/b?node=,
                /s?i=), site fora de loja (Epic Games, Promotom 115660), /sec/
                do ML (Samuel 131004); produto junto de live
  08  ponta a ponta: o post real do Promotom 115973 (TV na live) → zero
      operação no canal de cupons; o 19000 real → nos dois canais

    python tests/test_cupons_campanhas.py
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_espelho_cupons import (CANAL, AOC32, LIVE_URL, PRODUTO_COM_CUPOM,  # noqa: E402
                                 PRODUTO_URL, cenario, drenar, foto, msg, principal_de, pub)
from _harness_e5 import rodar                                   # noqa: E402
import config                                                   # noqa: E402
from config import GRUPO_DESTINO                                # noqa: E402
from database import db_espelho_get                             # noqa: E402
from database_conexao import _db                                # noqa: E402
from pipeline import espelho_cupons, familia, resolucao_identidade  # noqa: E402
from pipeline.enriquecimento import enriquecer                  # noqa: E402

FADA_CUPONS = config.GRUPO_ID["fadadoscupons"]
PSP_19170 = "🔥 Compre R$99 em ganhe 25% OFF em Nivea\n\nhttps://link.amazon/B0aPJcrlR"
PSP_19170_URL = ("https://www.amazon.com.br/promotion/psp/A3FYKSNZYLX09K"
                 "?tag=fullpromotion02-20")
CASH_19172 = "🔥 Cupom Shopee 50% Cashback\n\n✅ Resgate aqui:\nhttps://s.shopee.com.br/9KjyXQRaU5"


def psp_19170():
    return msg(FADA_CUPONS, PSP_19170, urls_longas=[PSP_19170_URL], plat="amazon")


def cash_19172():
    return msg(FADA_CUPONS, CASH_19172, urls_longas=["https://shopee.com.br/m/cashback"])


def _vai(chaves):
    """A regra, com o canal LIGADO (fora de um cenário ele é no-op)."""
    antes = os.environ.get("CANAL_CUPONS")
    os.environ["CANAL_CUPONS"] = CANAL
    espelho_cupons.iniciar()
    try:
        return espelho_cupons.vai_para_cupons(chaves)
    finally:
        if antes is None:
            os.environ.pop("CANAL_CUPONS", None)
        else:
            os.environ["CANAL_CUPONS"] = antes
        espelho_cupons.iniciar()


# ══════════════════════════════════════════════════════════════════
def test_01_classificacao(r):
    casos = [
        ("psp_19170", psp_19170(), True),
        ("cashback_19172", cash_19172(), True),
        ("amazon_blackfriday", msg(FADA_CUPONS, "🔥 Black Friday Amazon\n\nhttps://amzn.to/4abc",
                                   urls_longas=["https://www.amazon.com.br/blackfriday"
                                                "?tag=fullpromotion02-20"], plat="amazon"), True),
        ("lista_ml", msg(FADA_CUPONS, "🔥 Ofertas Black Friday Mercado Livre\n\nhttps://meli.la/1abc",
                         urls_longas=["https://lista.mercadolivre.com.br/"
                                      "_Container_promotions-77-full"], plat="mercadolivre"), True),
        ("shopee_m", msg(FADA_CUPONS, "🔥 Especial Black Friday Shopee\n\nhttps://s.shopee.com.br/x",
                         urls_longas=["https://shopee.com.br/m/especial-black-friday"]), True),
        # até 30/11/2026 (1ª versão deste MR) a live sozinha ia; o dono decidiu
        # pela linha da Fada, que não solta live (teste 07)
        ("live_shopee", msg(FADA_CUPONS, "🔴 Live Shopee agora\n\nhttps://s.shopee.com.br/y",
                            urls_longas=[LIVE_URL]), False),
        ("texto_sem_link", msg(FADA_CUPONS, "🔥 Começou a Black Friday da Amazon! Corre",
                               plat="amazon"), True),
        ("cupom_com_codigo", msg(FADA_CUPONS, "🎟 Cupom Shopee: FRETE10\nhttps://s.shopee.com.br/z",
                                 urls_longas=["https://shopee.com.br/m/cupom-de-desconto"],
                                 cupons=["FRETE10"]), True),
        ("produto", msg(FADA_CUPONS, AOC32, urls_longas=[PRODUTO_URL]), False),
        ("produto_com_cupom", msg(FADA_CUPONS, PRODUTO_COM_CUPOM, urls_longas=[PRODUTO_URL],
                                  cupons=["FONE10"]), False),
    ]
    for rot, n, esperado in casos:
        ofertas = enriquecer(n).ofertas
        r.check(_vai(ofertas) is esperado, f"01.{rot}", str(ofertas))
    r.check(_vai([]) is False, "01.vazio_nao_vai")
    r.check(_vai(["amazon|nova|x"]) is False, "01.especie_desconhecida_nao_vai")
    r.check(_vai(["amazon|url|https://www.amazon.com.br/promotion/psp/X",
                  "amazon|B0FLRC6T9L"]) is False, "01.campanha_com_produto_nao_vai")
    # fatos exibidos (não são âncora) não decidem: a campanha com a página
    # exibida vai; o produto com ela não vai
    psp = "amazon|url|https://www.amazon.com.br/promotion/psp/A3FYKSNZYLX09K"
    r.check(_vai([psp, familia.chave_link("amazon", "https://www.amazon.com.br/x"),
                  familia.chave_codigo_no_texto("amazon", "NIVEA25")]) is True,
            "01.campanha_com_fatos_exibidos_vai")
    r.check(_vai(["amazon|B0FLRC6T9L", familia.chave_link("amazon", "https://a/x")]) is False,
            "01.produto_com_fato_nao_vai")
    r.check(_vai([familia.chave_link("shopee", "https://shopee.com.br/m/x")]) is False,
            "01.so_fato_nao_vai")
    # o de sempre não regride: composição de cupom vai mesmo com chave estranha
    r.check(_vai(["shopee|cupb|geral", "shopee|nova|x"]) is True, "01.cupom_de_sempre_intocado")
    fechada = getattr(espelho_cupons, "_ESPECIES_DO_CANAL", None)
    r.check(fechada == resolucao_identidade._SEGMENTOS_DE_ESPECIE,
            "01.lista_fechada_e_a_do_nucleo", str(fechada))
    fatos = getattr(espelho_cupons, "_FATOS_EXIBIDOS", None)
    do_nucleo = {familia.chave_link("p", "u").split("|")[1],
                 familia.chave_codigo_no_texto("p", "C").split("|")[1]}
    r.check(fatos == do_nucleo, "01.fatos_exibidos_sao_os_do_nucleo", f"{fatos} {do_nucleo}")


def test_02_psp_real_sai_nos_dois_canais(r):
    async def corpo(c):
        await pub(psp_19170(), score=8)
    c = cenario(corpo)
    principal = list(c.no_canal(GRUPO_DESTINO).values())
    cupons = list(c.no_canal(CANAL).values())
    r.check(len(principal) == 1 and len(cupons) == 1, "02.uma_em_cada_canal",
            f"{len(principal)} {len(cupons)}")
    if principal and cupons:
        r.check(cupons[0].message == principal[0].message and "Nivea" in principal[0].message,
                "02.mesmo_texto", repr(cupons[0].message[:80]))


def test_03_cashback_real_com_foto(r):
    async def corpo(c):
        await pub(foto(cash_19172()), score=4)
    c = cenario(corpo)
    principal = list(c.no_canal(GRUPO_DESTINO).values())
    cupons = list(c.no_canal(CANAL).values())
    r.check(len(principal) == 1 and len(cupons) == 1, "03.uma_em_cada_canal",
            f"{c.ops_em(GRUPO_DESTINO)} {c.ops_em(CANAL)}")
    t_principal, t_copia = c.inicio(GRUPO_DESTINO, "send_file"), c.inicio(CANAL, "send_file")
    r.check(len(t_principal) == 1 and len(t_copia) == 1 and t_copia[0] >= t_principal[0],
            "03.copia_depois_do_principal", f"{t_principal} {t_copia}")
    if principal and cupons:
        r.check(getattr(cupons[0].media, "tag", None) == getattr(principal[0].media, "tag", 0)
                and cupons[0].message == principal[0].message,
                "03.mesma_foto_e_texto")


def test_04_produto_nao_vai(r):
    async def corpo(c):
        await pub(foto(msg(FADA_CUPONS, AOC32, urls_longas=[PRODUTO_URL, LIVE_URL])), score=5)
        await pub(msg(FADA_CUPONS, PRODUTO_COM_CUPOM, urls_longas=[PRODUTO_URL],
                      cupons=["FONE10"]), score=5)
    c = cenario(corpo)
    r.check(len(c.no_canal(GRUPO_DESTINO)) == 2 and not c.ops_em(CANAL),
            "04.zero_operacao_no_canal_de_cupons", str(c.ops_em(CANAL)))


def test_05_campanha_que_passa_a_exibir_produto(r):
    out = {}

    async def corpo(c):
        n = psp_19170()
        await pub(n, score=8)
        await drenar()
        mid = principal_de(c, n)
        out["antes"] = db_espelho_get(mid)
        with _db() as db:                                  # passa a exibir produto
            db.execute("INSERT INTO post_exibida(msg_id_dest,identity,ts) VALUES(?,?,?)",
                       (mid, "amazon|B0FLRC6T9L", time.time()))
        espelho_cupons.conteudo(mid)
        await drenar()
        out["saiu"] = db_espelho_get(mid)
        with _db() as db:                                  # volta a ser só campanha
            db.execute("DELETE FROM post_exibida WHERE identity='amazon|B0FLRC6T9L'")
        espelho_cupons.conteudo(mid)
        await drenar()
        out["voltou"] = db_espelho_get(mid)
    c = cenario(corpo)
    r.check(out["antes"] is not None, "05.campanha_entrou", str(out))
    r.check(out["saiu"] is None, "05.com_produto_sai", str(out))
    r.check(out["voltou"] is not None and len(c.no_canal(CANAL)) == 1,
            "05.sem_produto_volta", str(out))


def test_06_reconciliacao_cria_a_copia_da_campanha(r):
    out = {}

    async def corpo(c):
        n = cash_19172()
        await pub(n, score=4)
        await drenar()
        mid = principal_de(c, n)
        esp = db_espelho_get(mid)
        if esp is not None:                                # some a cópia e o vínculo
            await c.delete_messages(CANAL, [esp])
            with _db() as db:
                db.execute("DELETE FROM espelho_post WHERE msg_id_dest=?", (mid,))
        espelho_cupons.conteudo(mid)
        await drenar()
        out["recriada"] = db_espelho_get(mid)
    c = cenario(corpo)
    r.check(out["recriada"] is not None and len(c.no_canal(CANAL)) == 1,
            "06.reconciliacao_cria", f"{out} {c.ops_em(CANAL)}")


# ── A linha da Fada dos Cupons (dono, 30/11/2026) ─────────────────────
AMZ = "amazon|url|https://www.amazon.com.br/"
TAG = "tag=fullpromotion02-20"
LINHA_DA_FADA = [                          # (rótulo, chaves exibidas — reais)
    ("psp_18816", [AMZ + "promotion/psp/A15K8T0ESFG2W8?" + TAG]),
    ("blackfriday_18887", [AMZ + "blackfriday?" + TAG]),
    ("evento_futuro_primeday", [AMZ + "primeday?" + TAG]),
    ("shopee_m_18904", ["shopee|url|https://shopee.com.br/m/especial-black-friday"]),
    ("shopee_m_18959", ["shopee|url|https://shopee.com.br/m/cupom-de-desconto"]),
    ("figurinhas_rastreio", ["shopee|url|https://shopee.com.br/m/figurinhas?mmp_pid=an_1"]),
    ("cashback_live_19000", ["shopee|cash|100"]),
    ("cashback_19172", ["shopee|cash|50"]),
    ("cashback_sem_percentual", ["shopee|cash"]),
    ("texto_19087", ["amazon|txt|1804e269925c7f32a9c6167232d91837"]),
    ("lista_ml_18957", ["mercadolivre|dest|mercadolivre:lista:_Container_14223011-409859003:14223011"]),
    ("cupom_da_live", ["shopee|cupb|v:10-50", "shopee|url|https://live.shopee.com.br/live/7199917"]),
    ("cashback_na_live_19000_exibido", ["shopee|cash|100",
                                        "shopee|url|https://live.shopee.com.br/live/8388256"]),
    ("campanha_resgatada_na_live", ["shopee|url|https://shopee.com.br/m/especial-black-friday",
                                    "shopee|url|https://live.shopee.com.br/live/8388256"]),
]
FORA_DA_LINHA = [
    ("live_8347349_fumotom_52622", ["shopee|url|https://live.shopee.com.br/live/8347349"]),
    ("live_8357939_promotom_115427", ["shopee|url|https://live.shopee.com.br/live/8357939"]),
    ("live_8388256_promotom_115973", ["shopee|url|https://live.shopee.com.br/live/8388256"]),
    ("vitrine_b_node_samuel_129336", [AMZ + "b?node=220551648011&" + TAG]),
    ("busca_s_fadapromos_15365", [AMZ + "s?i=specialty-aps&" + TAG]),
    ("busca_s_promotom_116571", [AMZ + "s?i=merchant-items&" + TAG]),
    ("epic_games_promotom_115660", ["amazon|url|https://store.epicgames.com/pt-BR/free-games"]),
    ("sec_ml_samuel_131004", ["mercadolivre|url|https://mercadolivre.com/sec/2QHVXjk"]),
    ("produto_na_live", ["shopee|338371559.22593482107",
                         "shopee|url|https://live.shopee.com.br/live/8388256"]),
    ("duas_lives", ["shopee|url|https://live.shopee.com.br/live/8388256",
                    "shopee|url|https://live.shopee.com.br/live/8347349"]),
    ("amazon_produto_dp_sem_id", [AMZ + "dp?" + TAG]),
    ("amazon_evento_com_filtro", [AMZ + "blackfriday?node=123&" + TAG]),
    ("shopee_raiz", ["shopee|url|https://shopee.com.br/"]),
    ("amazon_outro_host", ["amazon|url|https://amazon.com/blackfriday?" + TAG]),
]
TV_115973 = ('(Pelo App) Smart Tv 50" Philco Qled Uhd P50cra\n\nR$ 1407\n'
             "-Resgate todos os cupons na Live (sacola laranja) no APP e adicione pela "
             "sacola aqui:\nhttps://s.shopee.com.br/3Vm97FCOqP\n\n-Anúncio")
CASH_19000 = ("🚨 CUPOM 100% DE CASHBACK \n\n👉 Resgate na live: \n"
              "https://s.shopee.com.br/7KyrlehbTy\n\nVálido para todo APP! Resgate na "
              "sacola laranja no canto inferior esquerdo.")
LIVE_8388256 = "https://live.shopee.com.br/live/8388256"


def test_07_a_linha_da_fada(r):
    for rot, chaves in LINHA_DA_FADA:
        r.check(_vai(chaves) is True, f"07.vai.{rot}", str(chaves))
    for rot, chaves in FORA_DA_LINHA:
        r.check(_vai(chaves) is False, f"07.nao_vai.{rot}", str(chaves))


def test_08_ponta_a_ponta_live_e_19000(r):
    promotom = config.GRUPO_ID["promotom"]
    tv = msg(promotom, TV_115973, urls_longas=[LIVE_8388256])
    cash = msg(FADA_CUPONS, CASH_19000, urls_longas=[LIVE_8388256])
    r.check(enriquecer(tv).ofertas == ["shopee|url|" + LIVE_8388256]
            and enriquecer(cash).ofertas == ["shopee|cash|100"], "08.chaves_reais",
            f"{enriquecer(tv).ofertas} {enriquecer(cash).ofertas}")

    async def corpo_tv(c):
        await pub(tv, score=6)
    c = cenario(corpo_tv)
    r.check(len(c.no_canal(GRUPO_DESTINO)) == 1 and not c.ops_em(CANAL),
            "08.tv_na_live_so_no_principal", str(c.ops_em(CANAL)))

    async def corpo_cash(c):
        await pub(cash, score=4)
    c = cenario(corpo_cash)
    r.check(len(c.no_canal(GRUPO_DESTINO)) == 1 and len(c.no_canal(CANAL)) == 1,
            "08.cashback_19000_nos_dois", str(c.ops_em(CANAL)))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CANAL DE CUPONS · tudo menos produto (linha da Fada dos Cupons)"))
