"""
CHAMADA NÃO É NOME — "liberou", "mais", "ainda", "saiu", "ativou",
"tentem", "testem" nunca viram nome de campanha.

Caso real (21/11, 10:25 BRT; logs da Railway e prévia pública):
  Promotom 115073 (13:25:31 UTC) "Liberou mais cupons! Cupom R$ 20 em R$ 60
    Amazon" + 2 links → `amazon|cupb|liberou-mais` → post 40026.
  Samuel 128846 (13:26:06 UTC) "🔥 mais cupons! Cupom R$ 20 em R$ 60
    Amazon" + 2 links → `amazon|cupb|mais` → post 40027.
  O MESMO cupom, com os MESMOS dois links publicados, saiu duas vezes: as
  âncoras eram a chamada de cada fonte, e a Amazon não tem a Frente M.

O avesso, na main de hoje (f43f61d): dois cupons Amazon DIFERENTES com a
mesma chamada ("mais cupons! R$ 20 em R$ 60" × "Mais cupons! R$ 50 em
R$ 250") casam pela âncora `mais`, e o segundo cupom some do canal.

Regra (pipeline.assunto_oferta._NOME_MOLDURA): a chamada sai do nome;
sobra o que a fonte declarou — o nome de verdade, a assinatura do
benefício ou o genérico.

  01  retrato: chaves dos títulos reais (incidente, corpus, nomes de
      verdade e os avisos de teaser, que ficam como estão)
  02  21/11 nas 2 ordens e simultâneo: 1 post
  03  cupons diferentes com a mesma chamada: separados (outra fonte e
      mesma fonte, 2 ordens)
  04  régua da Frente M: o par de 21/11 é "igual"; os diferentes não

    python tests/test_chamada_nao_e_nome.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_encontro_por_destino as D                           # noqa: E402
from test_cupom_sem_codigo import FADA, PROMOTOM, SAMUEL        # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from pipeline import cupom_lancamento as CL                     # noqa: E402
from pipeline.assunto_oferta import nome_declarado              # noqa: E402
from pipeline.identidade_oferta import identidades              # noqa: E402

# Páginas PSP (o destino real não é lido no teste: o que importa é que as
# duas fontes publicaram os MESMOS dois links — mesma página dos dois lados).
PSP_1 = "https://www.amazon.com.br/promotion/psp/ORA21NOV00001"
PSP_2 = "https://www.amazon.com.br/promotion/psp/ORA21NOV00002"
PSP_3 = "https://www.amazon.com.br/promotion/psp/ORA21NOV00003"

# ── corpus real (prévia pública, 21/11) ──────────────────────────
PROMOTOM_115073 = ("Liberou mais cupons! Cupom R$ 20 em R$ 60 Amazon\n\n"
                   "1 https://link.amazon/B09hdoRq2\n2 https://link.amazon/B06oEQbwQ")
SAMUEL_128846 = ("🔥 mais cupons! Cupom R$ 20 em R$ 60 Amazon\n\n"
                 "1. https://amzn.to/4eCyViz\n2. https://amzn.to/4gbt4QN\n\nanúncio")


def real(chat, texto, urls=(PSP_1, PSP_2)):
    """Como a normalização entrega (filtros de linha e de bloco)."""
    tl = D.filtrar(D.limpar_texto(texto))
    tl = D.filtrar_blocos(tl, {u.rstrip(".,;)>"): u for u in D._RE_URL.findall(tl)})
    return D.msg(chat, tl, urls_longas=list(urls), plat="amazon")


def _21_11():
    return {"promotom": real(PROMOTOM, PROMOTOM_115073),
            "samuel": real(SAMUEL, SAMUEL_128846)}


def _posts(ns, juntos=False):
    c, out = D._rodar(list(ns), juntos=juntos)
    return D._posts(c), out


# ══════════════════════════════════════════════════════════════════
def test_01_retrato(r):
    ns = _21_11()
    for k, n in ns.items():
        r.check(identidades(n) == ["amazon|cupb|v:20-60"], f"01.{k}_assinatura",
                str(identidades(n)))
    # chamada sai do nome — títulos reais do corpus (31/08–10/11)
    sem_nome = (("amazon", "Mais cupons Amazon"),                       # Promotom 113100
                ("mercadolivre", "Mais Cupons Mercado Livre"),          # Promotom 110799
                ("amazon", "🚨 Ainda ativo! Cupom Amazon APP"),         # Fada 13002
                ("shopee", "🔥 Cupom Shopee ainda Ativo"),              # Samuel 121620
                ("shopee", "🚨 SAIU CUPOM SHOPEE"),                     # Fada 2586
                ("amazon", "🚨 Ativou! Cupom Amazon APP"),              # Fada 13450
                ("amazon", "Tentem agora! Cupom Amazon"),               # Promotom 105092
                ("amazon", "testem Cupom Amazon"))                      # Promotom 105418
    for plat, t in sem_nome:
        r.check(nome_declarado(t, plat) == "", f"01.chamada_sem_nome.{t[:24]}",
                nome_declarado(t, plat))
    # o nome de verdade continua — e a chamada não o suja mais
    com_nome = (("shopee", "🚨 LIBEROU! CUPOM DE FRETE GRÁTIS SHOPEE", "frete"),  # Fada 846
                ("shopee", "🔥 Cupom 50% OFF Shopee VIP ainda Ativo!!", "vip"),   # Samuel 120812
                ("amazon", "🔥 Cupom Amazon Primeira Compra", "primeira_compra"),
                ("shopee", "🔥 Novos Cupons Shopee Fidelidade (APP)", "fidelidade"),
                ("amazon", "🚨 Cupons Amazon Combando", "combando"))
    for plat, t, nome in com_nome:
        r.check(nome_declarado(t, plat) == nome, f"01.nome_de_verdade.{nome}",
                nome_declarado(t, plat))
    # aviso de cupom que ainda vai sair: decisão pendente do dono — intocado
    teaser = (("mercadolivre", "🔥 Próximo Cupom 25% OFF Mercado Livre", "proximo"),
              ("amazon", "🚨 Possível cupom 50% OFF Amazon", "possivel"),
              ("shopee", "🚨 13H tem cupom Shopee", "tem"))
    for plat, t, nome in teaser:
        r.check(nome_declarado(t, plat) == nome, f"01.teaser_intocado.{nome}",
                nome_declarado(t, plat))


def test_02_21_11_um_post(r):
    for rot, ordem, juntos in (("promotom_antes", ("promotom", "samuel"), False),
                               ("samuel_antes", ("samuel", "promotom"), False),
                               ("simultaneo", ("promotom", "samuel"), True)):
        ns = _21_11()
        posts, out = _posts((ns[k] for k in ordem), juntos=juntos)
        r.check(len(posts) == 1 and len(set(out.values())) == 1,
                f"02.um_post.{rot}", f"{len(posts)} {out}")


def test_03_mesma_chamada_cupons_diferentes(r):
    pares = (
        ("mais", "🔥 mais cupons! Cupom R$ 20 em R$ 60 Amazon\n\n1. https://amzn.to/a1",
         "Mais cupons! Cupom R$ 50 em R$ 250 Amazon\n\n1 https://link.amazon/b1"),
        ("ainda", "Ainda ativo! Cupom Amazon R$ 15 OFF em R$ 100\n\nhttps://amzn.to/a2",
         "Ainda ativo! Cupom Amazon R$ 40 OFF em R$ 300\n\nhttps://amzn.to/b2"),
        ("ativou", "🚨 Ativou! Cupom Amazon R$ 20 OFF em R$ 100\n\nhttps://amzn.to/a3",
         "Ativou! Cupom Amazon R$ 30 OFF em R$ 200\n\nhttps://amzn.to/b3"),
        ("liberou", "Liberou mais cupons! Cupom R$ 20 em R$ 60 Amazon\n\nhttps://amzn.to/a4",
         "Liberou mais cupons! Cupom R$ 30 em R$ 150 Amazon\n\nhttps://amzn.to/b4"),
    )
    for rot, ta, tb in pares:
        for fontes in ((SAMUEL, PROMOTOM), (FADA, FADA)):
            for inv in (False, True):
                a = real(fontes[0], ta, (PSP_1,))
                b = real(fontes[1], tb, (PSP_3,))
                posts, out = _posts((b, a) if inv else (a, b))
                r.check(len(posts) == 2 and out[a.msg_id] != out[b.msg_id],
                        f"03.separados.{rot}.{'mesma' if fontes[0] == fontes[1] else 'outra'}"
                        f"_fonte.{'inv' if inv else 'dir'}",
                        f"{identidades(a)} {identidades(b)} {out}")


def test_04_regua_da_frente_m(r):
    ns = _21_11()
    pp = CL.perfil(ns["promotom"].texto_analise, "amazon")
    ps = CL.perfil(ns["samuel"].texto_analise, "amazon")
    r.check(CL.compativeis(pp, ps) == "igual", "04.par_de_21_11_igual", f"{pp} {ps}")
    outro = CL.perfil("Mais cupons! Cupom R$ 50 em R$ 250 Amazon", "amazon")
    r.check(CL.compativeis(ps, outro) == "conflito", "04.beneficio_diferente_conflito",
            f"{ps} {outro}")


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom', 'SamuelF3lipePromo',), texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "CHAMADA NÃO É NOME"))
