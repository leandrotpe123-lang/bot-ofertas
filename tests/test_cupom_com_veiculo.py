"""
CUPOM COM LINK-VEÍCULO — a condição do cupom não é preço de produto.

Produção, 17/11/2026 19:30–19:32 UTC (logs da Railway e prévias públicas):
o MESMO cupom Amazon BLACKPRIME15 virou TRÊS posts, e um post de produto
real foi SOBRESCRITO pelo texto do cupom.
  Promotom 114525 "15% OFF adicional em compras, limitado a R$ 300.00:
      BLACKPRIME15 — Resgate o cupom aqui: <link>"; o link leva a um
      produto (B0CNKVYLF5) → `identity=amazon|B0CNKVYLF5` → post 38369.
  Fumotom 49878 Notebook ASUS VivoBook (R$ 2219, cupom BLACKPRIME15) →
      post 38370 `amazon|B0CYW2N6TX`.
  Samuel 128258 o mesmo cupom, "Teste aqui:" com o link do NOTEBOOK →
      casou pelo produto com o 38370 → EVOLUI 8→10 → o post do notebook
      passou a mostrar só o cupom; título e preço do notebook sumiram.
  Fada 18677 o mesmo cupom, "Lista:" (página PSP) → `cup|BLACKPRIME15`
      → terceiro post (38374).
Causa: o portão R1×R2 (assunto_oferta.beneficio_e_de_loja) só reconhecia
"limite R$", "até R$", "em R$" e "acima de R$" como CONDIÇÃO do benefício.
"limitado a R$ 300.00" contava como PREÇO DE ITEM; com link de produto, a
dúvida vai para o produto (zona cinzenta ratificada) e o cupom vira post do
produto-veículo. O mesmo em 2 anos de corpus: 531 posts de cupom puro com
"limitado a", "compra mínima", "em compras de", "limite de", "a partir de".

  01  o portão: os três textos de cupom são benefício de loja; produto com
      preço continua produto; preço de verdade continua preço
  02  pipeline real, na ordem de produção: UM post do cupom (as três
      fontes) e o post do notebook INTACTO
  03  ordem inversa e simultâneo: o mesmo resultado
  04  o BF20OFF de 04/11 (Promotom 113197 × Samuel 125460 "Teste aqui"):
      um post só (na main eram dois: cupom + produto-veículo)

    python tests/test_cupom_com_veiculo.py
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_cupom_sem_codigo import (                             # noqa: E402
    FADA, PROMOTOM, SAMUEL, cenario, msg, publicar)
from _harness_e5 import rodar                                   # noqa: E402
from database import db_get_post                                # noqa: E402
from pipeline import origem                                     # noqa: E402
from pipeline.assunto_oferta import (                           # noqa: E402
    beneficio_e_de_loja, tem_preco_de_item)
from pipeline.natureza import natureza                          # noqa: E402

FUMOTOM = -1003775401737
AMZ = "amazon"
COD = ["BLACKPRIME15"]
DP = "https://www.amazon.com.br/dp/"
PROMOTOM_114525 = ("Cupom Amazon\n\n15% OFF adicional em compras, limitado a R$ 300.00: "
                   "BLACKPRIME15\n\n-Resgate o cupom aqui: https://amzn.to/43L4rFd\n\n-Anúncio")
FUMOTOM_49878 = ("Notebook ASUS VivoBook Go 15, AMD RYZEN 5 7520U, 8GB, 512GB SSD, "
                 "KeepOS/Linux, Tela 15,6\" FHD, Mixed Black - E1504FA-NJ732\n\nR$ 2219\n"
                 "-CUPOM: BLACKPRIME15\n\nhttps://www.amazon.com.br/dp/B0CYW2N6TX\n\n-Anúncio")
SAMUEL_128258 = ("🔥 Cupom Amazon\n\n🎟 15% OFF adicional em compras, limitado a R$ 300.00: "
                 "BLACKPRIME15\n\n⭐️ Teste aqui:\nhttps://amzn.to/4iReZd2\n\nanúncio")
FADA_18677 = ("🚨 Cupom Amazon\n\n🎟 15% OFF limitado a R$ 300: BLACKPRIME15\n\n✅ Lista:\n"
              "https://link.amazon/B0dS2yrHm\n\nanúncio")
PSP = "https://www.amazon.com.br/promotion/psp/A3KWFJYU8DNRWP"


def _mensagens():
    """Como a produção as viu: os links já expandidos (logs de 17/11)."""
    return [msg(PROMOTOM, PROMOTOM_114525, urls_longas=[DP + "B0CNKVYLF5"], cupons=COD, plat=AMZ),
            msg(FUMOTOM, FUMOTOM_49878, urls_longas=[DP + "B0CYW2N6TX"], cupons=COD, plat=AMZ),
            msg(SAMUEL, SAMUEL_128258, urls_longas=[DP + "B0CYW2N6TX"], cupons=COD, plat=AMZ),
            msg(FADA, FADA_18677, urls_longas=[PSP], cupons=COD, plat=AMZ)]


def test_01_portao(r):
    for rot, t in (("promotom_114525", PROMOTOM_114525), ("samuel_128258", SAMUEL_128258),
                   ("fada_18677", FADA_18677)):
        r.check(not tem_preco_de_item(t, COD) and beneficio_e_de_loja(t, COD),
                f"01.{rot}.beneficio_de_loja")
    r.check(tem_preco_de_item(FUMOTOM_49878, COD) and not beneficio_e_de_loja(FUMOTOM_49878, COD),
            "01.notebook_continua_produto")
    for rot, t in (("compra_minima", "🎟 20% OFF compra mínima R$30, limitado a R$300"),
                   ("em_compras_de", "🎟 R$ 200 OFF em compras de R$1.100"),
                   ("limite_de", "🎟 15% OFF acima de R$ 79, limite de R$ 80: MELHORCUPOM"),
                   ("a_partir", "🎟 10% OFF em compras a partir R$ 800.00 (limitado a R$ 200.00)"),
                   ("compras_mais", "🎟 5% OFF a mais em compras + R$ 80.00 (limitado a R$ 50.00)")):
        r.check(not tem_preco_de_item(t), f"01.condicao_nao_e_preco.{rot}")
    for rot, t in (("igual_preco", "-Dell 27\", Full HD, 240Hz, IPS, 99% sRGB = R$ 799"),
                   ("de_por", "50% de desconto de R$ 100 por R$ 50"),
                   ("produto_com_cupom", "Notebook ASUS\n\nR$ 2219\n🎟 15% OFF limitado a R$ 300: X")):
        r.check(tem_preco_de_item(t, ["X"]), f"01.preco_continua_preco.{rot}")
    ns = _mensagens()
    r.check([natureza(n) for n in ns] == ["cupom", "produto", "cupom", "cupom"],
            "01.naturezas", str([natureza(n) for n in ns]))


def _rodar(ordem):
    out = {}

    async def corpo(c):
        ns = _mensagens()
        seq = ns if ordem == "producao" else list(reversed(ns))
        if ordem == "juntos":
            await asyncio.gather(*(publicar(n) for n in ns))
        else:
            for n in seq:
                await publicar(n)
        out["posts"] = [origem.consultar(n.chat, n.msg_id) for n in ns]
        out["novos"] = c.novos
        out["texto_do_notebook"] = (db_get_post(out["posts"][1]) or {}).get("texto") or ""
    cenario(corpo)
    return out


def _checa(r, rot, o):
    cupom = {o["posts"][0], o["posts"][2], o["posts"][3]}
    r.check(o["novos"] == 2 and len(cupom) == 1 and o["posts"][1] not in cupom,
            f"{rot}.um_post_do_cupom_e_o_do_notebook", f"novos={o['novos']} posts={o['posts']}")
    r.check("Notebook ASUS" in o["texto_do_notebook"] and "Teste aqui" not in o["texto_do_notebook"],
            f"{rot}.notebook_intacto", o["texto_do_notebook"][:80])


def test_02_ordem_de_producao(r):
    _checa(r, "02", _rodar("producao"))


def test_03_ordem_inversa_e_simultaneo(r):
    _checa(r, "03.inversa", _rodar("inversa"))
    _checa(r, "03.juntos", _rodar("juntos"))


def test_04_bf20off_04_11(r):
    async def corpo(c):
        a = msg(PROMOTOM, "Cupom Amazon\n\n20% OFF em compras (limitado a R$ 50.00): BF20OFF\n\n"
                          "-Resgate o cupom aqui: https://link.amazon/B0ewHWkAW\n\n-Anúncio",
                urls_longas=["https://www.amazon.com.br/promotion/psp/A2BF20OFF"], cupons=["BF20OFF"],
                plat=AMZ)
        b = msg(SAMUEL, "🔥 Cupom Amazon\n\n🎟 20% OFF em compras (limitado a R$ 50.00): BF20OFF\n\n"
                        "⭐️ Teste aqui:\nhttps://amzn.to/4rp58xK\n\nanúncio",
                urls_longas=[DP + "B0F18883F3"], cupons=["BF20OFF"], plat=AMZ)
        for n in (a, b):
            await publicar(n)
        r.check(c.novos == 1 and origem.consultar(a.chat, a.msg_id)
                == origem.consultar(b.chat, b.msg_id), "04.um_post", f"novos={c.novos}")
    cenario(corpo)


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CUPOM COM LINK-VEÍCULO · condição do cupom não é preço de produto"))
