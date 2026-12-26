"""
FONTE NOVA — @superofertasbr (pedido do Léo, 26/12/2026).

O canal ("Super Ofertas", rede do Nerd Ofertas) assina TODA mensagem com
links do site do grupo — nerdofertas.com/t (convite), /precos/p/<produto>
(histórico) e /grupos/… —, que não são t.me e por isso não eram convite.
O bloco de um link que nenhuma loja reivindica só saía quando o texto não
citava loja (filtros_bloco._ancora_em_plataforma): como o endereço do
histórico leva o NOME do produto, "fire-tv-stick-hd-amazon-…" mantinha a
linha, e o site do concorrente ia ao ar no canal do Léo.

Medido na prévia pública (superofertasbr/44274–45453, 21–26/12/2026, 1.180
mensagens, todas com foto, nenhuma resposta, edição visível ou cupom sem
código): 775 de loja que o bot converte; nas outras 405 o link é de loja sem
plugin (Dafiti, Kabum, farmácias…) e a mensagem cai em "Zero links
convertidos".

  01  cadastro: fonte, ID real e papel — o MESMO das Ofertas Convertidas
      (Léo, 26/12/2026: "não precisa de curadoria… o que vier passa"): isenta
      da curadoria, passa no portão de cupom sem código e mista; não dá aval
      e não é só imagem. O hardware dela publicando: test_curadoria 07
  02  nerdofertas.com é convite em qualquer forma; domínio parecido fica
  03  mensagens reais de ponta a ponta: título, preço, cupom e link da loja
      ficam; nada do nerdofertas.com
  04  produto com nome de loja no título (o vazamento): idem
  05  @superofertasbr citado por outra fonte sai, como todo grupo do config

    python tests/test_fonte_superofertasbr.py
"""
from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import preparar, rodar                         # noqa: E402

preparar()

from database import _init_db                                   # noqa: E402

_init_db()

import config                                                   # noqa: E402
import plataformas                                              # noqa: E402
from pipeline import curadoria, fontes, normalizacao            # noqa: E402
from pipeline.filtros_linha import filtrar, sem_convites        # noqa: E402
from pipeline.ingestao import MensagemBruta, links_de           # noqa: E402
from pipeline.montagem import montar                            # noqa: E402
from pipeline.normalizacao_texto import limpar_texto            # noqa: E402
from plataformas import registry                                # noqa: E402

plataformas.inicializar()

ID_REAL = -1001262825990
RODAPE = "\n\n🚀 Mais grupos de ofertas e cupons: https://nerdofertas.com/t"

# Mensagens reais (prévia pública; HTML → markdown do Telethon)
KIT_45434 = ("➡️ Kit Haskell Cavalo Forte Shampoo+ Condicionador 500ml\n\n"
             "📉 Média 30d: ~~R$ 139,90~~ __(-34%)__\n✅ **R$ 92** 😱😱\n"
             "🏆 Menor preço já registrado\n\n🛒 https://meli.la/1WorrXm\n"
             "📊 Histórico: https://nerdofertas.com/precos/p/"
             "kit-haskell-cavalo-forte-shampoo-condicionador-500ml" + RODAPE)
TAPETE_45439 = ("➡️ Kit Tapetes Passadeira 3 Peças Linea Luxo Tear Para Cozinha\n\n"
                "📉 Média 30d: ~~R$ 142,50~~ __(-23%)__\n✅ **R$ 109** 😱😱\n"
                "🏷 Cupom: `MELISUPERCLUB`\n\n🛒 https://meli.la/2Nyt78X\n"
                "📊 Histórico: https://nerdofertas.com/precos/p/"
                "kit-tapetes-passadeira-3-pecas-linea-luxo-tear-para-cozinha" + RODAPE)
FRALDA_45344 = ("➡️ Fralda Pampers Confort Sec XXG com 148 Unidades\n\n"
                "✅ **R$ 146,30** 😱😱\n\n🛒 https://link.amazon/B05HvfTAE" + RODAPE
                + "\n\n👶 Fraldas em oferta todo dia no canal Ofertas dos Pequenos: "
                  "https://nerdofertas.com/grupos/ofertas-pequenos")
# SINTÉTICA: o formato real com um produto que leva o nome da loja
FIRE_TV = ("➡️ Fire TV Stick HD Amazon com Controle Alexa\n\n"
           "📉 Média 30d: ~~R$ 399~~ __(-30%)__\n✅ **R$ 279** 😱😱\n\n"
           "🛒 https://link.amazon/B0abcdEFG\n"
           "📊 Histórico: https://nerdofertas.com/precos/p/"
           "fire-tv-stick-hd-amazon-com-controle-alexa" + RODAPE)


async def _resolver(converter, msg_id=0, texto=""):
    """Só a rede da afiliação é falsa: converte o que a loja reconhece."""
    mapa, plats = {}, []
    for i, u in enumerate(converter):
        p = registry.resolver(u)
        if p is not None:
            mapa[u] = f"https://afiliado.teste/{msg_id}/{i}"
            plats.append(p.identificador)
    return mapa, dict(mapa), plats


def _publicado(texto, codigos=()):
    async def corpo():
        b = MensagemBruta(msg_id=45434, chat=str(ID_REAL), texto=texto,
                          links=links_de(texto), tem_midia=True, media_obj=None,
                          code_entities=list(codigos))
        norm = await normalizacao.normalizar(b)
        return (await montar(norm)).texto if norm is not None else None
    real = normalizacao.resolver_e_afiliar
    normalizacao.resolver_e_afiliar = _resolver
    try:
        return asyncio.run(corpo())
    finally:
        normalizacao.resolver_e_afiliar = real


def _limpo(r, nome, saida, *fica):
    r.check(saida is not None and all(t in saida for t in fica), f"{nome}.oferta_fica", str(saida))
    baixa = (saida or "").lower()
    r.check(not [t for t in ("nerdofertas", "histórico", "mais grupos", "ofertas dos pequenos")
                 if t in baixa], f"{nome}.nada_do_concorrente", str(saida))


def test_01_cadastro(r):
    r.check("superofertasbr" in config.GRUPOS_ORIGEM, "01.fonte", str(config.GRUPOS_ORIGEM))
    cid = config.GRUPO_ID.get("superofertasbr")
    r.check(cid == ID_REAL, "01.id_real", str(cid))
    conv = config.GRUPO_ID["ofertasconvertidas"]
    r.check(curadoria._papel(ID_REAL) == curadoria._papel(conv) == "ISENTA",
            "01.sem_curadoria", curadoria._papel(ID_REAL))
    for nome in ("CURADORIA_ISENTOS", "CURADORIA_AVALISTAS_FONTE", "CRIADORES_CUPOM_SEM_CODIGO",
                 "FONTES_SO_IMAGEM", "CURADORIA_SINAL_E_AVAL"):
        grupo = getattr(config, nome)
        r.check((ID_REAL in grupo or str(ID_REAL) in grupo) == (conv in grupo or str(conv) in grupo),
                f"01.mesmo_papel_das_convertidas.{nome}")
    for ofertas in (["shopee|cupb|geral"], ["shopee|cup|NATAL10", "shopee|cupb|p:30"]):
        r.check(fontes.cupom_sem_codigo_barrado(str(ID_REAL), ofertas) == ""
                and fontes.cupom_sem_codigo_barrado(str(config.GRUPO_ID["promotom"]), ofertas) != "",
                f"01.portao_de_cupom.{len(ofertas)}")


def test_02_site_do_grupo_e_convite(r):
    for i, linha in enumerate((
            "🚀 Mais grupos de ofertas e cupons: https://nerdofertas.com/t",
            "📊 Histórico: https://nerdofertas.com/precos/p/echo-dot-amazon",
            "👶 Fraldas todo dia no canal: https://nerdofertas.com/grupos/ofertas-pequenos",
            "Mais grupos: http://www.nerdofertas.com",
            "Mais grupos: nerdofertas.com/t",
            "[Mais grupos](https://nerdofertas.com/t)",
            "[Mais grupos](nerdofertas.com/t)",
            "Entre no grupo: https://go.nerdofertas.com/abc")):
        r.check(filtrar(limpar_texto(linha)) == "" and sem_convites(linha) == "",
                f"02.sai.{i}", repr(filtrar(limpar_texto(linha))))
    r.check(filtrar("Fone JBL R$ 99 https://nerdofertas.com/precos/p/fone-jbl")
            == "Fone JBL R$ 99", "02.oferta_na_mesma_linha_fica")
    for i, linha in enumerate((
            "Loja: https://nerdofertas.com.br/x", "Loja: https://supernerdofertas.com/x",
            "Loja: https://nerdofertas.community/x", "https://meli.la/1WorrXm",
            "Teclado Nerd Ofertas Edition R$ 99")):
        r.check(filtrar(linha) == linha, f"02.fica.{i}", repr(filtrar(linha)))


def test_03_mensagens_reais(r):
    _limpo(r, "03.45434", _publicado(KIT_45434),
           "Kit Haskell Cavalo Forte", "R$ 92", "Média 30d", "🛒")
    _limpo(r, "03.45439", _publicado(TAPETE_45439, ["MELISUPERCLUB"]),
           "Kit Tapetes Passadeira", "R$ 109", "MELISUPERCLUB", "🛒")
    _limpo(r, "03.45344", _publicado(FRALDA_45344), "Fralda Pampers", "R$ 146,30", "🛒")


def test_04_nome_de_loja_no_titulo(r):
    _limpo(r, "04.fire_tv", _publicado(FIRE_TV), "Fire TV Stick HD Amazon", "R$ 279", "🛒")
    for loja in ("shopee", "magalu", "mercado-livre", "netshoes"):
        _limpo(r, f"04.{loja}", _publicado(FIRE_TV.replace("hd-amazon", f"hd-{loja}")),
               "Fire TV Stick HD Amazon", "R$ 279")


def test_05_arroba_da_fonte_nova(r):
    r.check(filtrar("Peguei no @superofertasbr") == "", "05.arroba_conhecido_sai",
            repr(filtrar("Peguei no @superofertasbr")))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "FONTE NOVA · @superofertasbr"))
