"""
SHOPEE — o link do PRODUTO sai sempre com o rótulo "⬇️ Link produto:".

Decisão do dono (15/12/2026): "todo link de produto da Shopee … coloque o
nome Link produto e esses 2 pontinhos, e o link do produto abaixo … pode
ser qualquer grupo … eu quero um padrão". A fonte manda como quiser — sem
rótulo (Fada Promoções), "-Link produto:" (Promotom, Fumotom: saía
"🛍 Link produto:"), o nome do produto ("Controle :", "Coleira:") —, e o
post sai igual:

    ⬇️ Link produto:
    <o link do produto, convertido>

Caso real: Fada Promoções 16050 (15/12/2026 03:13 UTC), post 47338.

Onde mora a regra (CLAUDE.md §3: plataforma só pelo registry):
  · o RÓTULO é da plataforma (contrato: `rotulo_link_produto`; só a Shopee
    declara);
  · QUAL link é produto, a normalização sabe — a canônica de cada link
    (TipoLink.PRODUTO) — e entrega por link (`rotulos_link_produto`);
  · a montagem só aplica, sem conhecer plataforma.

Segurança (nada se perde):
  · só com UM link de produto no post — com vários (sabores, variantes),
    o nome de cada um fica;
  · só troca rótulo PURO (o "Link produto:", ou um nome curto com ":"):
    linha com cupom, preço, resgate ou aviso nunca é apagada — se o link
    do produto está colado embaixo dela, ele é dela e fica como está;
  · fora da Shopee o rótulo não é inserido nem trocado (a setinha ⬇️ é o
    emoji da paleta para a linha de link em toda loja — test_visual_padrao 23).

  P01  derivação por link: produto Shopee → rótulo; página de cupons,
       campanha e outra plataforma → nada
  P02  real 16050 (Xbox, Fada Promoções): o link solto ganha o rótulo —
       a saída exata
  P03  formatos das fontes: "-Link produto:" (🛍 → ⬇️), na mesma linha
       (separa), "Controle :", "Coleira:", "Smart :", "Link do produto ⬇️",
       "🔗 Compre aqui:", "👉 Veja aqui"; colado no preço (bloco
       próprio); embaixo da descrição do item com preço (Fumotom 58970: a
       linha fica, o rótulo vem depois); link em negrito; colado no título
  P04  nada muda: dois links de produto (sabores), produto de outra
       plataforma (com e sem rótulo), rótulo com informação acima (cupom
       R$ 90 OFF, frase longa, aviso VIP; a frase com "link do produto" ou
       "veja aqui" e a linha marcada com 🔗/🛍/⬇️ — papel LINK não basta), cupom
       na mesma linha, post só com a página de cupons, sem rótulo declarado
  P05  idempotente: montar de novo a saída dá a mesma saída
  P06  o contrato da plataforma: só a Shopee declara o rótulo
  P07  caminho completo: normalizar() (resolvedor com a canônica de cada
       link) → montar_texto — o fato chega à montagem e a saída é a do P02

    python tests/test_shopee_link_produto.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import preparar, rodar                         # noqa: E402

preparar()

import plataformas                                              # noqa: E402

plataformas.inicializar()

from pipeline.filtros import filtrar, filtrar_blocos            # noqa: E402
from pipeline.montagem_texto import montar_texto                # noqa: E402
from pipeline.normalizacao import MensagemNormalizada           # noqa: E402
from pipeline.normalizacao_identidade import derivar_rotulos_link_produto  # noqa: E402
from pipeline.normalizacao_texto import limpar_texto, sem_marcacao  # noqa: E402
from plataformas import registry                                # noqa: E402

ROTULO = "⬇️ Link produto:"

# Links da Shopee: a página de cupons e o produto (a canônica de cada um).
CUPONS = "https://s.shopee.com.br/9fNFEDWF62"
PRODUTO = "https://s.shopee.com.br/2Vu4h2xrwx"
CAN_CUPONS = "https://shopee.com.br/m/cupons-de-desconto"
CAN_PRODUTO = "https://shopee.com.br/product/1509845472/18499921197"
SABOR_A, SABOR_B = "https://s.shopee.com.br/saborA", "https://s.shopee.com.br/saborB"
CAN_A = "https://shopee.com.br/product/111/222"
CAN_B = "https://shopee.com.br/product/111/333"
ML_PRODUTO = "https://meli.la/1abcdEF"
CAN_ML = "https://www.mercadolivre.com.br/p/MLB16016316"

PUB = {CUPONS: "https://s.shopee.com.br/3VltDjKe1w",
       PRODUTO: "https://s.shopee.com.br/7fcAqi9QZQ?lp=aff",
       SABOR_A: "https://s.shopee.com.br/pubA", SABOR_B: "https://s.shopee.com.br/pubB",
       ML_PRODUTO: "https://meli.la/PUBml"}
CANONICAS = {CUPONS: CAN_CUPONS, PRODUTO: CAN_PRODUTO, SABOR_A: CAN_A, SABOR_B: CAN_B,
             ML_PRODUTO: CAN_ML}

# Fada Promoções 16050 (15/12/2026 03:13 UTC), t.me/s público.
FADA_16050 = (
    "🔥 Controle para Xbox Sem Fio Preto + Cabo USB-C\n\n"
    "✅ R$ 284\n"
    "🎟 Resgate todos os cupons desta página:\n"
    f"{CUPONS}\n\n"
    f"{PRODUTO}\n\n"
    "anúncio")


def montar(md, links, mapa=None, rotulos=None):
    """O caminho da publicação, sem rede: limpeza, filtros e montagem, com
    os rótulos que a normalização derivaria das canônicas."""
    texto = filtrar(limpar_texto(md))
    mapa = {u: PUB.get(u, u) for u in links} if mapa is None else mapa
    texto = filtrar_blocos(texto, mapa, [])
    if rotulos is None:
        rotulos = derivar_rotulos_link_produto({u: CANONICAS[u] for u in links})
    norm = MensagemNormalizada(
        msg_id=1, chat="x", texto_limpo=texto, mapa=mapa, preservar=[],
        plat="shopee", sku="", tem_midia=False, media_obj=None,
        texto_analise=sem_marcacao(texto), rotulos_link_produto=rotulos)
    return montar_texto(norm)


def test_P01_derivacao_por_link(r):
    d = derivar_rotulos_link_produto(CANONICAS)
    r.check(d == {PRODUTO: ROTULO, SABOR_A: ROTULO, SABOR_B: ROTULO}, "P01.so_produto_shopee", d)
    r.check(derivar_rotulos_link_produto({}) == {}, "P01.vazio")
    r.check(derivar_rotulos_link_produto({"https://x.exemplo/a": "https://x.exemplo/a"}) == {},
            "P01.fora_das_plataformas")


def test_P02_real_16050_xbox(r):
    saida = montar(FADA_16050, [CUPONS, PRODUTO])
    esperado = ("🔥 Controle para Xbox Sem Fio Preto + Cabo USB-C\n\n"
                "💵 R$ 284\n"
                "🎟 Resgate todos os cupons desta página:\n"
                f"{PUB[CUPONS]}\n\n"
                f"{ROTULO}\n"
                f"{PUB[PRODUTO]}")
    r.check(saida == esperado, "P02.saida_exata", repr(saida))


def test_P03_formatos_das_fontes(r):
    cab = "🔥 Coleira e Guia para Cachorros Grandes\n\n💵 R$ 18\n"
    cup = f"🎟 Resgate todos os cupons desta página:\n{PUB[CUPONS]}\n\n"
    fim = f"{ROTULO}\n{PUB[PRODUTO]}"
    casos = {
        "link_produto_promotom": f"Coleira e Guia para Cachorros Grandes\n\nR$ 18\n\n"
                                 f"-Resgate todos os cupons desta página:\n{CUPONS}\n\n"
                                 f"-Link produto:\n{PRODUTO}\n\n-Anúncio",
        "na_mesma_linha": f"Coleira e Guia para Cachorros Grandes\n\nR$ 18\n\n"
                          f"-Resgate todos os cupons desta página:\n{CUPONS}\n\n"
                          f"-Link produto: {PRODUTO}\n\n-Anúncio",
        "nome_controle": f"🔥 Coleira e Guia para Cachorros Grandes\n\n✅ R$ 18\n"
                         f"🎟 Resgate todos os cupons desta página:\n{CUPONS}\n\n"
                         f"Controle :\n{PRODUTO}",
        "nome_coleira": f"🔥 Coleira e Guia para Cachorros Grandes\n\n✅ R$ 18\n"
                        f"🎟 Resgate todos os cupons desta página:\n{CUPONS}\n\n"
                        f"Coleira:\n{PRODUTO}",
        "nome_smart": f"🔥 Coleira e Guia para Cachorros Grandes\n\n✅ R$ 18\n"
                      f"🎟 Resgate todos os cupons desta página:\n{CUPONS}\n\n"
                      f"Smart :\n{PRODUTO}",
        "sacola_da_fonte": f"🔥 Coleira e Guia para Cachorros Grandes\n\n✅ R$ 18\n"
                           f"🎟 Resgate todos os cupons desta página:\n{CUPONS}\n\n"
                           f"🛍 Link produto:\n{PRODUTO}",
        "setinha_sem_dois_pontos": f"🔥 Coleira e Guia para Cachorros Grandes\n\n✅ R$ 18\n"
                                   f"🎟 Resgate todos os cupons desta página:\n{CUPONS}\n\n"
                                   f"Link do produto ⬇️\n{PRODUTO}",
        "corrente_compre_aqui": f"🔥 Coleira e Guia para Cachorros Grandes\n\n✅ R$ 18\n"
                                f"🎟 Resgate todos os cupons desta página:\n{CUPONS}\n\n"
                                f"🔗 Compre aqui:\n{PRODUTO}",
        "veja_aqui_sem_dois_pontos": f"🔥 Coleira e Guia para Cachorros Grandes\n\n✅ R$ 18\n"
                                     f"🎟 Resgate todos os cupons desta página:\n{CUPONS}\n\n"
                                     f"👉 Veja aqui\n{PRODUTO}",
    }
    for nome, md in casos.items():
        saida = montar(md, [CUPONS, PRODUTO])
        r.check(saida.startswith("🔥 Coleira e Guia para Cachorros Grandes\n\n💵 R$ 18\n")
                and saida.endswith(cup + fim)
                and not any(x in saida for x in ("🛍", "Controle", "Coleira:", "Smart")),
                f"P03.{nome}", repr(saida))
    # colado no preço: o rótulo abre um bloco próprio
    saida = montar(f"🔥 Coleira e Guia para Cachorros Grandes\n\n✅ R$ 18\n{PRODUTO}", [PRODUTO])
    r.check(saida == cab + "\n" + fim, "P03.colado_no_preco", repr(saida))
    # embaixo da descrição do item com preço (Fumotom 58970): a linha fica
    md = ("Placa de Vídeo Husky Alpha Rx 580 Amd 8Gb Gddr5 256-bit\n\nR$ 720\n\n"
          f"-Resgate todos os cupons desta página:\n{CUPONS}\n\n"
          "-1 ano de garantia, vendido por Kabum oficial na Shopee = R$ 720\n"
          f"{PRODUTO}\n\n-Anúncio")
    saida = montar(md, [CUPONS, PRODUTO])
    r.check(saida.endswith("🔹 1 ano de garantia, vendido por Kabum oficial na Shopee = R$ 720\n\n"
                           + fim), "P03.descricao_com_preco_fica", repr(saida))
    # o link do produto em NEGRITO, sozinho na linha (a fonte formatou)
    md = (f"🔥 Controle para Xbox\n\n✅ R$ 284\n🎟 Resgate todos os cupons desta página:\n"
          f"{CUPONS}\n\n**{PRODUTO}**")
    saida = montar(md, [CUPONS, PRODUTO])
    r.check(saida.endswith(f"{PUB[CUPONS]}\n\n{ROTULO}\n{PUB[PRODUTO]}"), "P03.link_em_negrito",
            repr(saida))
    # colado no título
    saida = montar(f"🔥 Coleira e Guia para Cachorros Grandes\n{PRODUTO}", [PRODUTO])
    r.check(saida == f"🔥 Coleira e Guia para Cachorros Grandes\n\n{fim}", "P03.colado_no_titulo",
            repr(saida))


def test_P04_nada_muda(r):
    # dois links de produto (sabores): o nome de cada um fica
    md = (f"🔥 Energético Monster 473ml\n\n✅ R$ 9\n\n-Khaotic\n{SABOR_A}\n\n"
          f"-Pacific Punch\n{SABOR_B}")
    saida = montar(md, [SABOR_A, SABOR_B])
    r.check("Khaotic" in saida and "Pacific Punch" in saida and ROTULO not in saida,
            "P04.dois_produtos", repr(saida))
    # produto de OUTRA plataforma: o rótulo da fonte fica como está — a
    # setinha é a da paleta, a mesma em toda loja (test_visual_padrao 23)
    md = f"🔥 Raquete X\n\n✅ R$ 271\n\n-Link produto:\n{ML_PRODUTO}"
    saida = montar(md, [ML_PRODUTO])
    r.check(saida == f"🔥 Raquete X\n\n💵 R$ 271\n\n⬇️ Link produto:\n{PUB[ML_PRODUTO]}",
            "P04.mercado_livre", repr(saida))
    # …e, sem rótulo na fonte, a montagem não inventa um fora da Shopee
    md = f"🔥 Raquete X\n\n✅ R$ 271\n{ML_PRODUTO}"
    saida = montar(md, [ML_PRODUTO])
    r.check(saida == f"🔥 Raquete X\n\n💵 R$ 271\n{PUB[ML_PRODUTO]}" and "Link produto" not in saida,
            "P04.mercado_livre_sem_rotulo", repr(saida))
    # rótulo com informação logo acima: o link é dele
    md = (f"🔥 Smart TV 50\" Philco QLED\n\n✅ R$ 1517\n"
          f"🎟 Resgate cupom R$ 90 OFF aqui:\n{PRODUTO}")
    saida = montar(md, [PRODUTO])
    r.check("R$ 90 OFF" in saida and ROTULO not in saida, "P04.rotulo_com_cupom", repr(saida))
    # cupom e link na mesma linha
    md = f"🔥 Smart TV 50\" Philco QLED\n\n✅ R$ 1517\n🎟 Resgate cupom R$ 100 OFF aqui: {PRODUTO}"
    saida = montar(md, [PRODUTO])
    r.check("R$ 100 OFF aqui: " + PUB[PRODUTO] in saida and ROTULO not in saida,
            "P04.cupom_na_mesma_linha", repr(saida))
    # rótulo com informação, sem cupom nem preço: frase longa e aviso (o link é dele)
    for nome, linha in (("frase_longa", "Compre 2 unidades e o preço cai pra:"),
                        ("aviso_vip", "Válido para Shopee VIP, assine 30 dias grátis:"),
                        ("resgate_curto", "✅ Resgate aqui:"),
                        ("carrinho_curto", "🛒 Carrinho:")):
        md = f"🔥 Coleira\n\n✅ R$ 18\n\n{linha}\n{PRODUTO}"
        saida = montar(md, [PRODUTO])
        r.check(linha in saida and ROTULO not in saida, f"P04.rotulo_com_informacao.{nome}",
                repr(saida))
    # papel LINK com INFORMAÇÃO — a frase com "link do produto"/"veja aqui",
    # ou a linha que a fonte marcou com 🔗, 🛍 ou ⬇️: não é rótulo puro, a
    # linha fica e o link é dela (antes, virava "⬇️ Link produto:")
    for nome, linha, fica in (
            ("veja_aqui_o_video", "Veja aqui o vídeo do produto funcionando:",
             "⬇️ Veja aqui o vídeo do produto funcionando:"),
            ("frase_com_link_do_produto",
             "Clique no link do produto e garanta o seu antes que acabe:",
             "⬇️ Clique no link do produto e garanta o seu antes que acabe:"),
            ("corrente", "🔗 Oferta relâmpago", "⬇️ Oferta relâmpago"),
            ("sacola", "🛍 Oferta relâmpago", "⬇️ Oferta relâmpago"),
            ("setinha", "⬇️ Oferta relâmpago", "⬇️ Oferta relâmpago")):
        md = f"🔥 Coleira\n\n✅ R$ 18\n\n{linha}\n{PRODUTO}"
        saida = montar(md, [PRODUTO])
        r.check(saida == f"🔥 Coleira\n\n💵 R$ 18\n\n{fica}\n{PUB[PRODUTO]}",
                f"P04.link_com_informacao.{nome}", repr(saida))
    # a setinha no FIM não declara papel (I-P9: só o emoji que abre a linha):
    # a linha é conteúdo, fica, e o rótulo abre o bloco do link
    saida = montar(f"🔥 Coleira\n\n✅ R$ 18\n\nOferta relâmpago ⬇️\n{PRODUTO}", [PRODUTO])
    r.check(saida == f"🔥 Coleira\n\n💵 R$ 18\n\nOferta relâmpago\n\n{ROTULO}\n{PUB[PRODUTO]}",
            "P04.link_com_informacao.setinha_no_fim", repr(saida))
    # só a página de cupons (nenhum produto)
    md = f"🚨 CUPOM SHOPEE\n\n🎟 R$15 OFF em R$75: PR3S3NT3\n\n✅ Resgate aqui:\n{CUPONS}"
    saida = montar(md, [CUPONS])
    r.check(ROTULO not in saida, "P04.sem_produto", repr(saida))
    # sem rótulo declarado (o fato vazio): a saída de antes
    saida = montar(FADA_16050, [CUPONS, PRODUTO], rotulos={})
    r.check(saida.endswith(f"{PUB[CUPONS]}\n\n{PUB[PRODUTO]}") and ROTULO not in saida,
            "P04.sem_rotulo_a_saida_de_antes", repr(saida))


def test_P05_idempotente(r):
    for nome, md, links in (
            ("real_16050", FADA_16050, [CUPONS, PRODUTO]),
            ("na_mesma_linha", f"🔥 Coleira\n\n✅ R$ 18\n\n-Link produto: {PRODUTO}", [PRODUTO]),
            ("marcada_pela_fonte", f"🔥 Coleira\n\n✅ R$ 18\n\n🔗 Oferta relâmpago\n{PRODUTO}",
             [PRODUTO])):
        saida = montar(md, links)
        ident = {PUB[u]: PUB[u] for u in links}
        rot = {PUB[u]: v for u, v in derivar_rotulos_link_produto(
            {u: CANONICAS[u] for u in links}).items()}
        r.check(montar(saida, list(ident), mapa=ident, rotulos=rot) == saida,
                f"P05.{nome}", repr(saida))


def test_P06_so_a_shopee_declara(r):
    declaram = {}
    for ident in registry.plataformas_registradas():
        rot = getattr(registry.acessar(ident), "rotulo_link_produto", None)
        if rot:
            declaram[ident] = rot
    r.check(declaram == {"shopee": ROTULO}, "P06.so_shopee", declaram)


def test_P07_caminho_completo_pela_normalizacao(r):
    import asyncio
    from pipeline import normalizacao
    from pipeline.ingestao import MensagemBruta

    async def resolvedor(converter, msg_id=0, texto=""):
        mapa = {u: PUB[u] for u in converter}
        return mapa, {u: CANONICAS[u] for u in converter}, ["shopee"] * len(mapa)

    real = normalizacao.resolver_e_afiliar
    normalizacao.resolver_e_afiliar = resolvedor
    try:
        norm = asyncio.run(normalizacao.normalizar(MensagemBruta(
            msg_id=16050, chat="-1002389711530", texto=FADA_16050, links=[CUPONS, PRODUTO],
            tem_midia=False, media_obj=None, code_entities=[])))
    finally:
        normalizacao.resolver_e_afiliar = real
    r.check(norm is not None and norm.rotulos_link_produto == {PRODUTO: ROTULO},
            "P07.o_fato_chega", getattr(norm, "rotulos_link_produto", None))
    saida = montar_texto(norm) if norm else ""
    r.check(saida.endswith(f"{PUB[CUPONS]}\n\n{ROTULO}\n{PUB[PRODUTO]}"), "P07.saida",
            repr(saida))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "SHOPEE — o link do produto com o rótulo padrão"))
