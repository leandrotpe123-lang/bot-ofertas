"""
PADRÃO VISUAL — sem negrito, emoji da paleta, link colado (Samuel Felipe).

Decisão do dono (28/11/2026), medida sobre o corpus real dos 5 canais
monitorados (Promotom, Fumotom, Fada dos Cupons, Samuel Felipe, Fada
Promoções): o post sai SEM negrito, com o emoji da PALETA (o da fonte sai)
e com o link logo abaixo da linha a que pertence — sem colar o link do
PRODUTO embaixo do link de RESGATE (Fada Promoções, Shopee).

O que este arquivo prova:
  · PARTE 1 — utils.marcacao.sem_estilo: tira o negrito/itálico da fonte
    e nunca toca código (crase), URL nem destino de link.
  · PARTE 2 — pipeline.papel: âncoras novas e os casos que NÃO podem
    virar falso positivo.
  · PARTE 3 — saídas exatas dos formatos que governam o visual.
  · PARTE 4 — 136 posts reais (tests/dados/visual_posts_reais.json) contra
    a saída de PRODUÇÃO de antes da mudança: só o visual muda — mesmas
    crases, mesmos links na mesma ordem, mesmo conteúdo.
  · PARTE 5 — retenção de cupons: marca sem negrito e post antigo (com
    negrito) continua reconhecido.
  · PARTE 6 — o parser REAL da Telethon (parse_mode="md"): nenhum negrito,
    cupom sempre em código.
  · PARTE 7 — link que a FONTE formatou ("**https://x**", itálico, tachado,
    "**https**://x"): do `message.text` até o afiliado — o resolvedor recebe
    a URL real e o post sai com o link convertido (revisão do MR !21).

    python tests/test_visual_padrao.py
"""
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
# Telethon REAL antes do harness (o stub só entra se ainda não houver).
from telethon.extensions import markdown                        # noqa: E402
from telethon.helpers import add_surrogate, del_surrogate       # noqa: E402
from telethon.tl.types import (MessageEntityBold,               # noqa: E402
                               MessageEntityCode,
                               MessageEntityItalic)
from telethon.tl.types import (MessageEntityStrike,             # noqa: E402
                               MessageEntityUrl)
from _harness_e5 import preparar, rodar  # noqa: E402

preparar()

import asyncio                                                  # noqa: E402
import types                                                    # noqa: E402

try:
    import yarl  # noqa: F401
except ImportError:
    _yarl = types.ModuleType("yarl")

    class _URL(str):
        def __new__(cls, valor="", **_kw):
            return str.__new__(cls, valor)
    _yarl.URL = _URL
    sys.modules["yarl"] = _yarl

import plataformas                                              # noqa: E402
from pipeline import normalizacao                               # noqa: E402
from pipeline import papel                                      # noqa: E402
from pipeline.filtros_estrutura import urls_do_bloco            # noqa: E402
from pipeline.ingestao import MensagemBruta, links_de, texto_de  # noqa: E402

plataformas.inicializar()
from pipeline import retencao_cupons                            # noqa: E402
from pipeline.filtros import filtrar, filtrar_blocos            # noqa: E402
from pipeline.montagem_texto import (_separar_emoji_origem,     # noqa: E402
                                     montar_texto)
from pipeline.normalizacao import (MensagemNormalizada,         # noqa: E402
                                   _cupons_no_texto)
from pipeline.normalizacao_texto import limpar_texto, sem_marcacao  # noqa: E402
from utils.cupom import extrair_todos_cupons                    # noqa: E402
from utils.marcacao import sem_estilo                           # noqa: E402

DADOS = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                     "dados", "visual_posts_reais.json")
_RE_URL = re.compile(r'https?://[^\s\)\]>,"\'<​‌‍⁠]+')
PALETA = ("🔥", "💵", "🎟", "✅", "💳", "⬇️", "🔹", "🛒", "🚚", "⚠️")


def montar(md, codigos=(), mapa=None):
    """O caminho da publicação, sem rede: limpeza, filtros, cupons (só da
    crase da fonte) e montagem. `mapa` None = cada link converte nele
    mesmo."""
    texto = filtrar(limpar_texto(md))
    links = [u.strip().rstrip('.,;)>]}!?') for u in _RE_URL.findall(md)]
    if mapa is None:
        mapa = {u: u for u in links}
    texto = filtrar_blocos(texto, mapa, [])
    cupons = _cupons_no_texto(extrair_todos_cupons(texto, list(codigos)), texto)
    norm = MensagemNormalizada(
        msg_id=1, chat="x", texto_limpo=texto, mapa=mapa, preservar=[],
        plat="", sku="", tem_midia=False, media_obj=None, cupons=cupons,
        texto_analise=sem_marcacao(texto))
    return montar_texto(norm), cupons


def remontar(texto, cupons):
    norm = MensagemNormalizada(
        msg_id=1, chat="x", texto_limpo=texto, mapa={}, preservar=[],
        plat="", sku="", tem_midia=False, media_obj=None, cupons=list(cupons),
        texto_analise=sem_marcacao(texto))
    return montar_texto(norm)


def telegram(texto):
    """O que o Telegram recebe: texto final + entidades (parser real)."""
    final, ents = markdown.parse(texto)
    sur = add_surrogate(final)
    pega = lambda e: del_surrogate(sur[e.offset:e.offset + e.length])  # noqa: E731
    return final, ents, pega


def conteudo(texto):
    """As linhas de CONTEÚDO: sem estilo, sem emoji de início/fim, sem traço."""
    out = []
    for linha in sem_marcacao(texto).replace("**", "").split("\n"):
        linha, _ = _separar_emoji_origem(linha.strip())
        linha = re.sub(r'^[\-–—•·]\s*', '', linha).strip()
        if linha:
            out.append(linha)
    return out


# ══════════════════════════════════════════════════════════════════
# PARTE 1 — sem_estilo
# ══════════════════════════════════════════════════════════════════
def test_01_sem_estilo_tira_negrito_e_preserva_codigo_e_url(r):
    casos = {
        "negrito_em_pedacos":
            ("🎟 **15% OFF** acima de **R$ 159**: `ENTREGAS__FULL`",
             "🎟 15% OFF acima de R$ 159: `ENTREGAS__FULL`"),
        "negrito_atravessa_linha":
            ("**🔥 Novos Cupons Shopee\n\n🎟 R$100 OFF em R$999**",
             "🔥 Novos Cupons Shopee\n\n🎟 R$100 OFF em R$999"),
        "url_com_sublinhado_duplo":
            ("Lista: https://x.com/a__b__c", "Lista: https://x.com/a__b__c"),
        "url_inteira_em_negrito": ("**https://meli.la/abc**", "https://meli.la/abc"),
        "negrito_dentro_da_url": ("**https**://meli.la/abc", "https://meli.la/abc"),
        "rotulo_de_link_markdown":
            ("[**Clique aqui**](https://x.com/a__b)", "[Clique aqui](https://x.com/a__b)"),
        "tachado_e_asterisco_ficam":
            ("Rede 3*2m ~~R$ 299~~ R$ 199", "Rede 3*2m ~~R$ 299~~ R$ 199"),
        "bloco_pre_intocado": ("```A**B```", "```A**B```"),
        "vazio": ("", ""),
    }
    for nome, (entrada, esperado) in casos.items():
        saida = sem_estilo(entrada)
        r.check(saida == esperado, f"01.{nome}", repr(saida))
        r.check(sem_estilo(saida) == saida, f"01.{nome}.idempotente")


# ══════════════════════════════════════════════════════════════════
# PARTE 2 — papel: âncoras novas e falsos positivos vetados
# ══════════════════════════════════════════════════════════════════
def test_02_papel_ancoras_novas(r):
    url = "https://loja.exemplo/1"
    casos = [
        ("-Somente no APP Magalu", "", "", False, papel.AVISO),
        ("Após entrar no link no APP, vá na guia \"Do Brasil\":", "", "", False, papel.AVISO),
        ("Tutorial:", "", "", False, papel.AVISO),
        ("-Válido para novas assinaturas", "", "", False, papel.AVISO),
        ("Resgate até às 23h59 e use após meia-noite", "", "", False, papel.AVISO),
        ("-Link carrinho:", "", "", False, papel.CARRINHO),
        ("Prepare seu carrinho:", "", "", False, papel.CARRINHO),
        ("-Link: " + url, "", "", False, papel.LINK),
        ("Preço: R$44,85 (R$1,02 / Tira)", "", "", False, papel.PRECO),
        ("R$ 1582 em 10x sem juros", "", "", False, papel.PRECO),
        ("10x sem juros", "", "", False, papel.PARCELA),
        ("FRETE SEM MÍNIMO: " + url, "", "", False, papel.FRETE),
        ("Monitor Lg 27\" Fhd = R$ 551 (PIX)", url, "", False, papel.VARIANTE),
        ("Cinza", url, "", True, papel.VARIANTE),
        # emoji da origem decide só quando o texto não decide (I-P9)
        ("Cinza: " + url, "", "🔹", False, papel.VARIANTE),
        ("`OFICIAIS2211` + Pix", "", "🎟", False, papel.CUPOM),
        ("Exclusivo para pagamentos com Mercado Pago", "", "ℹ️", False, papel.AVISO),
        ("Prepara:", "", "🛒", False, papel.CARRINHO),
    ]
    for linha, prox, emoji, lista, esperado in casos:
        p = papel.classificar(linha, eh_titulo=False, proxima_linha=prox,
                              emoji_origem=emoji, em_lista=lista)
        r.check(p == esperado, f"02.{linha[:30]}", f"{p!r} != {esperado!r}")


def test_03_papel_falsos_positivos_vetados(r):
    url = "https://loja.exemplo/1"
    casos = [
        # produto com a palavra "carrinho" não é rótulo de carrinho
        ("Carrinho de Bebê Galzerano - R$ 199", "", "", False, None),
        # benefício numa lista de cupons não é aviso
        ("Só no app: 10% off em Construção", "", "", False, None),
        # passo de tutorial é texto, mesmo com "Resgate" dentro
        ("4. Resgate o cupom", "", "", False, None),
        ("1. Entre no APP", url, "", False, None),
        # número que não é passo
        ("2 Pacotes de fralda", "", "", False, None),
        # rótulo curto SEM prova de lista não vira variante
        ("Cinza", url, "", False, None),
        ("-Ativo", "", "", True, None),
        # emoji da origem fora das famílias declaradas não decide
        ("Procure o banner aqui:", "", "👇", False, None),
        ("Ganhe 30 dias de Prime: " + url, "", "🎁", False, None),
        # âncoras antigas seguem iguais
        ("Resgate aqui:", "", "", False, papel.RESGATE),
        ("Resgate todos os cupons desta página:", "", "", False, papel.CUPOM),
        ("Resgate o cupom aqui:", "", "", False, papel.RESGATE),
    ]
    for linha, prox, emoji, lista, esperado in casos:
        p = papel.classificar(linha, eh_titulo=False, proxima_linha=prox,
                              emoji_origem=emoji, em_lista=lista)
        r.check(p == esperado, f"03.{linha[:30]}", f"{p!r} != {esperado!r}")


# ══════════════════════════════════════════════════════════════════
# PARTE 3 — saídas exatas
# ══════════════════════════════════════════════════════════════════
U1, U2, U3 = ("https://loja.exemplo/1", "https://loja.exemplo/2",
              "https://loja.exemplo/3")


def test_04_produto_link_colado_estilo_samuel(r):
    md = f"Raquete de Beach Tennis Acte Sports BT790\n\nR$ 271\n\n{U1}\n\n-Anúncio"
    saida, _ = montar(md)
    r.check(saida == f"🔥 Raquete de Beach Tennis Acte Sports BT790\n\n💵 R$ 271\n{U1}",
            "04.fumotom", repr(saida))


def test_05_fada_shopee_produto_nao_cola_no_resgate(r):
    # Fada Promoções: o link do produto vem sem rótulo, separado SÓ pela
    # linha em branco do link de resgate — ela não pode sumir.
    md = ("🔥 Panettone Lindt Gotas de Chocolate 400g\n\n✅ R$ 34\n"
          f"🎟 Resgate todos os cupons desta página:\n{U1}\n\n{U2}\n{U3}\n\nanúncio")
    saida, _ = montar(md)
    r.check(saida == ("🔥 Panettone Lindt Gotas de Chocolate 400g\n\n💵 R$ 34\n"
                      f"🎟 Resgate todos os cupons desta página:\n{U1}\n\n{U2}\n{U3}"),
            "05.resgate_com_rotulo", repr(saida))
    md = (f"🔥 Smart TV 50\" Philco QLED\n\n✅ R$ 1517\n"
          f"🎟 Resgate cupom R$ 100 OFF aqui: {U1}\n\n{U2}\n\nanúncio")
    saida, _ = montar(md)
    r.check(saida.endswith(f"aqui: {U1}\n\n{U2}"), "05.resgate_na_linha", repr(saida))
    # rótulo sem dois-pontos, link dele em outro bloco, e o do produto depois
    md = f"🔥 Produto X\n\n✅ R$ 10\n✅ Resgate aqui\n\n{U1}\n\n{U2}"
    saida, _ = montar(md)
    r.check(saida.endswith(f"✅ Resgate aqui\n{U1}\n\n{U2}"), "05.rotulo_sem_dois_pontos",
            repr(saida))


def test_06_cupom_ml_sem_negrito_com_crase(r):
    md = ("🔥 **Cupom Mercado Livre**\n\n🎟 **15% OFF** acima de **R$ 500**, "
          "**limite R$ 100**: `ELETRO2211`\n\n⭐️ **Válido na lista ↓ clique em "
          f"\"Mostrar mais\":**\n{U1}\n\nanúncio")
    saida, cupons = montar(md, ["ELETRO2211"])
    r.check(cupons == ["ELETRO2211"], "06.cupom", str(cupons))
    r.check(saida == ("🔥 Cupom Mercado Livre\n\n🎟 15% OFF acima de R$ 500, limite R$ 100: "
                      "`ELETRO2211`\n\n✅ Válido na lista ↓ clique em \"Mostrar mais\":\n" + U1),
            "06.samuel", repr(saida))


def test_07_titulo_da_fonte_em_negrito_que_atravessa_linhas(r):
    md = f"**🔥 Novos Cupons Shopee Tech\n\n🎟 R$100 OFF em R$999**\n{U1}"
    saida, _ = montar(md)
    r.check(saida == f"🔥 Novos Cupons Shopee Tech\n\n🎟 R$100 OFF em R$999\n{U1}",
            "07.fada_cupons", repr(saida))


def test_08_gatilho_e_titulo(r):
    # linha de urgência acima do título já marcado: fica texto, e o título
    # (a linha seguinte) recebe o 🔥
    md = f"-PREÇÃO, ainda tem!\n🔥 Fone Bluetooth JBL\n\n✅ R$ 99\n{U1}"
    saida, _ = montar(md)
    r.check(saida == f"-PREÇÃO, ainda tem!\n🔥 Fone Bluetooth JBL\n\n💵 R$ 99\n{U1}",
            "08.gatilho", repr(saida))
    # título SEM emoji e a linha seguinte é o preço (com emoji): não é gatilho
    md = f"Fone Bluetooth JBL\n\n💵 R$ 99\n{U1}"
    saida, _ = montar(md)
    r.check(saida == f"🔥 Fone Bluetooth JBL\n\n💵 R$ 99\n{U1}", "08.titulo_sem_emoji",
            repr(saida))


def test_09_emoji_da_fonte_trocado_pela_paleta(r):
    md = (f"🚨 CUPOM SHOPEE 🚨\n\n🎟 R$50 OFF em R$249: `BFSHOPEE50`\n\n"
          f"✅ Resgate aqui:\n{U1}\n\n🛒 Carrinho: {U2}")
    saida, _ = montar(md, ["BFSHOPEE50"])
    r.check(saida == (f"🔥 CUPOM SHOPEE\n\n🎟 R$50 OFF em R$249: `BFSHOPEE50`\n\n"
                      f"✅ Resgate aqui:\n{U1}\n\n🛒 Carrinho: {U2}"), "09.shopee", repr(saida))
    md = f"🔥🔥🔥\nProduto Y\n\n💰 R$ 10\n{U1}"
    saida, _ = montar(md)
    r.check("🔥🔥" not in saida and "💰" not in saida, "09.decoracao_sai", repr(saida))


def test_10_lista_de_produtos_toda_com_o_mesmo_marcador(r):
    md = (f"Ofertas Amazon com cupom: `20BF26PRIME`\n\n"
          f"🔹 Panela Midea 6L 127V = R$ 287 (PIX)\n{U1}\n\n"
          f"-Monitor Lg 27\" Fhd 300Hz Ips = R$ 1036 (PIX)\n{U2}")
    saida, _ = montar(md, ["20BF26PRIME"])
    r.check("🔹 Panela" in saida and "🔹 Monitor" in saida and "-Monitor" not in saida,
            "10.mistura_some", repr(saida))
    md = f"🔥 Controle DualSense\n\n💵 R$ 378\n\nCinza\n{U1}\n\nAmarelo\n{U2}"
    saida, _ = montar(md)
    r.check("🔹 Cinza\n" + U1 in saida and "🔹 Amarelo\n" + U2 in saida,
            "10.cores", repr(saida))


def test_11_tutorial_passos_iguais(r):
    md = ("**🔥 Cupom 20% OFF Mercado Livre **\n\n⏰ Resgate até às 23h59 e use após "
          f"meia-noite\n\n**🚨🚨 Tutorial:**\n1. Entre no APP 👇\n{U1}\n"
          "2. Clique em “Mais” no rodapé do app\n4. Resgate o cupom")
    saida, _ = montar(md)
    r.check(saida == ("🔥 Cupom 20% OFF Mercado Livre\n\n⚠️ Resgate até às 23h59 e use "
                      f"após meia-noite\n\n⚠️ Tutorial:\n1. Entre no APP\n{U1}\n"
                      "2. Clique em “Mais” no rodapé do app\n4. Resgate o cupom"),
            "11.tutorial", repr(saida))


def test_12_conteudo_que_nao_e_decoracao_fica(r):
    md = (f"🔥 Fone 1️⃣ geração\n\nR$ 279\n⚠️ Vá na guia \"🇧🇷 Do Brasil\"\n"
          f"Philco® Smart™ 50\"\n{U1}")
    saida, _ = montar(md)
    for trecho in ("1️⃣", "R$ 279", "🇧🇷 Do Brasil", "Philco® Smart™ 50\""):
        r.check(trecho in saida, f"12.{trecho}", repr(saida))


# ══════════════════════════════════════════════════════════════════
# PARTE 4 — corpus real contra a produção de antes
# ══════════════════════════════════════════════════════════════════
def test_13_corpus_real_so_o_visual_muda(r):
    casos = json.load(open(DADOS, encoding="utf-8"))["casos"]
    r.check(len(casos) >= 130, "13.tamanho_do_corpus", str(len(casos)))
    for c in casos:
        nome = c["post"]
        saida, cupons = montar(c["md"], c["codes"])
        antes = c["saida_producao"]
        f_novo, e_novo, pega_novo = telegram(saida)
        f_antes, e_antes, pega_antes = telegram(antes)
        cods = lambda es, pg: sorted(pg(e).strip() for e in es  # noqa: E731
                                     if isinstance(e, MessageEntityCode))
        # cupom: toda crase de antes continua, e todo cupom sai em crase
        r.check(cods(e_novo, pega_novo) == cods(e_antes, pega_antes),
                f"13.{nome}.crases", f"{cods(e_novo, pega_novo)} != {cods(e_antes, pega_antes)}")
        r.check(all(k in [x.upper() for x in cods(e_novo, pega_novo)] for k in cupons),
                f"13.{nome}.cupom_em_crase")
        # links: os mesmos, na mesma ordem
        r.check(_RE_URL.findall(f_novo) == _RE_URL.findall(f_antes), f"13.{nome}.links")
        # conteúdo: o mesmo (muda só emoji, traço, negrito e linha em branco)
        r.check(conteudo(saida) == conteudo(antes), f"13.{nome}.conteudo",
                f"{conteudo(saida)} != {conteudo(antes)}")
        # sem negrito e sem delimitador sobrando
        r.check(not any(isinstance(e, (MessageEntityBold, MessageEntityItalic))
                        for e in e_novo), f"13.{nome}.sem_negrito")
        sem_url = _RE_URL.sub("", f_novo)
        r.check("**" not in sem_url and "__" not in sem_url, f"13.{nome}.sem_delimitador")
        # emoji no início de linha: só da paleta
        for linha in f_novo.split("\n"):
            linha = linha.strip()
            _, emoji = _separar_emoji_origem(linha)
            if emoji and not _RE_URL.match(linha):
                r.check(linha.startswith(PALETA), f"13.{nome}.emoji_da_paleta", linha[:50])
        # link de rótulo nunca recebe, colado, um link que antes vinha separado
        ls = saida.split("\n")
        for i in range(1, len(ls)):
            if _RE_URL.fullmatch(ls[i]) and _RE_URL.fullmatch(ls[i - 1]):
                dono = next((x for x in reversed(ls[:i - 1])
                             if x.strip() and not _RE_URL.fullmatch(x)), "")
                rotulo = dono.rstrip().endswith(":") or dono.startswith(
                    ("✅", "🛒", "⬇️", "🔹", "⚠️"))
                r.check(not rotulo or f"{ls[i - 1]}\n{ls[i]}" in antes,
                        f"13.{nome}.link_colado_em_rotulo", f"{ls[i - 1]} / {ls[i]}")
        # idempotência: montar de novo o texto montado não muda nada
        r.check(remontar(saida, cupons) == saida, f"13.{nome}.idempotente")
        # tamanho: nunca passa do limite que a produção já respeitava
        r.check(len(add_surrogate(f_novo)) <= max(1024, len(add_surrogate(f_antes))),
                f"13.{nome}.tamanho")


def test_14_corpus_real_estilo_samuel(r):
    """Link logo abaixo do texto: a linha em branco antes de um link só
    fica onde colar mudaria de quem ele parece ser."""
    casos = json.load(open(DADOS, encoding="utf-8"))["casos"]
    antes = depois = 0
    for c in casos:
        saida, _ = montar(c["md"], c["codes"])
        if re.search(r"\n\n" + _RE_URL.pattern, c["saida_producao"]):
            antes += 1
        for m in re.finditer(r"\n\n(" + _RE_URL.pattern + ")", saida):
            depois += 1
            bloco = saida[:m.start()].split("\n\n")[-1].split("\n")
            ult = bloco[-1]
            so_titulo = saida[:m.start()].count("\n\n") == 0 and len(bloco) == 1
            link_na_linha = bool(_RE_URL.search(ult)) and not _RE_URL.fullmatch(ult)
            dono = next((x for x in reversed(bloco) if not _RE_URL.fullmatch(x)), "")
            de_rotulo = bool(_RE_URL.fullmatch(ult)) and (
                dono.rstrip().endswith(":") or dono.startswith(("✅", "🛒", "⬇️", "🔹", "⚠️")))
            r.check(so_titulo or link_na_linha or de_rotulo,
                    f"14.{c['post']}.linha_em_branco_sem_motivo", repr(saida[:200]))
    r.check(depois < antes, "14.menos_espaco_que_antes", f"{depois} >= {antes}")


def test_17_corpus_real_sistema_le_o_post_como_texto_limpo(r):
    """O post publicado é RELIDO pela família (perfil de lançamento, janela
    de benefício). Na produção de antes, o negrito picotado da fonte
    ("**R$100 OFF** acima de **R$799**") escondia o cupom dessa leitura
    (Fada dos Cupons 18765: o R$100/799 sumia; 18577 virava "400?r$2699").
    Sem negrito, o post é lido exatamente como o texto limpo."""
    from pipeline import assunto_oferta, cupom_lancamento
    casos = json.load(open(DADOS, encoding="utf-8"))["casos"]
    corrigidos = 0
    for c in casos:
        saida, _ = montar(c["md"], c["codes"])
        limpo = sem_marcacao(c["saida_producao"]).replace("**", "")
        for plat in ("mercadolivre", "shopee", "amazon", ""):
            novo = cupom_lancamento.perfil(saida, plat)
            r.check(novo == cupom_lancamento.perfil(limpo, plat),
                    f"17.{c['post']}.perfil.{plat or 'sem_plat'}", str(novo))
            if novo != cupom_lancamento.perfil(c["saida_producao"], plat):
                corrigidos += 1
        r.check(assunto_oferta.leitura_completa(saida) == assunto_oferta.leitura_completa(limpo),
                f"17.{c['post']}.leitura_completa")
    r.check(corrigidos > 0, "17.havia_leitura_errada_na_producao", str(corrigidos))


# ══════════════════════════════════════════════════════════════════
# PARTE 5 — retenção de cupons
# ══════════════════════════════════════════════════════════════════
def test_15_retencao_marca_sem_negrito_e_post_antigo_reconhecido(r):
    base = "🔥 Cupons Mercado Livre\n\n🎟 15% OFF acima de R$ 249: `CASA2211`\n✅ Lista: " + U1
    publicado = ("🔥 Cupons Mercado Livre\n\n🎟 10% OFF acima de R$ 89: `OFICIAIS2211`\n"
                 f"✅ Resgate aqui:\n{U2}")
    ret = retencao_cupons.reter(base, publicado, ["mercadolivre|cup|OFICIAIS2211"],
                                limite=4096)
    r.check(ret is not None, "15.reteve")
    if ret is not None:
        r.check("**" not in ret.texto, "15.marca_sem_negrito", repr(ret.texto))
        r.check(retencao_cupons.MARCA in ret.texto and "OFICIAIS2211" in ret.texto,
                "15.bloco_retido", repr(ret.texto))
    # post publicado ANTES da mudança (marca em negrito) continua reconhecido
    antigo = (f"{base}\n\n**{retencao_cupons.MARCA}**\n"
              f"**🎟 10% OFF acima de R$ 89:** `OFICIAIS2211`\n**📌 Resgate aqui:**\n{U2}")
    ret = retencao_cupons.manter(base, antigo, ["mercadolivre|cup|CASA2211"],
                                 ["mercadolivre|cup|CASA2211", "mercadolivre|cup|OFICIAIS2211"],
                                 limite=4096)
    r.check(ret is not None and "OFICIAIS2211" in ret.texto, "15.post_antigo",
            repr(ret.texto if ret else None))


# ══════════════════════════════════════════════════════════════════
# PARTE 7 — link formatado pela fonte: caminho completo até o afiliado
# ══════════════════════════════════════════════════════════════════
# Revisão independente do MR !21: quando a FONTE formata o link, o
# `message.text` do Telethon traz o delimitador colado na URL
# ("**https://x**"), e o resolvedor de afiliado recebia "https://x**" —
# nada convertia e o post era descartado (na main e nesta branch, antes
# da correção). Caso real: Samuel 128918, "👉 **Lista: ****https**://…".
ORIG_A, ORIG_B = "https://meli.la/abc", "https://meli.la/xyz"
AFF_A, AFF_B = "https://meli.la/AFILIADO_A", "https://meli.la/AFILIADO_B"


def _ln(s):
    return len(s.encode("utf-16-le")) // 2


def _off(texto, sub):
    return _ln(texto[:texto.index(sub)])


def _caminho_completo(raw, entidades):
    """message.text (unparse REAL) → texto_de → links_de → normalizar()
    com resolvedor que só conhece a URL REAL → montar_texto. Devolve o
    que o resolvedor recebeu, a normalizada e o texto publicado."""
    message = types.SimpleNamespace(text=markdown.unparse(raw, entidades),
                                    message=raw, raw_text=raw)
    texto = texto_de(message)
    recebeu = []

    async def resolvedor(converter, msg_id=0, texto=""):
        recebeu.extend(converter)
        mapa = {u: {ORIG_A: AFF_A, ORIG_B: AFF_B}[u]
                for u in converter if u in (ORIG_A, ORIG_B)}
        return mapa, dict(mapa), ["mercadolivre"] * len(mapa)

    real = normalizacao.resolver_e_afiliar
    normalizacao.resolver_e_afiliar = resolvedor
    try:
        norm = asyncio.run(normalizacao.normalizar(MensagemBruta(
            msg_id=128918, chat="-1001768101197", texto=texto,
            links=links_de(texto), tem_midia=False, media_obj=None,
            code_entities=["CASA2211"])))
    finally:
        normalizacao.resolver_e_afiliar = real
    return texto, recebeu, norm, (montar_texto(norm) if norm else None)


def test_18_link_formatado_pela_fonte_chega_ao_afiliado(r):
    raw = (f"🔥 Cupons Mercado Livre\n\n🎟 15% OFF acima de R$ 249: CASA2211\n"
           f"👉 Lista: {ORIG_A}\n\n🛒 Carrinho: {ORIG_B}")
    ia, ib, ic = _off(raw, ORIG_A), _off(raw, ORIG_B), _off(raw, "CASA2211")
    il = _off(raw, "Lista")
    base = [MessageEntityCode(ic, 8), MessageEntityUrl(ia, _ln(ORIG_A)),
            MessageEntityUrl(ib, _ln(ORIG_B))]
    casos = {
        "negrito_na_url": [MessageEntityBold(ia, _ln(ORIG_A))],
        "italico_na_url": [MessageEntityItalic(ia, _ln(ORIG_A))],
        "tachado_na_url": [MessageEntityStrike(ia, _ln(ORIG_A))],
        "negrito_rotulo_e_url": [MessageEntityBold(il, _ln("Lista: " + ORIG_A))],
        "negrito_so_no_esquema": [MessageEntityBold(ia, 5)],  # Samuel 128918
        "as_duas_urls_formatadas": [MessageEntityBold(ia, _ln(ORIG_A)),
                                    MessageEntityItalic(ib, _ln(ORIG_B))],
        "sem_formatacao": [],
    }
    for nome, extra in casos.items():
        texto, recebeu, norm, saida = _caminho_completo(raw, base + extra)
        r.check(links_de(texto) == [ORIG_A, ORIG_B], f"18.{nome}.ingestao",
                f"{links_de(texto)} <- {texto!r}")
        r.check(recebeu == [ORIG_A, ORIG_B], f"18.{nome}.resolvedor_recebeu_url_real",
                str(recebeu))
        r.check(norm is not None, f"18.{nome}.publica")
        if norm is None:
            continue
        r.check(sorted(norm.mapa) == sorted([ORIG_A, ORIG_B]), f"18.{nome}.mapa",
                str(norm.mapa))
        r.check(norm.cupons == ["CASA2211"], f"18.{nome}.cupom", str(norm.cupons))
        final, ents, pega = telegram(saida)
        r.check(_RE_URL.findall(final) == [AFF_A, AFF_B], f"18.{nome}.afiliado_na_ordem",
                repr(final))
        r.check(ORIG_A not in final and ORIG_B not in final,
                f"18.{nome}.sem_link_da_fonte", repr(final))
        r.check(not any(x in final for x in ("**", "__", "\\")),
                f"18.{nome}.sem_delimitador", repr(final))
        r.check([pega(e) for e in ents if isinstance(e, MessageEntityCode)] == ["CASA2211"],
                f"18.{nome}.cupom_em_codigo")
        r.check(not any(isinstance(e, (MessageEntityBold, MessageEntityItalic)) for e in ents),
                f"18.{nome}.sem_negrito")
        tachados = [pega(e) for e in ents if isinstance(e, MessageEntityStrike)]
        r.check(tachados == ([AFF_A] if nome == "tachado_na_url" else []),
                f"18.{nome}.tachado_da_fonte_no_link_convertido", str(tachados))


def test_19_extracao_de_url_nao_muda_o_resto(r):
    """Só o delimitador COLADO sai; o resto da extração é o de sempre — e
    as três pontas (ingestão, filtro de blocos, montagem) veem a MESMA URL."""
    casos = {
        "sublinhado_no_meio": ("veja https://x.com/a__b__c ok", ["https://x.com/a__b__c"]),
        "pontuacao_final": ("Link: https://x.com/a.", ["https://x.com/a"]),
        "pontuacao_depois_do_negrito": ("**https://x.com/a**.", ["https://x.com/a"]),
        "entre_parenteses": ("(https://x.com/a)", ["https://x.com/a"]),
        "link_markdown": ("[Clique](https://x.com/a)", ["https://x.com/a"]),
        "duas_urls": ("**https://x.com/a** e __https://x.com/b__", ["https://x.com/a",
                                                                     "https://x.com/b"]),
        "asterisco_simples_fica": ("https://x.com/a*b", ["https://x.com/a*b"]),
    }
    from pipeline.filtros_bloco import _norm_url
    for nome, (texto, esperado) in casos.items():
        r.check(links_de(texto) == esperado, f"19.{nome}.ingestao", str(links_de(texto)))
        # o filtro de blocos compara com o mapa por _norm_url: é por ela que
        # as duas pontas precisam ver a MESMA URL
        bloco = [_norm_url(u) for u in urls_do_bloco(texto)]
        r.check(bloco == [_norm_url(u) for u in esperado], f"19.{nome}.filtro_de_blocos",
                str(urls_do_bloco(texto)))
    # montagem: a URL do mapa é encontrada com o delimitador colado
    mapa = {"https://x.com/a": "https://aff/1"}
    for nome, linha in (("negrito", "**https://x.com/a**"), ("italico", "__https://x.com/a__"),
                        ("esquema", "**https**://x.com/a")):
        saida = remontar_com_mapa(f"🔥 Produto\n\n💵 R$ 10\n{linha}", mapa)
        r.check(saida.endswith("\nhttps://aff/1"), f"19.montagem.{nome}", repr(saida))


def remontar_com_mapa(texto, mapa):
    norm = MensagemNormalizada(
        msg_id=1, chat="x", texto_limpo=texto, mapa=mapa, preservar=[], plat="",
        sku="", tem_midia=False, media_obj=None, cupons=[],
        texto_analise=sem_marcacao(texto))
    return montar_texto(norm)


# Pontuação de frase colada depois do link (revisão do 65af052: a montagem
# tirava só ".,;)>" e a ingestão ".,;)>]}!?" — "**https://x**!" convertia na
# ingestão e publicava a URL de ORIGEM na montagem).
_PONTUACOES = ("", ".", ",", ";", "!", "?", "}", "!?", "...")


def _urls_publicadas(final):
    from utils.marcacao import RE_URL_TEXTO, url_do_texto
    return [url_do_texto(t)[0] for t in RE_URL_TEXTO.findall(final)]


def test_20_pontuacao_depois_do_link_caminho_completo(r):
    """message.text REAL → links_de → normalizar → resolvedor ESTRITO →
    montagem → parser REAL: o resolvedor recebe a URL original exata e o
    post usa o afiliado, com a pontuação do conteúdo logo depois dele."""
    estilos = {
        "sem_estilo": lambda ia, il: [],
        "negrito": lambda ia, il: [MessageEntityBold(ia, _ln(ORIG_A))],
        "italico": lambda ia, il: [MessageEntityItalic(ia, _ln(ORIG_A))],
        "tachado": lambda ia, il: [MessageEntityStrike(ia, _ln(ORIG_A))],
        "negrito_rotulo_e_url": lambda ia, il: [MessageEntityBold(il, _ln("Lista: " + ORIG_A))],
        "negrito_so_no_esquema": lambda ia, il: [MessageEntityBold(ia, 5)],
        "codigo": lambda ia, il: [MessageEntityCode(ia, _ln(ORIG_A))],
        # negrito que fecha DENTRO do link: "**https://meli.la**/abc"
        "negrito_so_no_dominio": lambda ia, il: [MessageEntityBold(ia, _ln("https://meli.la"))],
    }
    for p in _PONTUACOES:
        raw = (f"🔥 Cupons Mercado Livre\n\n🎟 15% OFF acima de R$ 249: CASA2211\n"
               f"👉 Lista: {ORIG_A}{p}\n\n🛒 Carrinho: {ORIG_B}")
        ia, ib = _off(raw, ORIG_A), _off(raw, ORIG_B)
        base = [MessageEntityCode(_off(raw, "CASA2211"), 8),
                MessageEntityUrl(ia, _ln(ORIG_A)), MessageEntityUrl(ib, _ln(ORIG_B))]
        for nome, estilo in estilos.items():
            caso = f"20.{nome}.{p or 'nada'}"
            texto, recebeu, norm, saida = _caminho_completo(
                raw, base + estilo(ia, _off(raw, "Lista")))
            r.check(links_de(texto) == [ORIG_A, ORIG_B], f"{caso}.ingestao",
                    f"{links_de(texto)} <- {texto!r}")
            r.check(recebeu == [ORIG_A, ORIG_B], f"{caso}.resolvedor_recebeu_url_original",
                    str(recebeu))
            r.check(norm is not None, f"{caso}.publica")
            if norm is None:
                continue
            r.check(sorted(norm.mapa) == sorted([ORIG_A, ORIG_B]), f"{caso}.mapa",
                    str(norm.mapa))
            final, ents, pega = telegram(saida)
            r.check(_urls_publicadas(final) == [AFF_A, AFF_B], f"{caso}.afiliado_na_ordem",
                    repr(final))
            r.check(f"Lista: {AFF_A}{p}\n" in final, f"{caso}.pontuacao_do_conteudo",
                    repr(final))
            r.check(ORIG_A not in final and ORIG_B not in final,
                    f"{caso}.nunca_o_endereco_de_origem", repr(final))
            r.check(not any(x in final for x in ("**", "__", "\\")),
                    f"{caso}.sem_delimitador", repr(final))
            codigos = [pega(e) for e in ents if isinstance(e, MessageEntityCode)]
            r.check(codigos == (["CASA2211", AFF_A] if nome == "codigo" else ["CASA2211"]),
                    f"{caso}.cupom_em_codigo", str(codigos))
            r.check(not any(isinstance(e, (MessageEntityBold, MessageEntityItalic))
                            for e in ents), f"{caso}.sem_negrito")
            tachados = [pega(e) for e in ents if isinstance(e, MessageEntityStrike)]
            r.check(tachados == ([AFF_A] if nome == "tachado" else []),
                    f"{caso}.tachado_so_no_link", str(tachados))


def test_22_filtro_de_blocos_decide_igual_com_link_formatado(r):
    """O filtro de blocos (o que fica e o que sai do post) decide IGUAL com
    o link formatado pela fonte e com o link limpo — inclusive quando o
    link NÃO converteu e a seção dele tem que sair."""
    from pipeline.filtros import filtrar_blocos
    from utils.marcacao import sem_estilo as _sem_estilo
    conv, nao = "https://meli.la/abc", "https://kabum.com.br/produto/1"
    posts = {
        "rotulo_e_link": (f"Cupons Shopee\n\n-Resgate aqui:\n{conv}\n\n-Link carrinho:\n{nao}"),
        "secao_de_loja": (f"Ainda ativo! Fone JBL\n\nR$ 333\n\n-Kabum\n-CUPOM: VIPOFWAR\n{nao}\n\n"
                          f"-ML\n-CUPOM: CASA2211\n{conv}"),
        "resgate_e_produto": (f"🔥 Panettone Lindt\n\n✅ R$ 34\n🎟 Resgate todos os cupons:\n"
                              f"{conv}\n\n{nao}"),
        "link_na_linha": f"🔥 Cupom ML\n\n🎟 10% OFF: `CASA2211`\nLista: {conv}\n\nLoja: {nao}",
        # lista numerada: o "linha tem link?" do filtro precisa ver o esquema
        # partido, senão o link NÃO convertido ficava no post
        "lista_numerada": f"Cupons\n\n1) {conv}\n2) {nao}",
    }
    estilos = {"negrito": "**{u}**", "italico": "__{u}__", "tachado": "~~{u}~~",
               "negrito_so_no_esquema": "**https**{resto}", "codigo": "`{u}`",
               "negrito_so_no_dominio": "**{dom}**{caminho}"}
    mapa = {conv: "https://meli.la/AFILIADO"}
    for nome_post, limpo in posts.items():
        esperado = filtrar_blocos(limpo, mapa, [])
        for nome, molde in estilos.items():
            for p in ("", "!", "."):
                def formata(u):
                    dom = u[:u.index("/", len("https://"))]
                    return molde.format(u=u, resto=u[len("https"):], dom=dom,
                                        caminho=u[len(dom):]) + p
                formatado = limpo.replace(conv, formata(conv)).replace(nao, formata(nao))
                base = limpo.replace(conv, conv + p).replace(nao, nao + p)
                obtido = filtrar_blocos(formatado, mapa, [])
                caso = f"22.{nome_post}.{nome}.{p or 'nada'}"
                # mesma decisão: o mesmo texto, a menos do estilo da fonte
                r.check(_sem_estilo(obtido).replace("`", "").replace("~~", "")
                        == _sem_estilo(filtrar_blocos(base, mapa, [])).replace("`", ""),
                        f"{caso}.mesma_decisao", f"{obtido!r} x {filtrar_blocos(base, mapa, [])!r}")
                visivel = _sem_estilo(obtido).replace("`", "").replace("~~", "")
                r.check(conv in visivel, f"{caso}.convertido_fica", repr(obtido))
                r.check("kabum" not in visivel, f"{caso}.nao_convertido_sai", repr(obtido))
        # controle: no texto LIMPO, o convertido fica e o não convertido sai
        r.check(conv in esperado and nao not in esperado, f"22.{nome_post}.controle",
                repr(esperado))


def test_21_as_tres_pontas_veem_a_mesma_url(r):
    """Ingestão (o que o resolvedor recebe), filtro de blocos e montagem (a
    chave do mapa) identificam a MESMA URL real — e preservam o que é da
    URL: parâmetros, "__" no meio, barra final, fragmento."""
    urls = ("https://x.com/a", "https://x.com/a?b=1&c=2", "https://x.com/a__b",
            "https://x.com/p/", "https://x.com/a#frag")
    estilos = {"sem_estilo": "{u}", "negrito": "**{u}**", "italico": "__{u}__",
               "tachado": "~~{u}~~", "negrito_so_no_esquema": "**https**{resto}",
               "codigo": "`{u}`",
               # negrito que fecha DENTRO do link ("**https://x.com**/a")
               "negrito_so_no_dominio": "**https://x.com**{caminho}"}
    aff = "https://aff.exemplo/LEO"
    for u in urls:
        for nome, molde in estilos.items():
            for p in _PONTUACOES:
                trecho = molde.format(u=u, resto=u[len("https"):],
                                      caminho=u[len("https://x.com"):])
                linha = f"Corre: {trecho}{p} fim"
                caso = f"21.{u[14:] or 'raiz'}.{nome}.{p or 'nada'}"
                r.check(links_de(linha) == [u], f"{caso}.ingestao", str(links_de(linha)))
                r.check(urls_do_bloco(linha) == [u], f"{caso}.filtro_de_blocos",
                        str(urls_do_bloco(linha)))
                saida = remontar_com_mapa(f"🔥 Produto\n\n💵 R$ 10\n{linha}", {u: aff})
                final, ents, pega = telegram(saida)
                r.check(f"Corre: {aff}{p} fim" in final, f"{caso}.montagem", repr(final))
                r.check(u not in final, f"{caso}.sem_origem", repr(final))
                tachados = [pega(e) for e in ents if isinstance(e, MessageEntityStrike)]
                r.check(tachados == ([aff] if nome == "tachado" else []),
                        f"{caso}.tachado", str(tachados))
                codigos = [pega(e) for e in ents if isinstance(e, MessageEntityCode)]
                r.check(codigos == ([aff] if nome == "codigo" else []),
                        f"{caso}.codigo", str(codigos))


# ══════════════════════════════════════════════════════════════════
# PARTE 6 — o parser real da Telethon
# ══════════════════════════════════════════════════════════════════
def test_16_telegram_recebe_cupom_em_codigo_e_nenhum_negrito(r):
    md = ("🔥 **Ssd 512Gb Cusu**\n\n💵 **R$ 249**\n🎟 **Cupom:** `AFFBF03` + `CUSU002` "
          f"+ Moedas no APP\n\n⚠️ **Após entrar no link no APP**\n\n{U1}")
    saida, cupons = montar(md, ["AFFBF03", "CUSU002"])
    final, ents, pega = telegram(saida)
    codigos = [pega(e) for e in ents if isinstance(e, MessageEntityCode)]
    r.check(codigos == ["AFFBF03", "CUSU002"], "16.codigos", str(codigos))
    r.check(not any(isinstance(e, MessageEntityBold) for e in ents), "16.sem_negrito")
    r.check("Moedas no APP" in final and "**" not in final, "16.texto_limpo", repr(final))


# ══════════════════════════════════════════════════════════════════
# PARTE 8 — a setinha ⬇️ é o emoji do link, em toda plataforma
# ══════════════════════════════════════════════════════════════════
def test_23_setinha_no_link_em_toda_plataforma(r):
    """Decisão do dono (15/12/2026): "troca o emoji daquela sacolinha por
    essa setinha … vai que chega outro link aí de outra plataforma e fica
    mandando essa sacolinha". A linha de link (papel LINK) sai com ⬇️ em
    qualquer loja e qualquer fonte; a 🛍 não sai mais. O layout não muda:
    só o emoji."""
    casos = {
        # Promotom/Fumotom (Mercado Livre, Amazon…): "-Link produto:"
        "traco_da_fonte": (f"🔥 Raquete X\n\n✅ R$ 271\n\n-Link produto:\n{U1}",
                           f"🔥 Raquete X\n\n💵 R$ 271\n\n⬇️ Link produto:\n{U1}"),
        # a fonte mandou a sacolinha: sai a setinha
        "sacola_da_fonte": (f"🔥 Raquete X\n\n💵 R$ 271\n\n🛍 Link do produto:\n{U1}",
                            f"🔥 Raquete X\n\n💵 R$ 271\n\n⬇️ Link do produto:\n{U1}"),
        # a fonte marcou o link só pelo emoji (🔗, I-P9): sai a setinha
        "corrente_da_fonte": (f"🔥 Raquete X\n\n💵 R$ 271\n\n🔗 Compre aqui:\n{U1}",
                              f"🔥 Raquete X\n\n💵 R$ 271\n\n⬇️ Compre aqui:\n{U1}"),
        # a fonte já mandou a setinha: uma só (antes virava 🛍)
        "setinha_da_fonte": (f"🔥 Raquete X\n\n💵 R$ 271\n\n⬇️ Link produto:\n{U1}",
                             f"🔥 Raquete X\n\n💵 R$ 271\n\n⬇️ Link produto:\n{U1}"),
        "setinha_no_fim": (f"🔥 Raquete X\n\n💵 R$ 271\n\nLink do produto ⬇️\n{U1}",
                           f"🔥 Raquete X\n\n💵 R$ 271\n\n⬇️ Link do produto\n{U1}"),
        "link_da_oferta": (f"🔥 Echo Dot\n\n💵 R$ 299\n\n👉 Link da oferta:\n{U1}",
                           f"🔥 Echo Dot\n\n💵 R$ 299\n\n⬇️ Link da oferta:\n{U1}"),
        "veja_aqui": (f"🔥 Echo Dot\n\n💵 R$ 299\n\nVeja aqui:\n{U1}",
                      f"🔥 Echo Dot\n\n💵 R$ 299\n\n⬇️ Veja aqui:\n{U1}"),
        # link na mesma linha (canal, post 46344): só o emoji muda
        "na_mesma_linha": (f"🔥 Echo Dot\n\n💵 R$ 299\n\nLink: {U1}",
                           f"🔥 Echo Dot\n\n💵 R$ 299\n\n⬇️ Link: {U1}"),
    }
    for nome, (md, esperado) in casos.items():
        saida, cupons = montar(md)
        r.check(saida == esperado, f"23.{nome}", repr(saida))
        r.check("🛍" not in saida and saida.count("⬇") == 1, f"23.{nome}.uma_setinha",
                repr(saida))
        r.check(remontar(saida, cupons) == saida, f"23.{nome}.idempotente", repr(saida))
    # a setinha é só do link: rótulo de outro papel continua com o seu emoji
    md = (f"🔥 Raquete X\n\n💵 R$ 271\n\n⬇️ Resgate aqui:\n{U1}\n\n"
          f"⬇️ Carrinho:\n{U2}\n\n⬇️ Cupom: `RAQ10`")
    saida, _ = montar(md, ["RAQ10"])
    r.check(saida == (f"🔥 Raquete X\n\n💵 R$ 271\n\n✅ Resgate aqui:\n{U1}\n\n"
                      f"🛒 Carrinho:\n{U2}\n\n🎟 Cupom: `RAQ10`"),
            "23.outros_papeis_com_o_seu_emoji", repr(saida))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "PADRÃO VISUAL · sem negrito · paleta · link colado"))
