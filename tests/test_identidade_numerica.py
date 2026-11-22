"""
IDENTIDADE NUMÉRICA DO CUPOM SEM CÓDIGO — provas de segurança (F4).

Regra do dono (22/11): o benefício decide a identidade; o nome é auxiliar;
o link é evidência complementar. Campo declarado igual dos dois lados é
compatível; campo de um lado só não separa; campo declarado diferente dos
dois lados é conflito; ambíguo não é igual nem ausência; e o número igual
SOZINHO nunca junta. Na dúvida, não funde.

Textos reais das 5 fontes (prévia pública, 01/10–21/11), páginas reais dos
links (destino lido pelo cabeçalho). Onde o corpus não tem o par do cenário
(nenhum cupom SEM código com o mesmo % e teto diferente, nem com o mesmo
%+teto e piso diferente, em 7 semanas), o texto é o real com UM campo
trocado — marcado "variante" no nome.

  01  retrato da assinatura numérica (pura)
  02  o mesmo benefício escrito diferente = 1 post (21/11; Prime 40%/300)
  03  Higiene × Colgate (28/10, o mesmo cupom 35%/200): continua 1 post
  04  mesmo percentual, limite diferente = 2 posts
  05  mesmo percentual e limite, piso diferente (os dois declaram) = 2
  06  mesmo valor, categoria incompatível = 2; mesma categoria = 1
  07  dado incompleto não prova igualdade (Moda × R$40/299; Tech ×
      Figurinhas; e as recusas da ponte: outra página, vitrine, mesma
      fonte, nomes que brigam)
  08  níveis de detalhe diferentes, mesma página única = 1 post
  09  lista pareia cupom a cupom
  10  código declarado mantém a identidade do código
  11  produto e live nunca viram cupom pelo número
  12  edição da mesma mensagem: o mesmo post
  13  SOMBRA só registra; Mercado Livre e Shopee: a Frente M decide
  14  ambiguidade: dois posts possíveis → nenhum é escolhido

Cada cenário de publicação roda nas duas ordens e com as mensagens
simultâneas.

    python tests/test_identidade_numerica.py
"""
import asyncio
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_encontro_por_destino as D                           # noqa: E402
import test_espelho_cupons as E                                 # noqa: E402
from test_cupom_lancamento import _Modo                         # noqa: E402
from test_cupom_sem_codigo import FADA, PROMOTOM, SAMUEL        # noqa: E402
from test_valor_completo import real                            # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from logger import log_out                                      # noqa: E402
from pipeline import familia, identidade_numerica as IN         # noqa: E402
from pipeline.identidade_oferta import identidades              # noqa: E402

FUMOTOM = -1003775401737
FADAPROMOS = -1002389711530

# ── páginas reais (destino dos links, lido pelo cabeçalho) ───────
PSP_PRIME = "https://www.amazon.com.br/promotion/psp/AMAFK189VQCOC"     # 01–02/11
PSP_MODA = "https://www.amazon.com.br/promotion/psp/A1XO9G983XYULR"     # 06/11
PSP_40_299 = "https://www.amazon.com.br/promotion/psp/A2NCD1UWMH34OW"   # 11/11
PSP_POKEMON = "https://www.amazon.com.br/promotion/psp/AP6O9OWF34MLU"   # 08/10
PSP_BELEZA = "https://www.amazon.com.br/promotion/psp/AVRBB6RTGMFKO"    # 05/10
PSP_AUTO = "https://www.amazon.com.br/promotion/psp/AOVC2RB4DZUDL"      # 05/10
AMZ_CACA = "https://www.amazon.com.br/b?node=223186559011"              # 21/11
SHP_TECH = "https://shopee.com.br/m/espaco-tecnologia"
SHP_FIG = "https://shopee.com.br/m/shopee-figurinhas"
SHP_TV = "https://shopee.com.br/Smart-Tv-43-Philco-i.811034337.58207219245"

# ── corpus real ──────────────────────────────────────────────────
PROMOTOM_115073 = ("Liberou mais cupons! Cupom R$ 20 em R$ 60 Amazon\n\n"
                   "1. https://link.amazon/B0ejNSnYt\n2. https://link.amazon/B02poGmGp")
SAMUEL_128846 = ("🔥 mais cupons! Cupom R$ 20 em R$ 60 Amazon\n\n1. https://amzn.to/4oQ2a1b\n"
                 "2. https://amzn.to/4oQ2a1c\n\nanúncio")
FADA_18194 = ("🔥 NOVO CUPOM 40% OFF, limite R$ 300 (Exclusivo Prime)\n\n"
              "-O desconto aparece na finalização do pedido\n\n"
              "https://link.amazon/B03XHno93\nhttps://link.amazon/B0dX04rtO")
SAMUEL_124689 = ("🔥 Novo CUPOM 40% OFF, limite R$ 300 (Exclusivo Prime)\n\n"
                 "⭐️ Confira aqui: https://amzn.to/4BD21bh\n\n"
                 "👉 Torne-se Prime (30 dias de teste grátis)\nhttps://amzn.to/4zcUaPK\n\nanúncio")
PROMOTOM_112589 = ("Mais produtos adicionados! Exclusivo Prime: Cupom 40% OFF, limitado a R$ 300 OFF"
                   "\n\n-Lista 1 https://link.amazon/B04usmL2X\n-Lista 2 https://link.amazon/B0dpa9c4Z")
PROMOTOM_112084 = ("Cupom 35% OFF, Limite de R$ 200 em Hiigiene\n\n"
                   "-Lista (Clique em \"Mostrar mais\"): https://meli.la/1seLT2Q")
FADAPROMOS_14128 = "🔥 Cupom 35% OFF, limite R$200 em Colgate\n\nhttps://meli.la/2xBiteB"
SAMUEL_123766 = ("🔥 Cupom 35% OFF, limite de R$ 200 em Colgate\n\n⭐️ Válido na lista ↓ clique "
                 "em \"Mostrar mais\":\nhttps://meli.la/2R8FpWD\n\nanúncio")
PROMOTOM_110981 = ("Cupom Amazon 30% OFF em Pokémon TCG e Brinquedos\n\n"
                   "1 https://link.amazon/B05oUSMyR\n2 https://link.amazon/B03td2YJx")
SAMUEL_118965 = ("🔥 Próximo Cupom 20% OFF em Lojas Oficiais Mercado Livre\n\n👉 Resgate agora e "
                 "use meia-noite\n\nℹ️ Tutorial:\n1. Entre no APP: https://meli.la/1Rycq2B\n2. "
                 "Clique em \"Mais\" no canto inferior direito\n3. Entre em “Cupons relâmpago do "
                 "10.10\"\n4. Resgate o cupom de 20% OFF\n\nanúncio")
SAMUEL_119050 = ("🔥 Próximo Cupom 20% OFF em Entregas Full Mercado Livre\n\n👉 Resgate agora e "
                 "use meia-noite\n\nℹ️ Tutorial:\n1. Entre no APP: https://meli.la/21Ysiuo\n2. "
                 "Clique em \"Mais\" no canto inferior direito\n3. Entre em “Cupons relâmpago do "
                 "10.10\"\n4. Resgate o cupom de 20% OFF\n\nanúncio")
# A Mega Oferta Prime (05/10): a mesma lista nas fontes; cada linha é um cupom.
PROMOTOM_110729 = ("Cupons Amazon\n\n50% OFF em Móveis\nhttps://link.amazon/B0cNyPXcN\n\n"
                   "50% OFF no mais barato levando 2\nhttps://link.amazon/B0bUh3uJb\n\n"
                   "40% OFF em Reforma e Cozinha\nhttps://link.amazon/B0i7A5Vsw\n\n"
                   "30% OFF em Beleza\nhttps://link.amazon/B0ieo2SXI\n\n"
                   "30% OFF em Itens Automotivos\nhttps://link.amazon/B0gbIYeI2")
SAMUEL_119230_BELEZA = "🔥 Cupons Amazon\n\n🔹 30% OFF em Beleza\nhttps://amzn.to/4hOBxea"
SAMUEL_119230_AUTO = "🔥 Cupons Amazon\n\n🔹 30% OFF em Itens Automotivos\nhttps://amzn.to/4hDIUF0"
PROMOTOM_110729_BELEZA = "Cupons Amazon\n\n30% OFF em Beleza\nhttps://link.amazon/B0ieo2SXI"
SAMUEL_126005 = "🔥 Cupom Amazon - Só no app R$ 40 off em Moda\n\nhttps://amzn.to/4k2xFcc\n\nanúncio"
FADA_18478 = ("🚨 Novo Cupom Amazon\n\n🎟 R$40 OFF em R$299\n\n✅ Lista de produtos:\n"
              "https://link.amazon/B06Iy3Fjs")
FADA_17526 = "🔥 Novo Cupom Shopee Tech\n\n🎟 R$100 OFF em R$999\nhttps://s.shopee.com.br/40YmMTfcfQ"
SAMUEL_118710 = ("🔥 SHOPEE FIGURINHAS\n\n🎟 Colecione figurinhas e ganhe cupons de até R$100 OFF"
                 "\n\nhttps://s.shopee.com.br/5LCKQy7iOG\n\nanúncio")
FADAPROMOS_13434 = ("🔥 Smart Tv 43'' Philco Full Hd Tv Hdr10 Dolby P43cra\n\n✅ R$ 1157\n🎟 Resgate "
                    "cupom R$ 100 OFF aqui: https://s.shopee.com.br/60RwRHjaTq\n\n"
                    "https://s.shopee.com.br/6L4i48c31v\n\nanúncio")
PROMOTOM_114233 = "Cupom Amazon APP  25% OFF, Limite de R$ 40 OFF: BLACK25OFF  -Resgate aqui: https://amzn.to/4noiFF0"

# ── variantes (texto real, UM campo trocado) ─────────────────────
SAMUEL_124689_SEM_LIMITE = SAMUEL_124689.replace("40% OFF, limite R$ 300", "40% OFF")
SAMUEL_124689_LIMITE_150 = SAMUEL_124689.replace("limite R$ 300", "limite R$ 150")
POKEMON_LIMITE_50 = PROMOTOM_110981.replace("30% OFF em", "30% OFF, limite R$ 50 em")
POKEMON_LIMITE_100 = PROMOTOM_110981.replace("30% OFF em", "30% OFF, limite R$ 100 em")
POKEMON_PISO_100 = PROMOTOM_110981.replace("30% OFF em", "30% OFF acima de R$ 100, limite R$ 50 em")
POKEMON_PISO_200 = PROMOTOM_110981.replace("30% OFF em", "30% OFF acima de R$ 200, limite R$ 50 em")
SAMUEL_119050_FADA = SAMUEL_119050.replace("🔥 ", "🚨 ")
ML_FULL_SEM_NOME = SAMUEL_119050.replace(
    "🔥 Próximo Cupom 20% OFF em Entregas Full Mercado Livre", "🚨 Cupom 20% OFF em Entregas Full")
DECORACAO_50 = "Cupons Amazon\n\n30% OFF em Decoração - limitado a R$ 50\nhttps://link.amazon/B0dCUUOrq"
FADA_18478_BELEZA = FADA_18478.replace("Novo Cupom Amazon", "Novo Cupom Amazon Beleza")
PRIME_R20_100 = FADA_18194.replace("40% OFF, limite R$ 300", "R$ 20 OFF em R$ 100")
OUTRO_CODIGO = PROMOTOM_114233.replace("BLACK25OFF", "PRIME25OFF")
# composições diferentes (cupom a mais dos DOIS lados): dúvida, nunca prova
PRIME_LISTA_A = FADA_18194.replace("(Exclusivo Prime)", "(Exclusivo Prime)\n🎟 R$ 20 OFF em R$ 100")
PRIME_LISTA_B = SAMUEL_124689_SEM_LIMITE.replace("(Exclusivo Prime)", "(Exclusivo Prime)\n🎟 R$ 50 OFF em R$ 250")
# o mesmo R$ 40 em Moda com dois pisos (dois cupons) e a mensagem que não diz o piso
MODA_40_299 = "🚨 Novo Cupom R$ 40 OFF em R$ 299 em Moda\n\nhttps://link.amazon/B06Iy3Fjs"
MODA_40_199 = "🔥 Novo Cupom R$ 40 OFF em R$ 199 em Moda\n\nhttps://amzn.to/3Wu4C7D"
MODA_40 = "Cupom R$ 40 off em Moda\n\nhttps://amzn.to/4k2xFcc"
SEM_CODIGO_25 = PROMOTOM_114233.replace(", Limite de R$ 40 OFF: BLACK25OFF", "")
SEM_CODIGO_25_40 = PROMOTOM_114233.replace(": BLACK25OFF", "")

ORDENS = ("dir", "inv", "juntos")


class _Captura(logging.Handler):
    MARCAS = ("[NUMERO_ENCONTRO", "[VALOR_DIFERENTE]", "[VALOR_NOME_DIFERENTE]")

    def __init__(self):
        super().__init__()
        self.linhas = []

    def emit(self, rec):
        m = rec.getMessage()
        if any(x in m for x in self.MARCAS):
            self.linhas.append(m)


def _msg(chat, texto, plat, url, codigos=None):
    return real(chat, texto, plat, url=url, codigos=codigos)


def _cena(msgs, ordem="dir", modo=None, antes=()):
    """Publica `antes` (na ordem) e depois `msgs` na `ordem` — dir, inv ou
    juntos. Devolve (nº de posts no canal, {msg_id: post}, linhas)."""
    h = _Captura()
    log_out.addHandler(h)
    out = {}
    seq = list(msgs)[::-1] if ordem == "inv" else list(msgs)

    async def corpo(c):
        for n in antes:
            await E.pub(n)
        if ordem == "juntos":
            await asyncio.gather(*(E.pub(n) for n in seq))
        else:
            for n in seq:
                await E.pub(n)
        for n in list(antes) + list(msgs):
            out[n.msg_id] = E.principal_de(c, n)
        out["_posts"] = len(D._posts(c))
    try:
        if modo:
            with _Modo(modo):
                E.cenario(corpo)
        else:
            E.cenario(corpo)
    finally:
        log_out.removeHandler(h)
    return out.pop("_posts"), out, h.linhas


def _b(texto, plat="amazon"):
    return IN.beneficios(texto, plat)


# ══════════════════════════════════════════════════════════════════
def test_01_retrato_da_assinatura(r):
    casos = (
        # rótulo, a, b, relação esperada, provado pelos números
        ("21_11_mesmo_cupom", PROMOTOM_115073, SAMUEL_128846, IN.COMPATIVEL, True),
        ("prime_40_300", FADA_18194, PROMOTOM_112589, IN.COMPATIVEL, True),
        ("prime_x_sem_limite", FADA_18194, SAMUEL_124689_SEM_LIMITE, IN.COMPATIVEL, False),
        ("prime_limite_300_x_150", FADA_18194, SAMUEL_124689_LIMITE_150, IN.CONFLITO, False),
        ("piso_100_x_200", POKEMON_PISO_100, POKEMON_PISO_200, IN.CONFLITO, False),
        ("higiene_x_colgate", PROMOTOM_112084, FADAPROMOS_14128, IN.INCERTO, False),
        ("colgate_x_colgate", FADAPROMOS_14128, SAMUEL_123766, IN.COMPATIVEL, True),
        ("beleza_x_automotivos", SAMUEL_119230_BELEZA, SAMUEL_119230_AUTO, IN.CONFLITO, False),
        ("beleza_x_beleza", SAMUEL_119230_BELEZA, PROMOTOM_110729_BELEZA, IN.COMPATIVEL, True),
        ("moda_x_40_299", SAMUEL_126005, FADA_18478, IN.COMPATIVEL, False),
        ("tech_x_figurinhas", FADA_17526, SAMUEL_118710, IN.COMPATIVEL, False),
        ("lista_x_beleza", PROMOTOM_110729, SAMUEL_119230_BELEZA, IN.COMPATIVEL, True),
        ("lista_x_decoracao_50", PROMOTOM_110729, DECORACAO_50, IN.CONFLITO, False),
        ("lista_x_automotivos", PROMOTOM_110729, SAMUEL_119230_AUTO, IN.COMPATIVEL, True),
        ("composicoes_diferentes", PRIME_LISTA_A, PRIME_LISTA_B, IN.INCERTO, False),
        ("valor_x_percentual", FADA_18478, SAMUEL_124689_SEM_LIMITE, IN.CONFLITO, False),
        ("sem_beneficio", "🔥 Caça ao Tesouro Prime", FADA_18478, IN.SEM_DADOS, False),
    )
    for rot, a, b, rel, prova in casos:
        for x, y, lado in ((a, b, "ab"), (b, a, "ba")):     # simétrica
            got = (IN.relacao(_b(x), _b(y)), IN.provado_pelos_numeros(_b(x), _b(y)))
            r.check(got == (rel, prova), f"01.{rot}.{lado}", f"{got} {IN.resumo(_b(x))} × {IN.resumo(_b(y))}")
    # leitura INCOMPLETA nunca prova conflito pela ausência: a lista publicada
    # (links convertidos, mais longos) deixa "Itens Automotivos" fora da janela
    publicada = PROMOTOM_110729.replace("https://link.amazon/", "https://www.amazon.com.br/promotion/psp/X?tag=fullpromotion-20&ref=")
    r.check(not IN.beneficios(publicada).completa and _b(PROMOTOM_110729).completa,
            "01.leitura_incompleta", "")
    r.check(IN.relacao(_b(publicada), _b(SAMUEL_119230_AUTO)) == IN.INCERTO,
            "01.incompleta_nao_e_conflito", IN.resumo(_b(publicada)))
    # o escopo é a categoria DEPOIS do benefício; a chamada e a plataforma não
    r.check(IN.resumo(_b(PROMOTOM_115073)) == "v20/60", "01.chamada_nao_e_escopo",
            IN.resumo(_b(PROMOTOM_115073)))
    r.check(IN.resumo(_b(SAMUEL_119230_AUTO)) == "p30[automotiv]", "01.generico_sai",
            IN.resumo(_b(SAMUEL_119230_AUTO)))


def test_02_mesmo_beneficio_escrita_diferente_um_post(r):
    pares = (
        ("21_11", (PROMOTOM, PROMOTOM_115073, AMZ_CACA), (SAMUEL, SAMUEL_128846, AMZ_CACA)),
        ("prime_fada_samuel", (FADA, FADA_18194, PSP_PRIME), (SAMUEL, SAMUEL_124689, PSP_PRIME)),
        ("prime_fada_promotom", (FADA, FADA_18194, PSP_PRIME), (PROMOTOM, PROMOTOM_112589, PSP_PRIME)),
    )
    for rot, (ca, ta, ua), (cb, tb, ub) in pares:
        for ordem in ORDENS:
            a, b = _msg(ca, ta, "amazon", ua), _msg(cb, tb, "amazon", ub)
            n, out, _l = _cena((a, b), ordem)
            r.check(n == 1 and out[a.msg_id] == out[b.msg_id], f"02.{rot}.{ordem}", f"{n} {out}")


def test_03_higiene_colgate_continua_um_post(r):
    # Caso real (28/10 18:56–18:57): o mesmo cupom de 35% com limite de R$ 200,
    # uma fonte escreve a categoria, as outras a marca. O valor completo
    # igual vence a palavra diferente (fica dúvida: não separa).
    for ordem in ORDENS:
        ns = (_msg(PROMOTOM, PROMOTOM_112084, "mercadolivre", None),
              _msg(FADAPROMOS, FADAPROMOS_14128, "mercadolivre", None),
              _msg(SAMUEL, SAMUEL_123766, "mercadolivre", None))
        n, out, linhas = _cena(ns, ordem)
        r.check(n == 1 and len(set(out.values())) == 1, f"03.um_post.{ordem}", f"{n} {out}")
        r.check(not any("[VALOR_DIFERENTE]" in l for l in linhas), f"03.sem_veto.{ordem}",
                str(linhas))


def test_04_mesmo_percentual_limite_diferente_dois_posts(r):
    casos = (("pokemon_mesmo_nome", POKEMON_LIMITE_50, POKEMON_LIMITE_100, PSP_POKEMON),
             ("prime_sem_nome", FADA_18194, SAMUEL_124689_LIMITE_150, PSP_PRIME))
    for rot, ta, tb, url in casos:
        for fontes in ((FADA, SAMUEL), (FADA, FADA)):
            for ordem in ORDENS:
                a, b = _msg(fontes[0], ta, "amazon", url), _msg(fontes[1], tb, "amazon", url)
                n, out, _l = _cena((a, b), ordem)
                r.check(n == 2 and out[a.msg_id] != out[b.msg_id],
                        f"04.{rot}.{'mesma' if fontes[0] == fontes[1] else 'outra'}_fonte.{ordem}",
                        f"{n} {out} {identidades(a)} {identidades(b)}")


def test_05_mesmo_percentual_e_limite_piso_diferente_dois_posts(r):
    # O assinatura curta (`p:30-50`) não leva o piso e o nome é o mesmo: as
    # chaves dos dois são IGUAIS. Só a leitura numérica vê o piso declarado
    # diferente dos dois lados.
    a0, b0 = _msg(FADA, POKEMON_PISO_100, "amazon", PSP_POKEMON), _msg(SAMUEL, POKEMON_PISO_200, "amazon", PSP_POKEMON)
    r.check(set(identidades(a0)) & set(identidades(b0)), "05.chaves_em_comum",
            f"{identidades(a0)} {identidades(b0)}")
    for ordem in ORDENS:
        a, b = _msg(FADA, POKEMON_PISO_100, "amazon", PSP_POKEMON), _msg(SAMUEL, POKEMON_PISO_200, "amazon", PSP_POKEMON)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2 and out[a.msg_id] != out[b.msg_id], f"05.dois_posts.{ordem}", f"{n} {out}")
        r.check(any("[VALOR_DIFERENTE]" in l for l in linhas), f"05.veto_registrado.{ordem}",
                str(linhas))


def test_06_mesmo_valor_categoria_incompativel(r):
    for ordem in ORDENS:
        # Mercado Livre, Samuel 02/10 e 03/10: 20% em Lojas Oficiais × Entregas Full
        a = _msg(SAMUEL, SAMUEL_118965, "mercadolivre", None)
        b = _msg(FADA, SAMUEL_119050_FADA, "mercadolivre", None)
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 2, f"06.ml_lojas_oficiais_x_full.{ordem}", f"{n} {out}")
        # Mercado Livre sem nome de um lado: a Frente M quer JUNTAR (mesmo %,
        # outra fonte, rajada) — a categoria declarada diferente recusa
        a = _msg(SAMUEL, SAMUEL_118965, "mercadolivre", None)
        b = _msg(FADA, ML_FULL_SEM_NOME, "mercadolivre", None)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2 and any("lançamento recusado" in l for l in linhas),
                f"06.ml_frente_m_recusa.{ordem}", f"{n} {out} {linhas}")
        # Amazon, Mega Oferta Prime 05/10: sem nome, as chaves são as mesmas (p:30)
        a = _msg(SAMUEL, SAMUEL_119230_BELEZA, "amazon", PSP_BELEZA)
        b = _msg(PROMOTOM, SAMUEL_119230_AUTO, "amazon", PSP_AUTO)
        r.check(set(identidades(a)) == set(identidades(b)), f"06.mesmas_chaves.{ordem}",
                f"{identidades(a)} {identidades(b)}")
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2 and out[a.msg_id] != out[b.msg_id], f"06.beleza_x_automotivos.{ordem}",
                f"{n} {out}")
        r.check(any("[VALOR_DIFERENTE]" in l for l in linhas), f"06.veto.{ordem}", str(linhas))
        # controle: a MESMA categoria, outra fonte → um post
        a = _msg(SAMUEL, SAMUEL_119230_BELEZA, "amazon", PSP_BELEZA)
        b = _msg(PROMOTOM, PROMOTOM_110729_BELEZA, "amazon", PSP_BELEZA)
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 1, f"06.beleza_x_beleza.{ordem}", f"{n} {out}")


def test_07_dado_incompleto_nao_prova_igualdade(r):
    for ordem in ORDENS:
        # o mesmo R$ 40, um lado sem piso, OUTRA página: dois cupons reais
        a, b = _msg(SAMUEL, SAMUEL_126005, "amazon", PSP_MODA), _msg(FADA, FADA_18478, "amazon", PSP_40_299)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2, f"07.moda_x_40_299.{ordem}", f"{n} {out}")
        # Shopee Tech × Figurinhas (01/10 03:03–03:06): o mesmo R$ 100
        a, b = _msg(FADA, FADA_17526, "shopee", SHP_TECH), _msg(SAMUEL, SAMUEL_118710, "shopee", SHP_FIG)
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 2, f"07.tech_x_figurinhas.{ordem}", f"{n} {out}")
        # a ponte recusa: outra página
        a = _msg(FADA, FADA_18194, "amazon", PSP_PRIME)
        b = _msg(SAMUEL, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_MODA)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2 and not any("[NUMERO_ENCONTRO]" in l for l in linhas),
                f"07.outra_pagina.{ordem}", f"{n} {out} {linhas}")
        # a ponte recusa: a página serve outro cupom vivo (vitrine)
        x = _msg(PROMOTOM, PRIME_R20_100, "amazon", PSP_PRIME)
        a = _msg(FADA, FADA_18194, "amazon", PSP_PRIME)
        b = _msg(SAMUEL, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_PRIME)
        n, out, linhas = _cena((a, b), ordem, antes=(x,))
        r.check(n == 3 and out[a.msg_id] != out[b.msg_id], f"07.pagina_vitrine.{ordem}",
                f"{n} {out} {linhas}")
        # a ponte recusa: dúvida (composições diferentes), mesmo com a página única
        a = _msg(FADA, PRIME_LISTA_A, "amazon", PSP_PRIME)
        b = _msg(SAMUEL, PRIME_LISTA_B, "amazon", PSP_PRIME)
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 2, f"07.duvida_nao_junta.{ordem}", f"{n} {out}")
        # a ponte recusa: a mesma fonte (mensagem nova = liberação nova)
        a = _msg(FADA, FADA_18194, "amazon", PSP_PRIME)
        b = _msg(FADA, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_PRIME)
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 2, f"07.mesma_fonte.{ordem}", f"{n} {out}")
        # a ponte recusa: nomes que brigam (Moda × Beleza), mesma página
        a = _msg(SAMUEL, SAMUEL_126005, "amazon", PSP_MODA)
        b = _msg(FADA, FADA_18478_BELEZA, "amazon", PSP_MODA)
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 2, f"07.nomes_brigam.{ordem}", f"{n} {out}")


def test_08_niveis_de_detalhe_mesma_pagina_um_post(r):
    for ordem in ORDENS:
        a = _msg(FADA, FADA_18194, "amazon", PSP_PRIME)
        b = _msg(SAMUEL, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_PRIME)
        r.check(not set(identidades(a)) & set(identidades(b)), f"08.sem_chave_comum.{ordem}",
                f"{identidades(a)} {identidades(b)}")
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 1 and out[a.msg_id] == out[b.msg_id], f"08.um_post.{ordem}", f"{n} {out}")
        r.check(any("[NUMERO_ENCONTRO]" in l and "prova=pagina" in l for l in linhas),
                f"08.prova_pagina.{ordem}", str(linhas))


def test_14_ambiguidade_nao_escolhe(r):
    # Dois cupons de R$ 40 em Moda vivos (pisos diferentes, dois posts); a
    # mensagem que não diz o piso cabe nos dois: nenhum é escolhido.
    for ordem in ("dir", "inv"):
        a = _msg(FADA, MODA_40_299, "amazon", PSP_40_299)
        b = _msg(SAMUEL, MODA_40_199, "amazon", PSP_MODA)
        m = _msg(PROMOTOM, MODA_40, "amazon", PSP_POKEMON)
        n, out, linhas = _cena((m,), "dir", antes=(a, b) if ordem == "dir" else (b, a))
        r.check(n == 3 and len(set(out.values())) == 3, f"14.tres_posts.{ordem}", f"{n} {out}")
        r.check(any("[NUMERO_ENCONTRO_AMBIGUO]" in l for l in linhas), f"14.registra.{ordem}",
                str(linhas))


def test_09_lista_pareia_cupom_a_cupom(r):
    for ordem in ORDENS:
        lista = _msg(PROMOTOM, PROMOTOM_110729, "amazon", PSP_BELEZA)
        item = _msg(SAMUEL, SAMUEL_119230_BELEZA, "amazon", PSP_BELEZA)
        n, out, _l = _cena((lista, item), ordem)
        r.check(n == 1, f"09.lista_contem_beleza.{ordem}", f"{n} {out}")
        lista = _msg(PROMOTOM, PROMOTOM_110729, "amazon", PSP_BELEZA)
        item = _msg(SAMUEL, SAMUEL_119230_AUTO, "amazon", PSP_AUTO)
        n, out, _l = _cena((lista, item), ordem)
        r.check(n == 1, f"09.lista_contem_automotivos.{ordem}", f"{n} {out}")
        lista = _msg(PROMOTOM, PROMOTOM_110729, "amazon", PSP_BELEZA)
        outro = _msg(SAMUEL, DECORACAO_50, "amazon", PSP_AUTO)
        n, out, _l = _cena((lista, outro), ordem)
        r.check(n == 2, f"09.decoracao_50_fora_da_lista.{ordem}", f"{n} {out}")


def test_10_codigo_declarado_mantem_a_identidade(r):
    for ordem in ORDENS:
        a = _msg(PROMOTOM, PROMOTOM_114233, "amazon", PSP_PRIME, codigos=["BLACK25OFF"])
        b = _msg(SAMUEL, OUTRO_CODIGO, "amazon", PSP_PRIME, codigos=["PRIME25OFF"])
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2, f"10.codigos_diferentes_mesmos_numeros.{ordem}", f"{n} {out}")
        r.check(not any("[NUMERO_ENCONTRO" in l for l in linhas), f"10.ponte_nao_olha.{ordem}",
                str(linhas))
    # post COM código que também carrega uma chave sem código: a ponte não o escolhe
    for ordem in ORDENS:
        cod = _msg(PROMOTOM, PROMOTOM_114233, "amazon", PSP_PRIME, codigos=["BLACK25OFF"])
        seco = _msg(SAMUEL, SEM_CODIGO_25, "amazon", PSP_PRIME)
        out = {}

        async def corpo(c, cod=cod, seco=seco, out=out):
            await E.pub(cod)
            mid = E.principal_de(c, cod)
            familia.absorver(mid, ["amazon|cupb|p:25-40"])
            await E.pub(seco)
            out["n"], out["a"], out["b"] = len(D._posts(c)), mid, E.principal_de(c, seco)
        E.cenario(corpo)
        r.check(out["n"] == 2 and out["a"] != out["b"], f"10.post_com_codigo_fora.{ordem}", str(out))
    # a ponte e o veto nunca julgam código
    r.check(familia.encontro_numerico(["amazon|cup|BLACK25OFF"], PROMOTOM_114233, PROMOTOM, 1) is None,
            "10.ponte_sem_codigo", "")
    r.check(familia._filtrar_valor([(1, 1)], ["amazon|cup|BLACK25OFF"], SEM_CODIGO_25_40) == [(1, 1)],
            "10.veto_sem_codigo", "")


def test_11_produto_e_live_nao_viram_cupom(r):
    for ordem in ORDENS:
        a = _msg(FADAPROMOS, FADAPROMOS_13434, "shopee", SHP_TV)
        b = _msg(FADA, FADA_17526, "shopee", SHP_TECH)
        r.check(not any("|cupb|" in k for k in identidades(a)), f"11.produto_sem_cupb.{ordem}",
                str(identidades(a)))
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 2, f"11.tv_com_cupom_x_cupom_tech.{ordem}", f"{n} {out}")
    live = "shopee|url|https://live.shopee.com.br/share?from=live&session=123"
    r.check(familia.encontro_numerico(["shopee|cupb|v:100-999"], FADA_17526, FADA, 1,
                                      container=live) is None, "11.live_fora", "")
    r.check(familia.encontro_numerico(["amazon|B0X", "amazon|cupb|p:40"], SAMUEL_124689, FADA, 1)
            is None, "11.produto_fora", "")


def test_12_edicao_mantem_o_post(r):
    out = {}

    async def corpo(c):
        a = real(FADA, FADA_18194, "amazon", url=PSP_PRIME, msg_id=871201)
        await E.pub(a)
        out["antes"] = E.principal_de(c, a)
        b = real(FADA, FADA_18194.replace("limite R$ 300", "limite R$ 150"), "amazon",
                 url=PSP_PRIME, msg_id=871201)
        await E.pub(b, is_edit=True)
        out["depois"] = E.principal_de(c, b)
        out["posts"] = len(D._posts(c))
    E.cenario(corpo)
    r.check(out["antes"] == out["depois"] and out["posts"] == 1, "12.mesmo_post", str(out))


def test_13_sombra_e_frente_m(r):
    for ordem in ORDENS:
        a = _msg(FADA, FADA_18194, "amazon", PSP_PRIME)
        b = _msg(SAMUEL, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_PRIME)
        n, out, linhas = _cena((a, b), ordem, modo="SOMBRA")
        r.check(n == 2, f"13.sombra_nao_junta.{ordem}", f"{n} {out}")
        r.check(any("[NUMERO_ENCONTRO_SOMBRA]" in l for l in linhas), f"13.sombra_registra.{ordem}",
                str(linhas))
    # Mercado Livre e Shopee: a Frente M é a autoridade do tempo — a ponte não entra
    from test_valor_completo import PROMOTOM_113824
    out = {}

    async def corpo(c):
        p = _msg(PROMOTOM, PROMOTOM_113824, "shopee", SHP_TECH)
        await E.pub(p)
        out["post"] = E.principal_de(c, p)
        out["ponte"] = familia.encontro_numerico(
            ["shopee|cupb|p:50"], "Cupom Shopee 50% OFF", FADA, 1,
            link=familia.chave_link("shopee", SHP_TECH))
    E.cenario(corpo)
    r.check(out["post"] and out["ponte"] is None, "13.shopee_com_post_vivo", str(out))
    r.check(familia.encontro_numerico(["shopee|cupb|p:50"], "Cupom Shopee 50% OFF", FADA, 1,
                                      link="shopee|link|https://shopee.com.br/m/x") is None,
            "13.shopee_fora", "")
    r.check(familia.encontro_numerico(["mercadolivre|cupb|p:20"], SAMUEL_118965, SAMUEL, 1) is None,
            "13.ml_fora", "")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "IDENTIDADE NUMÉRICA · o benefício decide; na dúvida, não funde"))
