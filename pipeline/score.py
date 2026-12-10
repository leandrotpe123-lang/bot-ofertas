"""
Camada — Score de qualidade da oferta.

Responsabilidade ÚNICA: QUANTIFICAR a qualidade de um post — devolver um
inteiro que mede quão boa/rica é a oferta. É a autoridade de CÁLCULO de
score; não decide o que fazer com ele.

Superfície pública (estável):
  - calcular_score(norm) -> int
  - midia_ruim, V_LEGADO, V_CONTEUDO, score_na_escala: reexportados de
    pipeline.score_escala (contrato anterior; os mesmos objetos)

O QUE CONSOME:
  Campos já derivados pela normalização (texto_limpo, mapa, cupom, sku,
  tem_midia, chat, code_entities). Não lê o grupo de origem: a política
  de mídia por grupo e a projeção de escala v1 estão em
  pipeline.score_escala (S3). Não conhece detalhes
  internos de nenhuma plataforma.

O QUE NÃO FAZ:
  - decisão de evolução (evoluir/ignorar/publicar)  → pipeline.decisao
  - deduplicação / janela / claim                   → pipeline.deduplicacao
  - publicação / edição / substituição              → pipeline.publicacao
  - derivação/classificação de identidade           → pipeline.identidade_oferta

NOTAS (histórico de extração):
  Comportamento BYTE-IDÊNTICO ao que existia em deduplicacao.calcular_score.
  A quantificação foi extraída em 2.1; o predicado de mídia foi unificado
  em midia_ruim (2.2); a contagem de cupons passou a consumir norm.cupons
  em vez de re-derivar (Cupom-1). Aqui o score é consumidor puro de norm.
  A política de mídia por grupo e a escala v1 → v2 saíram para
  pipeline.score_escala (S3): não têm nenhum nome em comum com o
  cálculo, e quem as usa (decisao, midia_politica, aplicadores)
  deixa de depender dele.
"""
from __future__ import annotations

import re

from pipeline.mensagem_normalizada import MensagemNormalizada
# Reexportação (S3): a escala e a mídia por grupo de origem moram em
# pipeline.score_escala. Os mesmos objetos seguem valendo por aqui.
from pipeline.score_escala import (  # noqa: F401
    V_CONTEUDO, V_LEGADO, midia_ruim, score_na_escala)


# ── Bônus de QUANTIDADE (riqueza) no score — D3 ──────────────────
# Aditivos sobre a presença; recompensam ofertas ALÉM da primeira,
# com teto para a quantidade não dominar a qualidade. Tunáveis.
_SCORE_POR_LINK_EXTRA  = 2
_SCORE_POR_CUPOM_EXTRA = 2
_MAX_EXTRAS_CONTADOS   = 3


# ── RÉGUA DE RIQUEZA POR MECÂNICA ─────────────────────────────────
# Riqueza não é a mesma coisa para todas as mecânicas.
#
# PRODUTO — links extras são riqueza REAL: variações do mesmo item,
#   outra loja, outro preço, opção esgotada. O post com mais links dá
#   mais caminhos ao usuário. A régua de produto é a HISTÓRICA e
#   permanece CONGELADA (_SCORE_POR_LINK_EXTRA, _SCORE_POR_CUPOM_EXTRA,
#   _MAX_EXTRAS_CONTADOS). Medido: score idêntico em 94 posts.
#
# CUPOM — links extras NÃO são riqueza. Um post que cola 4 links de
#   resgate não descreve mais oferta que um que diz "R$30 OFF em R$299
#   e R$90 OFF em R$899". A riqueza é QUANTAS OFERTAS o post descreve.
#
# UMA oferta, UMA contagem. Código e campanha são duas FORMAS de
# enxergar a mesma oferta, não duas ofertas:
#     "10% OFF acima de R$79, limite R$100: QUERODESCONTO"
#      └────────── campanha ──────────┘  └── código ──┘
# Somar as duas premiava a mesma oferta duas vezes — medido em 70 dos
# 92 posts de cupom do corpus, onde nº códigos == nº campanhas. Por
# isso `max`, nunca soma: cobre o post que só traz código
# ("🎟 MERCADOSALDAO303"), o que só traz campanha ("R$30 OFF em R$299")
# e o que traz as duas, sem contar nada em dobro.
#
# Calibrado em 92 posts reais, 1.664 pares (rico, pobre) ordenados por
# evidência estrutural. Inversões — post pobre vencendo o rico:
#     régua única de hoje ......................... 19
#     peso 2 teto 5 ................................ 3
#     peso 3 teto 4 ................................ 1
#     peso 3 teto 5 ................................ 0   ← escolhido
#     peso 4 teto 5 ................................ 0   (mesmo resultado,
#                                                        peso menor é
#                                                        mais conservador)
_SCORE_POR_OFERTA    = 3
_MAX_OFERTAS_CONTADAS = 5

# Campanha COMPLETA: benefício + condição explícitos na MESMA linha.
#   "R$30 OFF em R$299"  ·  "20% OFF acima de R$79"
#   "40% limitado a R$15"  ·  "30% Cashback (limite R$30)"
# Linha a linha, de propósito: o benefício de uma linha nunca casa com
# a condição de outra.
_RE_CAMPANHA = re.compile(
    r'(?:R\$\s?\d[\d.]*|\d{1,3}\s?%)'
    r'(?:\s*(?:de\s+)?(?:OFF|desconto|cashback)?[\s,(]*'
    r'(?:em|acima\s+de|a\s+partir\s+de|nas?\s+compras?\s+de|'
    r'em\s+compras\s+de|para\s+compras\s+de|'
    r'limitad[oa]\s+a|limite(?:\s+de)?|min(?:imo)?\.?\s*(?:de)?)\s*)'
    r'R\$\s?\d[\d.]*',
    re.I,
)
# Escopo do cabeçalho da oferta — mesmo limite usado pelo assunto.
_ESCOPO_CAMPANHA = 600


def _n_ofertas(norm: MensagemNormalizada) -> int:
    """Quantas ofertas distintas o post descreve.

    `max` e não soma: código e campanha são duas formas de enxergar a
    MESMA oferta. Ver a doutrina acima.
    """
    n_campanhas = sum(
        len(_RE_CAMPANHA.findall(l))
        for l in norm.texto_limpo[:_ESCOPO_CAMPANHA].split("\n"))
    return max(len(norm.cupons), n_campanhas)


def _assunto_cupom(norm: MensagemNormalizada) -> bool:
    """O cupom é o assunto da mensagem? A decisão é a ÚNICA de natureza
    (pipeline.natureza); o score só pergunta."""
    from pipeline.natureza import eh_entidade_cupom   # sem ciclo no import
    try:
        return eh_entidade_cupom(norm)
    except Exception:
        return False


def calcular_score(norm: MensagemNormalizada) -> int:
    """
    Calcula o score de CONTEÚDO do post — escala v2.

    Mede exclusivamente riqueza da oferta: link, preço, cupom, %off,
    R$off, piso, frete grátis e SKU. A PRESENÇA de links/cupom mantém o
    peso histórico; a QUANTIDADE (ofertas além da primeira) soma por
    cima, com teto — é o que faz o post mais rico vencer (D3).

    NÃO participam do score: origem/grupo, qualidade da mídia, emoji,
    formatação ou aparência. O vencedor do TEXTO é decidido só por
    conteúdo; a IMAGEM é decidida em paralelo por
    pipeline.midia_politica. As duas fontes podem ser grupos distintos.
    """
    texto = norm.texto_limpo
    score = 0

    if norm.mapa:
        score += 3
    if re.search(r'r\$\s*[\d.,]+', texto, re.I):
        score += 2
    if norm.cupons:
        score += 2
    if re.search(r'\d+\s*%\s*off', texto, re.I):
        score += 2
    if re.search(r'r\$\s*[\d.,]+\s*off', texto, re.I):
        score += 2
    if re.search(r'(acima|mínimo|min)\s+de\s+r\$', texto, re.I):
        score += 1
    if re.search(r'frete\s+gr[aá]t', texto, re.I):
        score += 1
    # [Destino comum] DESTINO IDENTIFICADO soma 1 — o mesmo peso que o SKU
    # sempre teve, agora para todo destino que identifica a oferta:
    #   · produto (o SKU), quando o produto é o assunto;
    #   · a PÁGINA (campanha, lista, evento) — âncora sem produto;
    #   · nunca o produto-VEÍCULO de um cupom (natureza.eh_entidade_cupom).
    # Caso real, 17/11: BLACKPRIME15 — Promotom (link-veículo B0CNKVYLF5) e
    # Samuel ("Teste aqui" → notebook) somavam o SKU e venciam a Fada, que
    # trazia a LISTA (PSP) dos produtos elegíveis. Evento e cupom da mesma
    # página ficam no mesmo patamar entre si, como antes.
    if norm.ids_globais:
        if norm.sku and not _assunto_cupom(norm):
            score += 1
    elif norm.sku or getattr(norm, "ancora_url", ""):
        score += 1

    # ── Quantidade (riqueza): ofertas ALÉM da primeira somam, com teto.
    #    A presença acima fica intacta → posts de 1 link/1 cupom NÃO mudam.
    #
    # A régua da QUANTIDADE é POR MECÂNICA. `ids_globais` é a evidência
    # de produto JÁ DERIVADA por normalizacao_identidade.derivar_produto
    # — a mesma que identidade_oferta consome como `tem_produto`. O
    # score apenas pergunta; não classifica produto por conta própria.
    if norm.ids_globais:
        n_links_extra = max(0, len(norm.mapa) - 1)
        if n_links_extra:
            score += min(n_links_extra, _MAX_EXTRAS_CONTADOS) * _SCORE_POR_LINK_EXTRA
        n_cupons_extra = max(0, len(norm.cupons) - 1)
        if n_cupons_extra:
            score += min(n_cupons_extra, _MAX_EXTRAS_CONTADOS) * _SCORE_POR_CUPOM_EXTRA
    else:
        n_ofertas_extra = max(0, _n_ofertas(norm) - 1)
        if n_ofertas_extra:
            score += (min(n_ofertas_extra, _MAX_OFERTAS_CONTADAS)
                      * _SCORE_POR_OFERTA)

    # [FASE 4] O peso de mídia FOI REMOVIDO daqui. Ele fazia a
    # qualidade/origem da imagem decidir o vencedor do TEXTO: um grupo
    # de midia boa vencia com ate 2 pontos de conteudo A MENOS
    # (_SCORE_MIDIA_NORMAL 3 - _SCORE_MIDIA_RUIM 1). A imagem e decidida
    # por pipeline.midia_politica; o score representa SOMENTE conteudo.

    return score
