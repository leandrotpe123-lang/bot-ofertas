# pipeline/assunto_especie.py — ESPÉCIE DO ASSUNTO DO POST
#
# Responsabilidade ÚNICA: dado o texto, dizer QUE ESPÉCIE de assunto
# o post tem — cupom, cashback, evento/campanha, lista de cupons.
# Opera sobre o título, as primeiras linhas e os 200 chars iniciais.
#
# NÃO descreve o que a oferta oferece (benefício, tema, preço de
# item): isso é pipeline.assunto_oferta. Não importa aquele módulo,
# nem é importado por ele.
#
# Camada PURA: zero I/O. As regex NÃO saem daqui; o contrato público
# da camada é reexportado por pipeline.assunto.
#
# Extraído de pipeline.assunto sem qualquer alteração de comportamento.
from __future__ import annotations

import re
from typing import Optional

from pipeline.estado_evento import _KW_EVENTO
from utils.cupom import _KW_CUPOM, linha_declara_cupom, linha_e_item_de_cupom

# ─────────────────────────────────────────────────────────────────
# Detecção do TIPO do post (define qual identidade usar)
# ─────────────────────────────────────────────────────────────────
_RE_TITULO_CUPOM = re.compile(
    r'\b(?:cupom|cupons|c[oó]digo|coupon|novo\s+cupom|cupom\s+novo)\b',
    re.I,
)
_RE_TITULO_CASHBACK = re.compile(
    r'\b(?:cashback|cash\s*back)\b',
    re.I,
)
_RE_PCT = re.compile(r'(\d{1,2})\s*%')

# Resíduo NOMEADO de calendário comercial — fronteira explícita.
# NÃO pertence à família interativa canônica (_KW_EVENTO, dono:
# pipeline.estado_evento) e NÃO deve subir para lá: no canônico,
# este vocabulário furaria a saturação e mudaria títulos no pico
# comercial. Serve apenas ao gate/chave de identidade de campanha.
_RE_CALENDARIO_COMERCIAL = re.compile(
    r'\b(?:black\s*friday|esquenta)\b',
    re.I,
)

# Padrão "lista de cupons" e "OFF: CODIGO" no título: a forma da
# linha de item de cupom é SOBERANIA de utils.cupom
# (linha_e_item_de_cupom). Este módulo CONSOME a evidência; não redefine
# o padrão. As duas regexes que existiam aqui eram cópias
# byte-idênticas da que vive lá — três verdades para o mesmo fato.
# Linha de cashback (sem precisar de "OFF" literal). Usado pra
# detectar posts Shopee de cashback como post-cupom.
_RE_CASHBACK_LINHA = re.compile(
    r'\d+\s*%\s+cash\s*back',
    re.I,
)

# ── (f) AGENDA DE CUPONS — o corpo é a lista de cupons por HORÁRIO ──
# O título é a moldura do evento e o assunto está no corpo. Caso real
# (12/12/2026): a Fada dos Cupons 19395 ("🚨 Cupons Shopee de hora em hora
# a partir das 19h!") e a Promotom 117435 ("Evento 12.12 Shopee, começa
# meia-noite") anunciaram a MESMA agenda na mesma página (/m/12-12):
#   •19h - Cupom Surpresa      •20h - Cupom de Frete Grátis
#   •21h - 30% de Cashback     •22h - 40% de Cashback     •23h - 50% …
# A da Fada era cupom (título); a da Promotom virou "evento", ancorou no
# 1º link — o anúncio "Assine Shopee VIP" — e saiu num segundo post
# (46696 × 46702) que a regra de fontes não barrava. Mesmo modelo no
# 11.11 (Promotom 113820). Item de agenda: a linha COMEÇA no horário
# ("19h", "• 20h", "21h30") e, depois do separador, fala de cupom,
# cashback, frete grátis ou "% OFF". Dois ou mais itens = agenda.
# Medido (corpus de 11–13/12 e Promotom de 10.10 e 11.11, 1.760
# mensagens): só as agendas casam — Fada 19395, Samuel 132851 (já cupom
# pelo título), Promotom 117435 e 113820; nenhuma outra mensagem.
_RE_ITEM_AGENDA = re.compile(
    r'^\W*\d{1,2}\s*h(?:\d{2})?\s*[-–—:]\s*.*?'
    r'\b(?:cupo(?:m|ns)|cash\s*back|frete\s+gr[aá]tis|\d+\s*%\s*off)\b',
    re.I,
)


def _eh_agenda_de_cupons(linhas) -> bool:
    """2+ linhas do CORPO (o título fora) que são item de agenda."""
    return sum(1 for l in linhas[1:] if _RE_ITEM_AGENDA.search(l.strip())) >= 2


def eh_agenda_de_cupons(texto: str) -> bool:
    """O post é uma AGENDA de cupons por horário (caso f de _eh_post_cupom)?"""
    return _eh_agenda_de_cupons(
        [l for l in (texto or "").strip().split("\n") if l.strip()])


# ── C2: ANÁLISE SINTÁTICA DO TÍTULO — cupom SUJEITO vs COMPLEMENTO ──
# O caso (a) do detector disparava com QUALQUER menção de "cupom" no
# título, sem perguntar se o cupom era o ASSUNTO ou apenas um adorno de
# um produto. Duas evidências de que o cupom é COMPLEMENTO:
#
#   1. Vem após pontuação/conectivo:  "(cupom X)", "- use o cupom X",
#      ", cupom X", "com cupom X", "no cupom X".
#   2. Um PREÇO aparece ANTES dele:   "Air Fryer R$299 cupom AIR20"
#      → o produto é o sujeito; o cupom só barateia.
#
# Sutileza importante: em "Cupom R$50 OFF" o preço vem DEPOIS da palavra
# — é o VALOR DO DESCONTO, não o preço de um produto. Por isso a regra
# compara POSIÇÕES, e não a mera presença de "R$".
_RE_CUPOM_COMPLEMENTO = re.compile(
    r'(?:[(\[\-–—,]\s*|'
    r'\b(?:use|usando|utilize|aplique|com|no|na|c/|via|pelo)\s+(?:o\s+|a\s+)?)'
    r'(?:cupom|cupons|c[oó]digo|coupon)\b',
    re.I,
)
_RE_PRECO_TITULO = re.compile(r'R\$\s?\d[\d.,]*', re.I)


def _cupom_e_sujeito(titulo: str) -> bool:
    """O cupom é o SUJEITO do título (assunto), ou só um complemento?

    True  → "CUPOM Amazon 20% OFF", "Novo codigo liberado"
    False → "Echo Dot R$249 (cupom ECHO10)", "Fone JBL - use o cupom X"
    """
    m = _RE_TITULO_CUPOM.search(titulo)
    if not m:
        return False
    if _RE_CUPOM_COMPLEMENTO.search(titulo):
        return False
    mp = _RE_PRECO_TITULO.search(titulo)
    if mp and mp.start() < m.start():
        return False
    return True


def _item(linha: str, codigos=()) -> bool:
    """Linha de item de cupom: a forma "…: COD" (utils.cupom) ou a
    declaração de um dos códigos T0 da mensagem com marcador de
    desconto, qualquer que seja o separador. Sem `codigos`, só a forma."""
    return linha_e_item_de_cupom(linha) or linha_declara_cupom(linha, codigos)


def _eh_lista_cupons(texto: str, codigos=()) -> bool:
    """
    Detecta se o post é uma LISTA DE CUPONS (não um cupom único).
    Critério: 2+ linhas de item de cupom (ver _item).
    """
    linhas = texto.strip().split("\n")
    linhas_lista = sum(
        1 for l in linhas
        if _item(l, codigos)
    )
    return linhas_lista >= 2


def _eh_post_cupom(texto: str, codigos=()) -> bool:
    """
    Detecta se o post é 'tipo cupom' — onde o cupom é o ASSUNTO PRINCIPAL.

    Casos cobertos:
      a) palavra "cupom"/"cupons"/"código" no título
      b) título já é "R$ X OFF: CODIGO" / "X% OFF: CODIGO"
      c) 2+ linhas formato lista de cupons (delegada a _eh_lista_cupons)
      d) cashback nas primeiras linhas + código presente
      e) linha "X% Cashback ... : CODIGO" (mesmo sem palavra cupom)
      f) AGENDA de cupons: 2+ linhas de item por horário no corpo
         ("•19h - Cupom Surpresa"), com qualquer título

    Casos (d) e (e) cobrem cards Shopee com título genérico ("Leo Indica
    / Ofertas Insanas") + linha "🎟️ 50% Cashback ... : BRUIANHEZ10".

    `codigos` (T0 da mensagem): (b) e (c) reconhecem também a linha que
    declara um código com marcador de desconto, em qualquer formato
    ("… — COD"). Vazio: exatamente o comportamento anterior.
    """
    linhas = [l for l in texto.strip().split("\n") if l.strip()]
    if not linhas:
        return False
    titulo = linhas[0]

    # Caso (a) — C2: palavra "cupom" no título E sendo o SUJEITO.
    # Antes bastava a menção, o que lia "Fone JBL R$199 (cupom: DESC10)"
    # como post de cupom. Agora o cupom precisa ser o assunto, não adorno.
    if _cupom_e_sujeito(titulo):
        return True

    # Caso (b): título já é "R$ X OFF: CODIGO" / "X% OFF: CODIGO"
    if _item(titulo, codigos):
        return True

    # Caso (c): 2+ linhas formato lista (reusa _eh_lista_cupons)
    if _eh_lista_cupons(texto, codigos):
        return True

    # Caso (d): cashback presente nas primeiras 5 linhas + cupom
    # mencionado no texto inteiro
    primeiras = "\n".join(linhas[:5])
    if (_RE_CASHBACK_LINHA.search(primeiras)
            and _KW_CUPOM.search(texto)):
        return True

    # Caso (e): linha "X% Cashback ... : CODIGO" no formato KV
    for linha in linhas[:6]:
        if (_RE_CASHBACK_LINHA.search(linha)
                and re.search(r':\s*[A-Z0-9][A-Z0-9_-]{3,19}\b', linha)):
            return True

    # Caso (f): AGENDA de cupons por horário (ver _RE_ITEM_AGENDA)
    if _eh_agenda_de_cupons(linhas):
        return True

    return False


def _eh_post_cashback(texto: str, tem_sinal_cashback: bool) -> bool:
    """
    Detecta se o post é especificamente sobre cashback (sem cupom code).
    Combina o vocabulário genérico de cashback no título (universal)
    com o sinal derivado tem_sinal_cashback — vocabulário específico
    de plataforma, declarado pela própria plataforma e composto pelo
    registry. A dedup não conhece mais termos de marca diretamente.
    """
    linhas = [l for l in texto.strip().split("\n") if l.strip()]
    if not linhas:
        return False
    titulo = linhas[0]
    if _RE_TITULO_CASHBACK.search(titulo):
        return True
    return tem_sinal_cashback


def _eh_post_evento(texto: str, tem_host_campanha: bool) -> bool:
    """
    Detecta evento/campanha/roleta (sem ASIN, sem cupom claro).

    CONSUMO DE IDENTIDADE DERIVADA:
      Esta função NÃO reinterpreta o mapa de URLs. A identidade de
      campanha é derivada pela normalização — autoridade única dessa
      derivação — sobre as URLs afiliadas LONGAS, antes do
      encurtamento terminal. A deduplicação apenas consome o campo
      derivado tem_host_campanha.

    A detecção combina dois sinais independentes:
      - vocabulário de evento no texto, em duas famílias nomeadas:
        a interativa canônica (_KW_EVENTO, dono: estado_evento) e o
        resíduo local de calendário comercial — classificação de
        conteúdo, legítima nesta camada por operar sobre o texto;
      - presença de host de campanha: consumida do campo derivado.
    """
    if _KW_EVENTO.search(texto[:200]):
        return True
    if _RE_CALENDARIO_COMERCIAL.search(texto[:200]):
        return True
    return tem_host_campanha


def _extrair_pct_cashback(texto: str) -> str:
    """Extrai o percentual de cashback (ex: '30' de 'cashback 30%')."""
    primeiras = " ".join(texto.split("\n")[:5])
    m = _RE_PCT.search(primeiras)
    return m.group(1) if m else ""

def eh_lista_cupons(texto: str, codigos=()) -> bool:
    """O post é uma LISTA de cupons (2+ linhas de item de cupom)?"""
    return _eh_lista_cupons(texto, codigos)


def eh_post_cupom(texto: str, codigos=()) -> bool:
    """O assunto do post é um CUPOM (código promocional)? `codigos`: os
    T0 da mensagem (ver _eh_post_cupom)."""
    return _eh_post_cupom(texto, codigos)


def eh_post_cashback(texto: str, tem_sinal_cashback: bool) -> bool:
    """O assunto do post é CASHBACK (sem cupom code)?"""
    return _eh_post_cashback(texto, tem_sinal_cashback)


def eh_post_evento(texto: str, tem_host_campanha: bool) -> bool:
    """O assunto do post é uma CAMPANHA/EVENTO?"""
    return _eh_post_evento(texto, tem_host_campanha)


def extrair_pct_cashback(texto: str) -> str:
    """Percentual de cashback nas 5 primeiras linhas ('30' de '30%')."""
    return _extrair_pct_cashback(texto)


def buscar_calendario_comercial(texto: str) -> Optional[re.Match]:
    """Match do vocabulário de calendário comercial (black friday /
    esquenta) nos 200 primeiros chars. Devolve o MATCH — o consumidor
    precisa da posição (.start()) para ordenar candidatos —, nunca a
    regex, que permanece interna a este módulo."""
    return _RE_CALENDARIO_COMERCIAL.search(texto[:200])

