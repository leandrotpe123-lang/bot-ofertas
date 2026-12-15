"""
Pipeline — Papel semântico da linha.

Responsabilidade ÚNICA: dizer O QUE uma linha é dentro do post.
Devolve um PAPEL. Nunca devolve emoji, nunca devolve texto marcado,
nunca desenha nada.

Separação deliberada:
    papel.py     → o que a linha É        (semântica)
    montagem.py  → como a linha aparece   (paleta PAPEL → emoji)
    marcacao.py  → dialeto do Telegram    (código, escape, estilo)

Trocar um emoji da paleta não toca este módulo. Corrigir uma
classificação errada não toca a paleta. É essa fronteira que impede
o falso positivo de virar mudança visual acidental.

═══════════════════════════════════════════════════════════════════
INVARIANTES (contrato)
═══════════════════════════════════════════════════════════════════
I-P1  Camada pura. Sem I/O, sem estado, sem log, sem rede.

I-P2  A ORDEM das regras é a regra. Um mesmo texto casa mais de um
      vocabulário; quem decide é a precedência declarada em
      `classificar`. Reordenar é mudança de comportamento.

I-P3  CUPOM vence RESGATE. Provado por corpus: "Resgate todos os
      cupons desta página" é cupom; "Resgate aqui" é resgate. A
      presença de âncora de cupom decide, não o verbo.

I-P7  Ponteiro de resgate não repete cupom. "Resgate o cupom aqui:"
      aponta para um cupom já declarado — é RESGATE. Só quando a linha
      é ponteiro "aqui" E não traz benefício próprio; com benefício
      ("20% OFF") ou sem "aqui" ("do anúncio"), permanece CUPOM.

I-P4  Âncora forte, nunca verbo solto. Vocabulário só admite termo
      que identifique o papel sozinho. Verbo genérico ("acesse",
      "clique", "ative") classifica descrição livre como se fosse
      estrutura — é a origem histórica dos falsos positivos.

I-P5  Em dúvida, NENHUM. Linha não classificada não recebe emoji.
      Ausência é reversível; marca errada não.

I-P6  Não reconhece cupom. Vocabulário de identificação de código é
      soberania de utils.cupom. Aqui só existe o vocabulário que
      distingue o PAPEL da linha.

I-P9  Emoji da fonte é evidência de ÚLTIMO recurso. A montagem troca o
      emoji que o divulgador pôs pelo da paleta; para isso passa aqui o
      emoji que abria a linha (`emoji_origem`). Ele só decide quando
      NENHUMA regra textual decidiu, e só para as famílias declaradas em
      `_PAPEL_DO_EMOJI_ORIGEM` — o próprio divulgador marcou a linha como
      item de lista, aviso, cupom ou carrinho. Fora delas, I-P5 vale.
"""
from __future__ import annotations

import re
from typing import Optional

__all__ = [
    "TITULO", "PRECO", "CUPOM", "RESGATE", "LINK", "VARIANTE",
    "CARRINHO", "FRETE", "PARCELA", "AVISO", "GATILHO",
    "classificar", "eh_rotulo_curto",
]


# ─────────────────────────────────────────────────────────────────
# PAPÉIS
# ─────────────────────────────────────────────────────────────────
TITULO   = "titulo"
PRECO    = "preco"
CUPOM    = "cupom"
RESGATE  = "resgate"
LINK     = "link"
VARIANTE = "variante"
CARRINHO = "carrinho"
FRETE    = "frete"
PARCELA  = "parcela"
AVISO    = "aviso"
GATILHO  = "gatilho"


# ─────────────────────────────────────────────────────────────────
# VOCABULÁRIO
# ─────────────────────────────────────────────────────────────────

# Linha monetária: começa com valor — ou com o rótulo explícito dele
# ("Preço: R$ 44,85", "Por R$ 99").
_RE_PRECO = re.compile(
    r'^\s*(?:pre[çc]o\s*:?\s*|por\s*:?\s*)?r\$\s*[\d.,]+', re.I)

# Âncora FORTE de cupom: identifica o papel sozinha.
_RE_CUPOM_FORTE = re.compile(
    r'\b('
    r'cupom|'
    r'cupons|'
    r'c[oó]digo|'
    r'cashback|'
    r'\d+\s*%\s*off|'
    r'r\$\s*[\d.,]+\s*off|'
    r'off\s+em\s+r\$|'
    r'off\s+acima\s+de|'
    r'off\s+sem\s+m[ií]nimo|'
    r'limite\s*r\$'
    r')\b',
    re.I,
)

# Âncora FRACA: só classifica quando a linha não é monetária.
# "R$ 15 - Desconto na Finalização" é PREÇO, não cupom.
_RE_CUPOM_FRACA = re.compile(r'\bdesconto\b', re.I)

# Benefício próprio: percentual/valor de desconto declarado NA linha.
# É o que distingue uma linha que DECLARA um cupom de uma que só
# aponta para onde resgatá-lo.
_RE_BENEFICIO = re.compile(
    r'('
    r'\d+\s*%\s*off|'
    r'r\$\s*[\d.,]+\s*off|'
    r'off\s+em\s+r\$|'
    r'off\s+acima|'
    r'off\s+sem\s+m[ií]nimo|'
    r'limite\s*r\$'
    r')',
    re.I,
)

# Ponteiro de resgate "aqui": "Resgate ... aqui".
_RE_RESGATE_APONTA = re.compile(r'\bresgat\w*\b.*\baqui\b', re.I)

# Início estrutural: a linha COMEÇA com uma declaração de cupom
# (Cupom:, código, benefício "X% OFF"/"R$ Y OFF") ou com uma ação
# (Resgate...). Frase descritiva que apenas MENCIONA cupom no meio
# ("Shopee está dando cupom de 15% OFF...") começa com um sujeito e
# NÃO casa — deixa de ser cupom e vira texto livre (sem emoji,
# traço da origem preservado), como no canal de referência.
_RE_INICIO_ESTRUTURAL = re.compile(
    r'^[\s\-–—•·]*('
    r'cupom|cupons|c[oó]digo|voucher|cashback|'
    r'resgat\w*|'
    r'\d+\s*%\s*off|r\$\s*[\d.,]+\s*off|'
    r'ganhe\b'
    r')',
    re.I,
)

_RE_PARCELA = re.compile(r'\b\d+\s*x\s*sem\s+juros\b', re.I)

_RE_FRETE = re.compile(
    r'\b(frete\s+gr[aá]t(?:is)?|entrega\s+gr[aá]tis|sem\s+frete|frete\s+0'
    r'|frete\s+sem\s+m[ií]nimo)\b',
    re.I,
)

# Carrinho é RÓTULO, não palavra. "Carrinho: https://..." é carrinho, e
# também "-Link carrinho:" e "Prepare seu carrinho:". "Carrinho de Bebê
# Galzerano - R$ 199" é produto: depois do rótulo só pode vir ":", URL
# ou o fim da linha.
_RE_CARRINHO = re.compile(
    r'^[\s\-–—•·]*(?:link\s+(?:do\s+|de\s+)?|prepare\s+(?:o\s+|seu\s+)?)?'
    r'carrinho\s*:?\s*(?:https?://|$)', re.I)

_RE_RESGATE = re.compile(
    r'\b(resgate|resgatar|lista|teste\s+aqui|pegue\s+aqui|use\s+o\s+cupom)\b',
    re.I,
)

_RE_LINK = re.compile(
    r'\b(link\s+(?:produto|oferta|do\s+produto|da\s+oferta)|veja\s+aqui)\b'
    r'|^[\s\-–—•·]*link\s*:',
    re.I,
)

_RE_AVISO = re.compile(r'^\s*(importante|aten[çc][ãa]o|aviso)\b', re.I)

# Condição de uso / instrução — o que o canal de referência marca com ⚠️
# ("⚠️ Após entrar no link no APP, vá na guia..."). Âncora de INÍCIO
# (traço de origem aceito) e linha SEM benefício próprio: "Só no app:
# 10% OFF em Construção" é cupom de uma lista, não aviso.
_RE_CONDICAO = re.compile(
    r'^[\s\-–—•·]*(?:'
    r'(?:somente|apenas|s[óo])\s+(?:no|na|nos|pelo|pela|para|com|via|em)\s'
    r'|exclusivo\s+(?:no|na|para|pelo|pela|com|via|em)\s'
    r'|ap[óo]s\s+(?:entrar|acessar|abrir)\b'
    r'|v[áa]lido\s+(?:para|somente|apenas|s[óo]|at[ée])\b'
    r'|tutorial\b|passo\s+a\s+passo\b'
    r')',
    re.I,
)

# Variante de um mesmo produto. Separadores aceitos entre rótulo e
# preço: "-", "–", "=", ":". A âncora r\$ após o separador impede
# linha estrutural com ":" (Cupom:, Resgate aqui:) de casar.
_RE_VARIANTE = re.compile(
    r'^(\d+\/\d+\s*gb|\d+\/\d+|[a-zà-ÿ0-9\s\-\+]{2,50}\s*[-–=:]\s*r\$)',
    re.I,
)

_RE_URL = re.compile(r'https?://')

# Prazo: ação com hora-limite ("Resgate até às 23h59 e use após
# meia-noite", "Válido até 14h"). É condição (⚠️), não o ponteiro de
# resgate — o verbo "resgate" sozinho levava ao ✅.
_RE_PRAZO = re.compile(
    r'^[\s\-–—•·]*(?:resgat\w*|v[áa]lid\w*|use|aproveit\w*)\b.*?'
    r'\bat[ée]\s+(?:[àa]s\s+)?\d{1,2}\s*h',
    re.I,
)

# Passo numerado da fonte ("1. Entre no APP", "4) Resgate o cupom"). A
# numeração É a estrutura que o divulgador escolheu: o passo fica texto,
# igual aos outros passos — o vocabulário de dentro ("Resgate") não pode
# dar emoji a um passo e não aos demais. Exige "." ou ")" logo após o
# número: "2 Pacotes de fralda" e "10x sem juros" não são passo.
_RE_PASSO = re.compile(r'^\s*\d{1,2}[.)]\s+\S')

# Item de lista com preço, rótulo livre: "Panela Midea 6L 127V = R$ 287
# (PIX)", "Monitor 27" Fhd - R$ 551". Mesma guarda de contexto da
# _RE_VARIANTE (lista de preços ou link logo abaixo); o separador exige
# espaço antes, para "R$" colado em palavra não casar.
_RE_ITEM_COM_PRECO = re.compile(r'^.{2,160}?\s[=–-]\s*r\$\s*\d', re.I)

# Rótulo CURTO de opção ("Cinza", "-Monitor", "Tam. 40") — 1 a 3
# palavras, sem ":" final, sem valor. Só é variante quando a montagem
# provou que o post é uma LISTA desses rótulos (`em_lista`: dois ou mais
# rótulos curtos, cada um com o link logo abaixo).
_RE_ROTULO_CURTO = re.compile(
    r'^[\-–—•·]?\s*[a-zà-ÿ][\wà-ÿ.+/]*(?:\s+[\wà-ÿ.+/]+){0,2}$', re.I)

# I-P9 — famílias de emoji da ORIGEM que declaram o papel da linha.
# Chave sem seletor de variação (U+FE0F/U+FE0E).
_PAPEL_DO_EMOJI_ORIGEM = {
    **dict.fromkeys("🔹🔸🔷🔶▪▫◾◽◼◻⬛⬜●○◆◇➖•", "variante"),
    **dict.fromkeys("⚠ℹ❗❕‼🚨📢📣🔔⛔🚫", "aviso"),
    **dict.fromkeys("🎟🎫🏷", "cupom"),
    "🛒": "carrinho",
    "🚚": "frete",
    "💳": "parcela",
    **dict.fromkeys("💵💰💲", "preco"),
    # ⬇ é o emoji do link na paleta (decisão do dono, 15/12/2026): o post
    # que volta como fonte (grupo de teste) mantém o papel. 🛍 era o de
    # antes e segue reconhecido.
    **dict.fromkeys("⬇🛍🔗", "link"),
}

# Vocabulário de emoji da ORIGEM — usado só para detectar que o
# divulgador já marcou o título ele mesmo (ver GATILHO).
_RE_EMOJI = re.compile(
    r"[\U0001F300-\U0001FAFF\U00002600-\U000027BF"
    r"\U0001F900-\U0001F9FF\u2B50\u2B55]"
)


def eh_rotulo_curto(linha: str) -> bool:
    """A linha tem a FORMA de rótulo curto de opção (ver _RE_ROTULO_CURTO).
    A montagem conta esses rótulos para provar `em_lista`."""
    return bool(_RE_ROTULO_CURTO.match((linha or "").strip()))


# ─────────────────────────────────────────────────────────────────
# CLASSIFICAÇÃO
# ─────────────────────────────────────────────────────────────────
def classificar(
    linha: str,
    eh_titulo: bool,
    is_multi: bool = False,
    proxima_linha: str = "",
    proxima_conteudo: str = "",
    emoji_origem: str = "",
    em_lista: bool = False,
) -> Optional[str]:
    """Devolve o papel da linha, ou None quando não há classificação.

    A ORDEM abaixo é o contrato (I-P2). Cada bloco só é alcançado
    quando os anteriores não casaram.
    """
    l = (linha or "").strip()

    if not l:
        return None

    # ── GATILHO ────────────────────────────────────────────────
    # Linha de urgência que o divulgador escreve ACIMA do título
    # ("-PREÇÃO, ainda tem!", "-Liberado para resgate").
    # Só é reconhecida quando a próxima linha de conteúdo já traz
    # emoji da origem — ou seja, o título real já está marcado e
    # esta linha não pode ser ele. Fora dessa condição, a primeira
    # linha continua sendo o título, como sempre foi.
    if eh_titulo and _RE_EMOJI.search(proxima_conteudo or ""):
        return GATILHO

    # ── TÍTULO ─────────────────────────────────────────────────
    if eh_titulo:
        return TITULO

    # ── PASSO NUMERADO ─────────────────────────────────────────
    # Antes de tudo: o vocabulário de dentro do passo não classifica.
    if _RE_PASSO.match(l):
        return None

    # ── AVISO ──────────────────────────────────────────────────
    # Antes de CUPOM: "Importante! Aplique os Cupons..." é aviso,
    # apesar de conter âncora de cupom. A âncora é o INÍCIO da
    # linha, o que a torna estreita o bastante para vir primeiro.
    if _RE_AVISO.match(l):
        return AVISO

    if _RE_CONDICAO.match(l) and not _RE_BENEFICIO.search(l):
        return AVISO

    if _RE_PRAZO.match(l) and not _RE_BENEFICIO.search(l):
        return AVISO

    # ── CARRINHO ───────────────────────────────────────────────
    if _RE_CARRINHO.match(l):
        return CARRINHO

    # ── PARCELAMENTO ───────────────────────────────────────────
    # Só a linha do PARCELAMENTO ("10x sem juros", "ou 12x de R$ 99 sem
    # juros"). A que COMEÇA com o valor é o preço do produto, mesmo
    # parcelado ("R$ 3171 em 12x sem juros") — no canal de referência ela
    # leva o emoji de preço. Por isso a guarda de _RE_PRECO.
    if _RE_PARCELA.search(l) and not _RE_PRECO.match(l):
        return PARCELA

    # ── FRETE ──────────────────────────────────────────────────
    if _RE_FRETE.search(l):
        return FRETE

    # ── CUPOM (âncora forte + início estrutural) ───────────────
    # ANTES de RESGATE (I-P3). Exige âncora de cupom E que a linha
    # COMECE como declaração/ação estrutural — frase descritiva que
    # só menciona cupom no meio não é capturada (I-P8).
    if _RE_CUPOM_FORTE.search(l) and _RE_INICIO_ESTRUTURAL.match(l):

        # Exceção (I-P7): ponteiro de resgate "Resgate o cupom aqui:"
        # menciona cupom mas NÃO declara benefício próprio — ele aponta
        # para um cupom declarado noutra linha. É RESGATE, não repete o
        # 🎟. A âncora "aqui" + ausência de benefício é o que separa de
        # "Resgate cupom 20% OFF aqui:" (tem benefício → CUPOM) e de
        # "Resgate todos os cupons desta página:" (não é ponteiro
        # "aqui" → CUPOM).
        if _RE_RESGATE_APONTA.search(l) and not _RE_BENEFICIO.search(l):
            return RESGATE

        return CUPOM

    # ── PREÇO ──────────────────────────────────────────────────
    # Depois da âncora forte, antes da fraca: linha monetária com
    # a palavra "desconto" é preço.
    if _RE_PRECO.search(l):
        return PRECO

    # ── CUPOM (âncora fraca) ───────────────────────────────────
    if _RE_CUPOM_FRACA.search(l):
        return CUPOM

    # ── RESGATE ────────────────────────────────────────────────
    if _RE_RESGATE.search(l):
        return RESGATE

    # ── LINK DO PRODUTO ────────────────────────────────────────
    if _RE_LINK.search(l):
        return LINK

    # ── VARIANTE ───────────────────────────────────────────────
    if is_multi and _RE_VARIANTE.search(l):
        return VARIANTE

    if _RE_VARIANTE.search(l) and _RE_URL.search(proxima_linha or ""):
        return VARIANTE

    if (is_multi or _RE_URL.match((proxima_linha or "").strip())) \
            and _RE_ITEM_COM_PRECO.search(l):
        return VARIANTE

    if em_lista and _RE_ROTULO_CURTO.match(l) \
            and _RE_URL.match((proxima_linha or "").strip()):
        return VARIANTE

    # ── EMOJI DA ORIGEM (I-P9) — último recurso ────────────────
    base = (emoji_origem or "").replace("\ufe0f", "").replace("\ufe0e", "")[:1]
    return _PAPEL_DO_EMOJI_ORIGEM.get(base)
