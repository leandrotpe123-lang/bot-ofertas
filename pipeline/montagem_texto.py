"""Camada 5 — Montagem / Renderização do TEXTO publicável.

Responsabilidade ÚNICA: transformar o texto normalizado no texto
publicável — paleta papel→emoji, atribuição de emoji, dedup visual de
cupom, render de URL, remoção do estilo da fonte e layout dos links.

PADRÃO VISUAL (decisão do dono, 28/11/2026 — referência: Samuel Felipe
Promoções; medido sobre o corpus real dos canais monitorados):
  · SEM negrito. O estilo (negrito/itálico) da fonte é removido; código
    (crase) e URL ficam intactos (utils.marcacao.sem_estilo).
  · Emoji é da PALETA, nunca da fonte: o emoji que abre ou fecha a linha
    na origem sai, e a linha recebe o da paleta pelo papel. O emoji da
    fonte só serve de evidência quando o papel não decide (papel I-P9).
  · Link colado: o link logo abaixo da linha a que pertence, sem linha
    em branco — EXCETO quando colar mudaria de quem o link parece ser
    (ver `_colar_links`).

NÃO obtém imagem, NÃO faz download, NÃO conhece o cliente Telethon:
isso é pipeline.montagem_imagem. Não importa aquele módulo, nem é
importado por ele.

Camada SÍNCRONA e sem I/O: zero asyncio, zero io, zero rede.

Consome as autoridades, nunca as duplica:
  - pipeline.papel  : o que a linha É (classificação)
  - utils.cupom     : o que é cupom
  - utils.marcacao  : o dialeto de apresentação do Telegram

Extraído de pipeline.montagem sem qualquer alteração de comportamento.
"""
from __future__ import annotations

import re

from typing import Dict, List, Optional

from logger import log_enr
from pipeline.mensagem_normalizada import MensagemNormalizada
from utils.cupom import _KW_CUPOM
from utils import marcacao
from pipeline import papel

# ═══════════════════════════════════════════════════════════════════
# SISTEMA SEMÂNTICO PROFISSIONAL DE EMOJIS
#
# Filosofia:
#   • emoji FIXO por semântica
#   • consistência visual absoluta
#   • prioridade contextual
#   • baixo risco arquitetural
#   • compatibilidade retroativa
#   • contexto de bloco
#   • zero dependência de IA
#
# Resultado:
#   • aparência humana/profissional
#   • leitura ultra rápida
#   • padrão visual forte
#   • baixo ruído visual
# ═══════════════════════════════════════════════════════════════════


# ─────────────────────────────────────────────────────────────────
# EMOJIS FIXOS
# ─────────────────────────────────────────────────────────────────

# ─────────────────────────────────────────────────────────────────
# PALETA — PAPEL → EMOJI
#
# Ratificada contra o corpus do canal de referência. Trocar um emoji
# é editar esta tabela: a classificação vive em pipeline.papel e não
# é tocada. Papel sem entrada aqui não recebe emoji.
#
# LINK: a setinha ⬇️ aponta para o link da linha de baixo, em toda loja
# (decisão do dono, 15/12/2026: no lugar da sacolinha 🛍). É o mesmo
# emoji do rótulo que a Shopee declara (plataformas/shopee).
# ─────────────────────────────────────────────────────────────────
_EMOJI_POR_PAPEL: Dict[str, str] = {
    papel.TITULO:   "🔥",
    papel.PRECO:    "💵",
    papel.CUPOM:    "🎟",
    papel.RESGATE:  "✅",
    papel.PARCELA:  "💳",
    papel.LINK:     "⬇️",
    papel.VARIANTE: "🔹",
    papel.CARRINHO: "🛒",
    papel.FRETE:    "🚚",
    papel.AVISO:    "⚠️",
    papel.GATILHO:  "",
}


# ─────────────────────────────────────────────────────────────────
# REGEX
# PRIORIDADE IMPORTA
# ─────────────────────────────────────────────────────────────────

_KW_PRECO = re.compile(
    r'^\s*r\$\s*[\d.,]+',
    re.I,
)

_RE_LIXO_PREF = re.compile(
    r'^\s*[-:•|]\s*(?:MG|AMZ)\s*[-:•]?\s*',
    re.I,
)

_RE_ANUNCIO = re.compile(
    r'^\s*[-#]?\s*(?:an[uú]ncio|publicidade|patrocinado)\s*$',
    re.I,
)

# Bullet de origem (traço/ponto) que alguns canais colam antes de
# linhas estruturais ("-Resgate", "-Link produto"). Removido APENAS
# quando um emoji é prefixado — assim gatilho ("-PREÇÃO, ainda tem!")
# e specs ("-i5 1334U...") preservam o traço.
_RE_BULLET_PREFIXO = re.compile(r'^\s*[-–—•·]\s*')

# ─────────────────────────────────────────────────────────────────
# EMOJI DA ORIGEM
#
# O emoji que o divulgador pôs no INÍCIO ou no FIM da linha é
# decoração dele e sai: a linha recebe o emoji da paleta pelo papel.
# Emoji no MEIO da linha é conteúdo e fica ("vá na guia 🇧🇷 Do Brasil").
#
# Faixas = pictogramas de apresentação emoji. Ficam DE FORA, de
# propósito:
#   · dígitos, # e * — o Unicode os classifica como "Emoji" (base de
#     keycap), e removê-los apagaria "R$ 279"; por isso o keycap
#     "1️⃣" também fica (a base é o dígito);
#   · letras de bandeira (U+1F1E6–U+1F1FF) — bandeira é conteúdo;
#   · © ® ™ ° • – — são texto.
# ─────────────────────────────────────────────────────────────────
_EMOJI_BASE = (
    "\U0001F000-\U0001F1E5"   # peças, cartas e alfanuméricos fechados (🆕)
    "\U0001F200-\U0001FAFF"   # pictogramas, rostos, transporte, tons de pele
    "\u2600-\u27BF"           # símbolos e dingbats (⚠ ✅ ❌ ➡ ➕)
    "\u2B00-\u2BFF"           # setas e estrelas (⬇ ⭐ ⭕)
    "\u2190-\u21FF"           # setas (↓ ↪)
    "\u25A0-\u25FF"           # formas geométricas (▪ ◾ ●) — marcadores
    "\u231A\u231B\u2328\u23CF\u23E9-\u23F3\u23F8-\u23FA"  # ⌚ ⏰ ⏳
    "\u203C\u2049\u2139\u3030\u303D\u3297\u3299"           # ‼ ⁉ ℹ
)
_EMOJI_UNIDADE = f"[{_EMOJI_BASE}][\uFE0E\uFE0F]?"
_RE_EMOJI_INICIO = re.compile(f"^\\s*(?:{_EMOJI_UNIDADE}\\s*)+")
_RE_EMOJI_FIM = re.compile(f"(?:\\s*{_EMOJI_UNIDADE})+\\s*$")
_RE_EMOJI_UM = re.compile(_EMOJI_UNIDADE)


def _separar_emoji_origem(linha: str):
    """(linha sem o emoji de início/fim da origem, emoji que a abria).

    O emoji devolvido é o PRIMEIRO da sequência de abertura — é ele que
    declara o papel quando o divulgador o escolheu (papel I-P9)."""
    m = _RE_EMOJI_INICIO.match(linha)
    emoji = ""
    if m:
        primeiro = _RE_EMOJI_UM.search(m.group(0))
        emoji = primeiro.group(0) if primeiro else ""
        linha = linha[m.end():]
    linha = _RE_EMOJI_FIM.sub("", linha)
    return linha.strip(), emoji


# Trecho de URL: o da regra única (utils.marcacao), o mesmo da ingestão e
# do filtro de blocos — é a mesma URL que o mapa de conversão indexa.
_RE_URL_RENDER = marcacao.RE_URL_TEXTO

# ─────────────────────────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────────────────────────

def _contar_produtos(texto: str) -> int:
    return sum(1 for l in texto.splitlines() if _KW_PRECO.search(l))


def _proteger_url_md(url: str) -> str:
    """
    Protege URLs contra interpretação de Markdown do Telegram.
    """

    return marcacao.proteger_url(url)


def _url_publicada(trecho: str, mapa: Dict[str, str], so_url: bool = False) -> str:
    """O trecho de URL como vai ao ar: a URL REAL (utils.marcacao — a mesma
    que a ingestão entregou ao resolvedor, logo a chave do mapa) trocada
    pela convertida, e o resto atrás dela — pontuação da frase e estilo da
    fonte. Sem conversão no mapa, a URL real fica (não há outra).

    Linha que é SÓ link não passa por `sem_estilo` depois: o resto é
    limpo aqui ("**" sai, "!" e "~~" ficam)."""
    url, resto = marcacao.url_do_texto(trecho)
    publicada = _proteger_url_md(mapa.get(url, url))
    return publicada + (marcacao.sem_estilo(resto) if so_url else resto)

# ─────────────────────────────────────────────────────────────────
# MOTOR SEMÂNTICO PROFISSIONAL
# ─────────────────────────────────────────────────────────────────

def _papel_linha(
    linha: str,
    eh_titulo: bool,
    is_multi: bool = False,
    proxima_linha: str = "",
    proxima_conteudo: str = "",
    emoji_origem: str = "",
    em_lista: bool = False,
) -> Optional[str]:
    """Adaptador puro: o papel da linha JÁ SEM o emoji da origem.

    NÃO classifica. A autoridade sobre o que a linha é pertence a
    pipeline.papel; aqui só se repassa o que ela precisa."""
    l = (linha or "").strip()
    if not l:
        return None
    return papel.classificar(
        l,
        eh_titulo=eh_titulo,
        is_multi=is_multi,
        proxima_linha=proxima_linha,
        proxima_conteudo=proxima_conteudo,
        emoji_origem=emoji_origem,
        em_lista=em_lista,
    )


def _em_lista(linhas: List[str]) -> bool:
    """O post é uma LISTA de opções? Dois ou mais rótulos curtos, cada um
    com o link na linha de baixo ("Cinza ⏎ link ⏎ Amarelo ⏎ link"). É a
    prova estrutural que habilita o papel de variante para rótulo curto
    (papel.eh_rotulo_curto) — um rótulo solto antes de link não é."""
    pares = 0
    for i in range(len(linhas) - 1):
        atual, _ = _conteudo(linhas[i])
        prox = _vista(linhas[i + 1])
        if (atual and papel.eh_rotulo_curto(atual)
                and _RE_URL_RENDER.match(prox)
                and not _RE_URL_RENDER.sub("", prox).strip()):
            pares += 1
    return pares >= 2


def _crases(
    linha: str,
    eh_titulo: bool = False,
    cupons: List[str] = (),
) -> str:

    if eh_titulo:
        return linha

    # A AUTORIDADE do que é cupom é utils.cupom (MB: soberania do
    # módulo). A montagem NÃO reconhece cupom e NÃO conhece o dialeto
    # do Telegram: CONSOME a lista já derivada pela normalização e
    # entrega os literais a utils.marcacao, que aplica a apresentação.
    #
    # Não re-extrai por linha. A extração por linha dependia de a
    # palavra-chave estar NAQUELA linha — em lista de cupons ela está
    # só no título, e nenhum código recebia crase. marcacao.codigo já
    # marca apenas o que existir literalmente na linha, então receber
    # a lista inteira é seguro e é o fato derivado, não uma segunda
    # derivação.
    return marcacao.codigo(linha, cupons)

# ─────────────────────────────────────────────────────────────────
# LAYOUT — LINK COLADO (padrão Samuel Felipe Promoções)
# ─────────────────────────────────────────────────────────────────
# Uma linha publicada: texto, papel (None = sem papel) e o tipo de URL.
_VAZIA = "vazia"
_SO_URL = "so_url"

# Papéis que são RÓTULO de um link: o link que vem logo depois deles é
# DELES (o resgate, o carrinho, a variante). Linha que termina em ":"
# também é rótulo ("🎟 Resgate todos os cupons desta página:").
_PAPEIS_ROTULO = frozenset({
    papel.RESGATE, papel.CARRINHO, papel.LINK, papel.VARIANTE, papel.AVISO,
})


def _eh_rotulo(item) -> bool:
    texto, p, _ = item
    return p in _PAPEIS_ROTULO or texto.rstrip().endswith(":")


def _aceita_link_solto(bloco) -> bool:
    """O bloco de cima pode receber, sem linha em branco, um bloco que é
    SÓ de links?

    A linha em branco só sai quando colar NÃO muda de quem o link parece
    ser. O caso que governa (Fada Promoções, Shopee):

        🎟 Resgate todos os cupons desta página:
        https://…  ← o link do RESGATE
                   ← esta linha é a única coisa que separa os dois
        https://…  ← o link do PRODUTO, sem rótulo

    Regras (sobre a ÚLTIMA linha do bloco de cima):
      · título (ou gatilho)       → não: o post abre com título + linha
      · texto com URL na linha    → não: aquele link é da linha
      · URL sozinha               → só se o dono dela for o produto: a
        linha de texto mais próxima acima não é rótulo (preço, cupom).
        Bloco só de links não tem dono provado → não.
      · texto (preço, cupom, rótulo, livre) → sim: o link solto é dele.
    """
    texto, p, url = bloco[-1]
    if p in (papel.TITULO, papel.GATILHO):
        return False
    if url == _SO_URL:
        dono = next((it for it in reversed(bloco) if it[2] != _SO_URL), None)
        return dono is not None and not _eh_rotulo(dono) \
            and dono[1] not in (papel.TITULO, papel.GATILHO)
    if url:
        return False
    return True


# ─────────────────────────────────────────────────────────────────
# RÓTULO PADRÃO DO LINK DE PRODUTO (Shopee, decisão do dono 15/12/2026)
#
# A plataforma DECLARA o rótulo (contrato: rotulo_link_produto) e a
# normalização diz, por link, qual é o de PRODUTO
# (norm.rotulos_link_produto). Aqui só se decide ONDE ele cabe, sem apagar
# informação: com UM link de produto no post; troca só rótulo PURO; o link
# colado embaixo de outro rótulo (cupom, resgate, aviso) é dele e fica.
# ─────────────────────────────────────────────────────────────────

def _rotulo_do_link(trecho: str, rotulos: Dict[str, str]) -> str:
    """O rótulo padrão do link de PRODUTO deste trecho, ou "". A chave é a
    URL REAL (utils.marcacao), a mesma do mapa."""
    if not rotulos:
        return ""
    url, _ = marcacao.url_do_texto(trecho)
    return rotulos.get(url, "")


# O rótulo de link que a fonte escreve, e NADA mais: "Link produto:",
# "Link do produto", "Link da oferta:", "Link:", "Veja aqui:". O papel LINK
# sozinho não basta: ele também vale para frase com "link do produto" no
# meio ("Clique no link do produto e garanta o seu…") e para a linha que a
# fonte marcou com 🔗/🛍/⬇️ ("🔗 Oferta relâmpago") — informação.
_RE_ROTULO_LINK_PURO = re.compile(
    r'^(?:link(?:\s+(?:d[oa]\s+)?(?:produto|oferta))?|veja\s+aqui)\s*:?$',
    re.I,
)


def _rotulo_puro(item) -> bool:
    """A linha é SÓ o rótulo de um link — "Link produto:" (papel LINK) ou
    um nome curto com dois-pontos ("Controle :", "Coleira:", "🔗 Compre
    aqui:") —, e trocá-la não apaga informação. Cupom, preço, resgate,
    carrinho e aviso nunca."""
    texto, p, url = item
    if url:
        return False
    if p not in (None, papel.VARIANTE, papel.LINK):
        return False
    base, _ = _separar_emoji_origem((texto or "").strip())
    base = _RE_BULLET_PREFIXO.sub("", base).strip()
    if p == papel.LINK and _RE_ROTULO_LINK_PURO.match(base):
        return True
    if not base.endswith(":"):
        return False
    nome = base[:-1].strip()
    return bool(nome) and papel.eh_rotulo_curto(nome)


def _padronizar_link_produto(saida: list, produtos: Dict[int, str]) -> list:
    """O link de produto (índice → rótulo da plataforma) com o rótulo padrão
    na linha de cima, num bloco próprio. Só com UM link de produto no post
    (com vários — sabores, variantes —, o nome de cada um fica)."""
    if len(produtos) != 1:
        return saida
    (i, rotulo), = produtos.items()
    novo = (rotulo, papel.LINK, "")
    ant = saida[i - 1] if i > 0 else None
    if ant is None or ant[2] == _VAZIA:
        return saida[:i] + [novo] + saida[i:]
    if _rotulo_puro(ant):
        antes = saida[:i - 1]
        if antes and antes[-1][2] != _VAZIA:
            antes = antes + [("", None, _VAZIA)]
        return antes + [novo] + saida[i:]
    if _eh_rotulo(ant) and not (ant[1] == papel.VARIANTE
                                and not ant[0].rstrip().endswith(":")):
        return saida              # o link é do rótulo de cima (cupom, resgate…): fica
    # conteúdo (título, preço, a descrição do item com preço — "🔹 … = R$ 720"):
    # a linha fica, e o rótulo abre o bloco do link
    return saida[:i] + [("", None, _VAZIA), novo] + saida[i:]


def _colar_links(itens) -> str:
    """Junta as linhas em blocos (separados por UMA linha em branco) e
    cola no bloco de cima o bloco que é só de links, quando
    `_aceita_link_solto` permite. Nunca reordena nem apaga linha de
    conteúdo: só remove linha em branco."""
    blocos, atual = [], []
    for it in itens:
        if it[2] == _VAZIA:
            if atual:
                blocos.append(atual)
                atual = []
            continue
        atual.append(it)
    if atual:
        blocos.append(atual)

    saida = []
    for bloco in blocos:
        so_links = all(it[2] == _SO_URL for it in bloco)
        if so_links and saida and _aceita_link_solto(saida[-1]):
            saida[-1] = saida[-1] + bloco
        else:
            saida.append(bloco)
    return "\n\n".join("\n".join(it[0] for it in b) for b in saida)


# ─────────────────────────────────────────────────────────────────
# MONTAGEM DE TEXTO
# ─────────────────────────────────────────────────────────────────

def _vista(linha: str) -> str:
    """A linha como as perguntas de FORMA a veem ("é só um link?"): esquema
    junto e sem estilo — a URL é a mesma da ingestão (utils.marcacao)."""
    return marcacao.sem_estilo(marcacao.juntar_esquema(linha or "")).strip()


def _conteudo(linha: str) -> tuple:
    """A linha como a classificação a vê: sem estilo e sem o emoji de
    início/fim da origem."""
    return _separar_emoji_origem(marcacao.sem_estilo(linha or "").strip())


def montar_texto(norm: MensagemNormalizada) -> str:

    mapa = {
        **norm.mapa,
        **{u: u for u in norm.preservar},
    }

    linhas = norm.texto_limpo.split("\n")

    is_multi = _contar_produtos(norm.texto_limpo) >= 2

    em_lista = _em_lista(linhas)

    # (texto publicado, papel, url) — url: _VAZIA, _SO_URL, "inline" ou ""
    saida: List[tuple] = []

    primeiro = True

    cupons_vistos: set = set()

    # [Shopee] índice do item que é o link de PRODUTO → rótulo padrão
    rotulos = getattr(norm, "rotulos_link_produto", None) or {}
    produtos: Dict[int, str] = {}

    total_linhas = len(linhas)

    for idx, linha in enumerate(linhas):

        l = linha.strip()

        proxima_linha  = _vista(linhas[idx + 1]) if idx + 1 < total_linhas else ""

        if not l:
            saida.append(("", None, _VAZIA))
            continue

        if _RE_ANUNCIO.match(marcacao.sem_estilo(l)):
            continue

        l = _RE_LIXO_PREF.sub("", l).strip()

        if not l:
            continue

        # Link que a fonte formatou só no esquema ("**https**://x"): sem
        # isso a URL nem é vista e a de origem iria ao ar sem conversão.
        l = marcacao.juntar_esquema(l)

        urls_na_linha = _RE_URL_RENDER.findall(l)

        sem_urls = _RE_URL_RENDER.sub("", l).strip()

        # ─────────────────────────────────────────────
        # Linha só URL
        # ─────────────────────────────────────────────
        if urls_na_linha and not sem_urls:

            for u in urls_na_linha:

                rotulo = _rotulo_do_link(u, rotulos)
                if rotulo:
                    produtos[len(saida)] = rotulo
                saida.append((_url_publicada(u, mapa, so_url=True), None, _SO_URL))

            continue

        # ─────────────────────────────────────────────
        # URL inline
        # ─────────────────────────────────────────────
        l = _RE_URL_RENDER.sub(
            lambda m: _url_publicada(m.group(0), mapa), l).strip()

        # Estilo da fonte sai DEPOIS da troca de URL: a busca no mapa usa
        # a URL exatamente como a ingestão a capturou (mesma conversão de
        # sempre) e o link publicado já é o convertido, protegido aqui.
        l = marcacao.sem_estilo(l).strip()

        if not l:
            continue

        # Linha que, sem estilo, ficou só URL (fonte com "**https://…**").
        so_url = not _RE_URL_RENDER.sub("", l).strip()
        if so_url:
            if len(urls_na_linha) == 1 and _rotulo_do_link(urls_na_linha[0], rotulos):
                produtos[len(saida)] = _rotulo_do_link(urls_na_linha[0], rotulos)
            saida.append((l, None, _SO_URL))
            continue

        # ─────────────────────────────────────────────
        # Deduplicação de cupom
        # ─────────────────────────────────────────────
        if _KW_CUPOM.search(l):

            # A AUTORIDADE do que é cupom é utils.cupom (MB: soberania
            # do módulo). A montagem NÃO reconhece cupom — ela apenas
            # evita repetir visualmente o mesmo código no mesmo post.
            #
            # CONSOME o fato já derivado (`norm.cupons`) em vez de
            # reextrair da linha. Reextrair aqui sempre devolveria
            # vazio: a extração é T0, e a entidade de código vive na
            # MENSAGEM, não na linha solta. É o mesmo princípio que
            # `_crases` já segue logo abaixo — uma única derivação,
            # feita na normalização, consumida na apresentação.
            codigos = [c for c in norm.cupons if c in l.upper()]

            novos = [c for c in codigos if c not in cupons_vistos]

            # Só suprime quando há cupom REAL e TODOS já foram
            # renderizados antes. Sem cupom reconhecido, a linha é
            # preservada: em dúvida, apresentação nunca apaga.
            if codigos and not novos:

                log_enr.debug(
                    f"🔁 [MONTAGEM] Cupom repetido suprimido: {l[:60]}"
                )

                continue

            cupons_vistos.update(novos)
        eh_titulo = primeiro

        l = _crases(
            l,
            eh_titulo=eh_titulo,
            cupons=norm.cupons,
        )

        # Emoji da origem sai; a linha recebe o da paleta pelo papel.
        l, emoji_origem = _separar_emoji_origem(l)
        if not emoji_origem and l.startswith("•"):
            # "•" é marcador de lista da fonte (o "-" não: a Promotom o
            # usa em tudo). Vale como evidência de item (papel I-P9).
            emoji_origem = "•"

        if not l:
            # Linha que era só decoração ("🔥🔥🔥", "➖➖➖").
            continue

        # GATILHO (papel) só existe quando a linha de cima do título NÃO
        # tinha emoji e a seguinte, sim, mas esta não tem papel próprio:
        # "-PREÇÃO, ainda tem!" ⏎ "🔥 Produto". Se a seguinte tem papel
        # ("💵 R$ 99"), ela não é título — esta é.
        proxima_conteudo = ""
        if eh_titulo and not emoji_origem:
            proxima_conteudo = next(
                (x.strip() for x in linhas[idx + 1:] if x.strip()), "")
            prox_l, prox_emoji = _conteudo(proxima_conteudo)
            if not prox_emoji or _papel_linha(
                    prox_l, eh_titulo=False, is_multi=is_multi,
                    emoji_origem=prox_emoji) is not None:
                proxima_conteudo = ""

        p = _papel_linha(
            l,
            eh_titulo=eh_titulo,
            is_multi=is_multi,
            proxima_linha=proxima_linha,
            proxima_conteudo=proxima_conteudo,
            emoji_origem=emoji_origem,
            em_lista=em_lista,
        )

        emoji = _EMOJI_POR_PAPEL.get(p) or None

        if emoji:
            l = _RE_BULLET_PREFIXO.sub("", l)
            l = f"{emoji} {l}"

        # Depois do gatilho, o título é a próxima linha de conteúdo.
        primeiro = (p == papel.GATILHO)

        tem_url = "inline" if _RE_URL_RENDER.search(l) else ""
        do_produto = [u for u in urls_na_linha if _rotulo_do_link(u, rotulos)]
        so_rotulo = _RE_URL_RENDER.sub("", l).strip()
        if (tem_url and len(urls_na_linha) == 1 and len(do_produto) == 1
                and _rotulo_puro((so_rotulo, p, ""))):
            # "-Link produto: <link>" → o rótulo e o link em linhas próprias
            saida.append((so_rotulo, p, ""))
            produtos[len(saida)] = _rotulo_do_link(do_produto[0], rotulos)
            saida.append((_url_publicada(do_produto[0], mapa, so_url=True), None, _SO_URL))
            continue
        saida.append((l, p, tem_url))

    saida = _padronizar_link_produto(saida, produtos)
    return _colar_links(saida).strip()
