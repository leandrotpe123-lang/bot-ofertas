"""
Utilitário — Marcação de apresentação do Telegram.

Responsabilidade ÚNICA: conhecer o dialeto de marcação que o cliente do
Telegram interpreta e aplicá-lo a um texto JÁ PRONTO. É o único módulo
do sistema que sabe quais caracteres produzem negrito, código monoespaçado
e escape.

NÃO faz:
  - reconhecer cupom            (autoridade: utils.cupom)
  - reconhecer URL de plataforma (autoridade: plataformas.registry)
  - decidir o que entra no post  (autoridade: pipeline.filtros)
  - montar linha, escolher emoji, ordenar conteúdo (pipeline.montagem)
  - falar com o Telegram         (pipeline.saida)

Recebe fatos já reconhecidos por quem tem autoridade e devolve texto
marcado. Camada PURA: sem I/O, sem estado, sem log, sem rede.

═══════════════════════════════════════════════════════════════════
DIALETO — INVARIANTE EXTERNO (I-M0)
═══════════════════════════════════════════════════════════════════
O envio usa parse_mode="md" (pipeline.saida), que é o parser PRÓPRIO da
Telethon. Seus delimitadores são:

    **negrito**   __itálico__   ~~tachado~~   `código`

NÃO é o Markdown do WhatsApp nem o MarkdownV2 do Bot API. Nesses dois,
negrito é UM asterisco; aqui UM asterisco é caractere literal e apareceria
cru na mensagem. O resultado RENDERIZADO de `**x**` aqui é idêntico ao de
`*x*` no WhatsApp — muda a grafia de origem, não o que o leitor vê.

Trocar parse_mode em pipeline.saida INVALIDA este módulo inteiro.

═══════════════════════════════════════════════════════════════════
INVARIANTES DO MÓDULO (contrato)
═══════════════════════════════════════════════════════════════════
I-M1  Marcação é terminal. O texto que sai daqui não volta a ser
      analisado por nenhuma camada semântica. Nada em identidade,
      score ou deduplicação pode depender do que este módulo escreve.

I-M2  Marcação nunca altera conteúdo. Só insere (crases de `codigo`) ou
      remove (ênfase da fonte em `sem_estilo`) delimitadores; nenhum
      outro caractere muda.

I-M3  URL é intocável. Nenhum caractere de URL é alterado além do escape
      de `proteger_url`.

I-M4  Código é intocável. O literal do cupom nunca é modificado — apenas
      envolvido em crases pelo `codigo()`, que recebe os literais de
      quem tem autoridade sobre eles.

I-M5  Sem negrito. O canal publica SEM negrito (decisão do dono,
      28/11/2026, medida sobre 924 posts reais): o parser da Telethon
      procura o `**` de fechamento em QUALQUER ponto da mensagem, então um
      delimitador ímpar deixava meio post em negrito e engolia caracteres
      ("Rede 3**2m" virava "Rede 32m"). Sem negrito do bot e sem o da
      fonte (`sem_estilo`), essa classe de defeito não existe. A
      estrutura do post é dada pela paleta de emojis (pipeline.montagem).

I-M6  Estilo da fonte não é conteúdo. `sem_estilo` remove os
      delimitadores de ênfase (negrito `**`, itálico `__`) que a fonte
      usou, e SÓ eles. Tachado `~~` fica: na fonte ele carrega
      significado (preço antigo "~~R$ 299~~ R$ 199").
"""
from __future__ import annotations

import re
from typing import Iterable

__all__ = ["proteger_url", "codigo", "sem_estilo", "RE_URL_TEXTO",
           "INICIO_URL", "juntar_esquema", "url_do_texto"]


# ─────────────────────────────────────────────────────────────────
# ESCAPE DE URL
# ─────────────────────────────────────────────────────────────────
def proteger_url(url: str) -> str:
    """Protege URLs contra interpretação de Markdown do Telegram."""
    return (
        url.replace('\\', '\\\\')
           .replace('*', '\\*')
           .replace('`', '\\`')
           .replace('[', '\\[')
    )


# ─────────────────────────────────────────────────────────────────
# CÓDIGO MONOESPAÇADO (crases)
# ─────────────────────────────────────────────────────────────────
def codigo(linha: str, codigos: Iterable[str]) -> str:
    """Envolve em crases os literais JÁ RECONHECIDOS por quem tem
    autoridade sobre eles.

    Este módulo NÃO reconhece cupom: recebe os literais prontos. Depende
    da garantia de literalidade documentada em utils.cupom
    (extrair_todos_cupons): todo código devolvido é recorte literal do
    texto, em maiúsculas.

    Linha com URL ou já contendo crase é devolvida intacta.
    """
    if "http" in linha or "`" in linha:
        return linha

    codigos = list(codigos or ())
    if not codigos:
        return linha

    # Mais longos primeiro: evita que um código prefixo de outro
    # consuma a alternativa antes da forma completa.
    alvo = sorted(set(codigos), key=len, reverse=True)

    padrao = re.compile(
        r'\b(?:' + "|".join(re.escape(c) for c in alvo) + r')\b'
    )

    return padrao.sub(lambda m: f"`{m.group(0)}`", linha)


# ─────────────────────────────────────────────────────────────────
# URL NO TEXTO — REGRA ÚNICA
# ─────────────────────────────────────────────────────────────────
# `message.text` (Telethon) é markdown. Toda ponta que EXTRAI URL desse
# texto precisa ver a MESMA URL real:
#   · ingestão (links_de)        → é ela que o resolvedor de afiliado recebe
#   · filtro de blocos           → decide se o bloco tem link convertido
#   · montagem                   → troca a URL pela do afiliado (mapa)
#   · sem_estilo                 → protege a URL ao tirar o estilo
# Por isso o trecho de URL (RE_URL_TEXTO) e o que dele NÃO é URL
# (url_do_texto) vivem só aqui. Divergir uma ponta da outra publica a
# URL de ORIGEM: a ingestão converte "https://x", a montagem procura
# "https://x**!" no mapa, não acha e cai no link da fonte.

# O trecho de URL. Padrão IDÊNTICO ao histórico de pipeline/ingestao.py
# (tests/test_eventos_entrada.py R02 compara o texto do padrão).
RE_URL_TEXTO = re.compile(r'https?://[^\s\)\]>,"\'<\u200b\u200c\u200d\u2060]+')

# Pontuação que fecha a frase, não a URL — a mesma que a ingestão sempre
# tirou (F1.2-A2-E). "?" e "!" no MEIO ficam ("?b=1", "/a!b").
_PONTUACAO_FIM_URL = '.,;)>]}!?'

# Delimitadores do parser md da Telethon que COLAM na URL quando a fonte
# formata o link: "**https://x**", "__https://x__", "~~https://x~~" e o
# de código "`https://x`" (a crase nunca é caractere de URL: RFC 3986).
_DELIM_COLADO = r'(?:\*\*|__|~~)'
_RE_DELIM_NO_FIM = re.compile(r'(?:\*\*|__|~~|`)+$')

# Início de URL, inclusive com o esquema partido pela formatação
# ("https**://"): para quem só pergunta "esta linha tem link?" (filtro de
# blocos) responder igual a quem extrai a URL.
INICIO_URL = rf'https?{_DELIM_COLADO}*://'

# Delimitador dentro do esquema: "**https**://x" → "**https://x" (o de
# abertura fica: é estilo, e quem limpa estilo é `sem_estilo`).
_RE_ESQUEMA_PARTIDO = re.compile(
    rf'(?<![\w/])(https?){_DELIM_COLADO}+(?=://)', re.I)


def juntar_esquema(texto: str) -> str:
    """Tira o delimitador que parte o esquema da URL ("https**://"),
    para que RE_URL_TEXTO a enxergue. Não toca mais nada."""
    return _RE_ESQUEMA_PARTIDO.sub(r'\1', texto or "")


def url_do_texto(trecho: str):
    """(URL real, resto) de um trecho que RE_URL_TEXTO capturou.

    `resto` é o que o trecho trazia DEPOIS da URL e não é dela — a
    pontuação da frase e o delimitador do estilo, em qualquer ordem e
    mistura ("**!", "__!", "~~}", "`.", ".**", "!?"). Quem publica devolve
    o resto atrás da URL convertida: a pontuação é do conteúdo e o estilo
    segue a regra de `sem_estilo` (ênfase sai; tachado e código ficam).

    Regras, e só elas:
      · do FIM, enquanto houver: pontuação de fim de frase, "**", "__",
        "~~" e a crase de código — isso é o `resto`;
      · "**" nunca é caractere de URL: sai também do MEIO, onde o negrito
        da fonte abre ou fecha dentro do link ("**https://meli.la**/abc"
        é https://meli.la/abc — cortar ali entregaria o domínio).
    "__", "~~" e "?"/"!" no MEIO são URL ("/a__b", "?b=1", "/~user"). O
    custo conhecido é uma URL real que TERMINE em "__", "~~" ou na
    pontuação acima — a ingestão já não a entregava inteira."""
    t = trecho or ""
    nucleo = t
    while True:
        anterior = nucleo
        nucleo = _RE_DELIM_NO_FIM.sub("", nucleo.rstrip(_PONTUACAO_FIM_URL))
        if nucleo == anterior:
            break
    return nucleo.replace("**", ""), t[len(nucleo):]


# ─────────────────────────────────────────────────────────────────
# ESTILO DA FONTE (negrito / itálico)
# ─────────────────────────────────────────────────────────────────
# Trechos onde NENHUM caractere é tocado (I-M3/I-M4):
#   ```…```        bloco monoespaçado
#   `…`            código — é por ele que utils.cupom reconhece o cupom
#   ](…)           destino de link markdown [rótulo](url)
#   https://…      URL — o MESMO trecho que a ingestão extrai
#                  (RE_URL_TEXTO); o que vem colado depois dela e não é
#                  URL (url_do_texto) é tratado como texto.
_RE_PROTEGIDO = re.compile(
    r'```.*?```'
    r'|`[^`\n]+`'
    r'|\]\([^)\s]+\)'
    r'|' + RE_URL_TEXTO.pattern,
    re.S,
)

# Delimitadores de ÊNFASE do parser da Telethon. Um `*` sozinho não é
# delimitador lá (é caractere comum) e por isso fica.
_DELIM_ENFASE = ("**", "__")


def _sem_enfase(trecho: str) -> str:
    for d in _DELIM_ENFASE:
        trecho = trecho.replace(d, "")
    return trecho


def sem_estilo(texto: str) -> str:
    """Remove o negrito e o itálico que a FONTE aplicou, preservando
    byte a byte o código (crases) e o destino de links, e a URL real
    (url_do_texto: "**" nunca é caractere de URL e sai também de dentro).

    É o que impede o "negrito pela metade" (a fonte marcava "**15% OFF**
    acima de **R$ 500**") e o negrito que atravessava linhas. Opera no
    texto INTEIRO, não por linha: o negrito da fonte pode abrir numa linha
    e fechar em outra ("**🔥 Novos Cupons Shopee\n\n🎟 R$100 OFF**").

    Remove TODO `**`/`__` fora dos trechos protegidos — não só os que
    formam par. Um delimitador ímpar que sobrasse casaria com outro
    adiante no parser da Telethon (I-M5). O tachado `~~` fica (I-M6).

    Pura, determinística e idempotente.
    """
    if not texto:
        return texto or ""
    partes = []
    pos = 0
    for m in _RE_PROTEGIDO.finditer(texto):
        partes.append(_sem_enfase(texto[pos:m.start()]))
        trecho = m.group(0)
        if trecho.lower().startswith(("http://", "https://")):
            # O que colou depois da URL e não é dela (pontuação, "**",
            # "__", "~~") é texto: a ênfase sai, o resto fica.
            url, resto = url_do_texto(trecho)
            partes.append(url)
            partes.append(_sem_enfase(resto))
        else:
            partes.append(trecho)
        pos = m.end()
    partes.append(_sem_enfase(texto[pos:]))
    return "".join(partes)
