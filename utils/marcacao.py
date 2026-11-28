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

__all__ = ["proteger_url", "codigo", "sem_estilo", "juntar_esquema", "separar_url"]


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
# URL FORMATADA PELA FONTE
# ─────────────────────────────────────────────────────────────────
# `message.text` (Telethon) devolve o texto em markdown: quando a FONTE
# formata o link, o delimitador cola na URL —
#     "**https://x**"  "__https://x__"  "~~https://x~~"  "**https**://x"
# Toda ponta que EXTRAI URL desse texto (ingestão → resolvedor de
# afiliado, filtro de blocos, montagem → mapa de conversão) precisa ver
# a MESMA URL real, sem o delimitador; senão o resolvedor recebe
# "https://x**", nada converte e o post é descartado. A regra vive aqui
# — o único módulo que conhece o dialeto — e as pontas a consomem.
_DELIM_COLADO = r'(?:\*\*|__|~~)'
# Delimitador dentro do esquema: "**https**://x" → "**https://x" (o de
# abertura fica: é estilo, e quem limpa estilo é `sem_estilo`).
_RE_ESQUEMA_PARTIDO = re.compile(
    rf'(?<![\w/])(https?){_DELIM_COLADO}+(?=://)', re.I)
# Delimitadores colados no FIM da URL capturada.
_RE_DELIM_NO_FIM = re.compile(rf'{_DELIM_COLADO}+$')


def juntar_esquema(texto: str) -> str:
    """Tira o delimitador que parte o esquema da URL ("https**://"),
    para que as regex de URL a enxerguem. Não toca mais nada."""
    return _RE_ESQUEMA_PARTIDO.sub(r'\1', texto or "")


def separar_url(token: str):
    """(URL real, delimitadores colados no fim) de uma URL capturada no
    texto markdown: "https://x**" → ("https://x", "**").

    Só o FIM: "__" no meio é parte de URL ("https://x.com/a__b"). O custo
    conhecido é uma URL real terminada em "__", "**" ou "~~" — que o
    parser da Telethon já não publicaria intacta."""
    m = _RE_DELIM_NO_FIM.search(token or "")
    if not m:
        return token or "", ""
    return token[:m.start()], token[m.start():]


# ─────────────────────────────────────────────────────────────────
# ESTILO DA FONTE (negrito / itálico)
# ─────────────────────────────────────────────────────────────────
# Trechos onde NENHUM caractere é tocado (I-M3/I-M4):
#   ```…```        bloco monoespaçado
#   `…`            código — é por ele que utils.cupom reconhece o cupom
#   ](…)           destino de link markdown [rótulo](url)
#   https://…      URL — termina antes de `**`: a fonte que põe a URL
#                  inteira em negrito ("**https://x**") entrega o `**`
#                  colado, e ele é estilo, não URL.
_RE_PROTEGIDO = re.compile(
    r'```.*?```'
    r'|`[^`\n]+`'
    r'|\]\([^)\s]+\)'
    r'|https?://(?:(?!\*\*)[^\s`])+',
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
    byte a byte o código (crases), as URLs e o destino de links.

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
            # "__"/"~~" colados no fim são estilo, não URL (separar_url).
            url, cola = separar_url(trecho)
            partes.append(url)
            partes.append(_sem_enfase(cola))
        else:
            partes.append(trecho)
        pos = m.end()
    partes.append(_sem_enfase(texto[pos:]))
    return "".join(partes)
