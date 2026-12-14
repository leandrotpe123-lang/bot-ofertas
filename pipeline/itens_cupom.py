"""
Itens de uma mensagem de cupom — análise PURA do texto (sem rede, banco,
Telegram ou log), com dono único: o portão de fontes (pipeline.fontes) e a
identidade (pipeline.identidade_oferta) leem os itens daqui, nunca duas
verdades para o mesmo fato.

  · `mista`: cupom COM código que traz, na MESMA mensagem, item de cupom SEM
    código ("•30% OFF Mercado Livre ⏎ link ⏎ •R$ 20 OFF em R$ 60 Shopee:
    SHOPEE20 ⏎ link"). Conservadora — na dúvida, não acusa;
  · `itens_sem_codigo`: os itens que fazem a mensagem ser mista, cada um
    com o link dele. A identidade dá a CADA um a âncora que ele teria se
    viesse sozinho (revisão independente de 14/12/2026: com código na
    mensagem, o resolvedor só ancorava os códigos — o item sem código
    ficava sem identidade e a mesma oferta, depois, sozinha, abria outro
    post).

Veio de pipeline.fontes sem mudar a regra: `mista` é exatamente
`bool(itens_sem_codigo(...))`. `limpar` é a projeção sem marcação
(normalizacao_texto.sem_marcacao), passada por quem pode importá-la — o
portão e a normalização; este módulo não carrega a etapa de leitura.
"""
from __future__ import annotations

from pipeline.assunto_oferta import assinatura_do_beneficio, tema_da_campanha
from utils.cupom import codigos_em_posicao_de_item
from utils.marcacao import RE_URL_TEXTO

__all__ = ["mista", "itens_sem_codigo"]


# ─────────────────────────────────────────────────────────────────
# Mensagem MISTA — pelos itens do texto
# ─────────────────────────────────────────────────────────────────
def _itens(texto: str) -> list:
    """O texto em ITENS: cada item vai do fim do link anterior até o fim do
    próximo (o link fecha o item; link embutido `[x](url)` também). O que
    sobra depois do último link não é item: não tem link próprio."""
    itens, ini = [], 0
    for m in RE_URL_TEXTO.finditer(texto or ""):
        itens.append(texto[ini:m.end()])
        ini = m.end()
    return itens


def _beneficio(item: str, plats) -> frozenset:
    """O que o item declara POR SI: assinaturas (`p:30`, `v:20-60`…) e
    nome de campanha reconhecido (frete grátis, moda…). Vazio = nada."""
    t = RE_URL_TEXTO.sub(" ", item)
    b = set(assinatura_do_beneficio(t))
    b.update(f"tema:{x}" for x in (tema_da_campanha(t, p) for p in plats)
             if x != "geral")
    return frozenset(b)


def _tem_codigo(item: str, codigos) -> bool:
    """O item traz código: um dos declarados ou um token em posição de
    código de item de cupom ("R$ 250 OFF acima de R$ 1599: 57MELI")."""
    sem_url = RE_URL_TEXTO.sub(" ", item)
    up = sem_url.upper()
    return (any(c in up for c in codigos)
            or bool(codigos_em_posicao_de_item(sem_url)))


def _mesmo(texto: str) -> str:
    return texto


def itens_sem_codigo(texto: str, codigos, plats, limpar=_mesmo) -> list:
    """[(texto do item sem marcação, link do item)] dos itens SEM código que
    fazem a mensagem ser MISTA. Vazio quando ela não é. Conservadora — na
    dúvida, nenhum:
      · todo item com código declara o PRÓPRIO benefício (senão o benefício
        escrito num item sem código pode ser o do código, antes do link);
      · o item sem código declara um benefício que NENHUM item com código
        declarou (o mesmo cupom repetido com outro link não é mista)."""
    codigos = {str(c).upper() for c in codigos or () if c}
    if not codigos:
        return []
    com, sem = [], []
    for item in _itens(texto):
        (com if _tem_codigo(limpar(item), codigos) else sem).append(item)
    if not com:
        return []
    dos_codigos = [_beneficio(limpar(i), plats) for i in com]
    if not all(dos_codigos):
        return []
    ja = frozenset().union(*dos_codigos)
    out = []
    for i in sem:
        b = _beneficio(limpar(i), plats)
        if b and not b <= ja:
            out.append((RE_URL_TEXTO.sub(" ", limpar(i)).strip(),
                        RE_URL_TEXTO.findall(i)[-1]))
    return out


def mista(texto: str, codigos, plats, limpar=_mesmo) -> bool:
    """Cupom COM código que traz, na mesma mensagem, um item de cupom SEM
    código (ver itens_sem_codigo)."""
    return bool(itens_sem_codigo(texto, codigos, plats, limpar))


