"""
Entrada — Regra de fontes (decisão do dono, 12/12/2026).

Responsabilidade ÚNICA: dizer, pela FONTE, o que uma mensagem pode fazer
antes de ela tocar em qualquer estado compartilhado do pipeline.

  · Cupom SEM código só entra pela Fada dos Cupons
    (config.CRIADORES_CUPOM_SEM_CODIGO). De qualquer outra fonte —
    Promotom, Fada Promoções, quem for — a mensagem é DESCARTADA na
    entrada, nova ou edição: não cria post, não se liga ao post da Fada,
    não troca texto nem imagem, não assume o post e não gasta a reserva de
    reativação (deduplicacao) de quem pode. "Só passa se vier do canal
    dela." Vale para:
      - SÓ cupom sem código: toda âncora `<plat>|cupb|…`, de uma loja ou
        de várias;
      - MISTA: cupom com código e, na MESMA mensagem, cupom sem código
        ("30% OFF Mercado Livre ⏎ link ⏎ R$ 20 OFF em R$ 60: SHOPEE20 ⏎
        link"). Com código na mensagem, o item sem código não vira âncora,
        então a mista é reconhecida pelos ITENS do texto (`mista`). "Por
        mais que tenha um código, não deixa passar. Só o da Fada."
    Exceção: Ofertas Convertidas, o grupo de TESTE do Léo (decisão de
    14/12/2026), também está em config.CRIADORES_CUPOM_SEM_CODIGO — tudo o
    que ele publica lá passa por aqui. Vale só para este portão: link,
    identidade, deduplicação e filtros seguem iguais para ela.
  · Fonte SÓ IMAGEM (config.FONTES_SO_IMAGEM, o Samuel): entra, mas só a
    imagem dela vale (decisao: FONTE_SO_IMAGEM; publicacao: nunca cria;
    sucessao: nunca assume). Como nunca cria nem renasce post, também não
    gasta a reserva de reativação (orchestrator_pipeline).

Por que na ENTRADA e não na publicação: a deduplicação, que roda antes da
publicação, reserva a reativação ("voltou") por identidade — 10 min para
cupom. Um "voltou" barrado só na publicação já teria gastado a reserva, e o
"voltou" da Fada logo depois cairia como REATIVACAO_FLOOD: nenhum post.

Pura quanto ao pipeline: lê config, o texto e as âncoras já derivadas; a
única saída é o log do descarte.
"""
from __future__ import annotations

import config
from logger import log_sys
from pipeline.assunto_oferta import assinatura_do_beneficio, tema_da_campanha
from pipeline.normalizacao_texto import sem_marcacao
from utils.cupom import codigos_em_posicao_de_item
from utils.marcacao import RE_URL_TEXTO


def so_imagem(chat) -> bool:
    """A fonte é SÓ IMAGEM (config.FONTES_SO_IMAGEM)."""
    return str(chat or "") in config.FONTES_SO_IMAGEM


# ─────────────────────────────────────────────────────────────────
# Âncoras
# ─────────────────────────────────────────────────────────────────
def _ancoras_de_cupom(ofertas):
    """[(plat, tipo, valor)] quando TODA âncora é cupom — `<plat>|cup|…`
    ou `<plat>|cupb|…`. Produto, destino, cashback ou url na mensagem →
    None (fora da regra)."""
    out = []
    for k in ofertas or ():
        p = (k or "").split("|", 2)
        if len(p) != 3 or p[1] not in ("cup", "cupb") or not p[2]:
            return None
        out.append(tuple(p))
    return out or None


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


def mista(texto: str, codigos, plats) -> bool:
    """Cupom COM código que traz, na mesma mensagem, um item de cupom SEM
    código. Conservadora — na dúvida, não acusa:
      · todo item com código declara o PRÓPRIO benefício (senão o benefício
        escrito num item sem código pode ser o do código, antes do link);
      · um item sem código declara um benefício que NENHUM item com código
        declarou (o mesmo cupom repetido com outro link não é mista)."""
    codigos = {str(c).upper() for c in codigos or () if c}
    if not codigos:
        return False
    com, sem = [], []
    for item in _itens(texto):
        (com if _tem_codigo(sem_marcacao(item), codigos) else sem).append(item)
    if not com:
        return False
    dos_codigos = [_beneficio(sem_marcacao(i), plats) for i in com]
    if not all(dos_codigos):
        return False
    ja = frozenset().union(*dos_codigos)
    return any(b and not b <= ja
               for b in (_beneficio(sem_marcacao(i), plats) for i in sem))


# ─────────────────────────────────────────────────────────────────
# Portão
# ─────────────────────────────────────────────────────────────────
def cupom_sem_codigo_barrado(chat, ofertas, texto: str = "",
                             cupons=()) -> str:
    """Motivo do descarte, ou "" se a mensagem segue: cupom SEM código —
    sozinho ou MISTO com cupom com código — de fonte fora de
    config.CRIADORES_CUPOM_SEM_CODIGO."""
    if str(chat or "") in config.CRIADORES_CUPOM_SEM_CODIGO:
        return ""
    ancoras = _ancoras_de_cupom(ofertas)
    if not ancoras:
        return ""
    tipos = {t for _, t, _ in ancoras}
    if tipos == {"cupb"}:
        return "CUPOM_SEM_CODIGO_SO_DA_FADA"
    if "cupb" in tipos:
        return "CUPOM_SEM_CODIGO_SO_DA_FADA_MISTA"
    codigos = {v for _, t, v in ancoras if t == "cup"} | set(cupons or ())
    if mista(texto, codigos, {p for p, _, _ in ancoras}):
        return "CUPOM_SEM_CODIGO_SO_DA_FADA_MISTA"
    return ""


def portao(norm, ofertas, msg_id) -> bool:
    """True = a mensagem segue. False = descartada aqui (e registrada)."""
    motivo = cupom_sem_codigo_barrado(
        norm.chat, ofertas,
        getattr(norm, "texto_limpo", "") or "",
        getattr(norm, "cupons", ()) or ())
    if not motivo:
        return True
    log_sys.info(
        f"🧭 TL | id={msg_id} chat={norm.chat} | DESCARTE | "
        f"motivo={motivo} ofertas={list(ofertas or ())}")
    return False
