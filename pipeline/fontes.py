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
        link"). A mista é reconhecida pelos ITENS do texto
        (pipeline.itens_cupom.mista — a mesma análise que dá a cada item
        sem código a âncora dele na identidade). "Por mais que tenha um
        código, não deixa passar. Só o da Fada."
    Exceção: Ofertas Convertidas, o grupo de TESTE do Léo (decisão de
    14/12/2026), também está em config.CRIADORES_CUPOM_SEM_CODIGO — tudo o
    que ele publica lá passa por aqui. Vale só para este portão: link,
    identidade, deduplicação e filtros seguem iguais para ela. O mesmo para
    o Super Ofertas (decisão do Léo, 26/12/2026).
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
from pipeline.itens_cupom import mista
from pipeline.normalizacao_texto import sem_marcacao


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
    if mista(texto, codigos, {p for p, _, _ in ancoras}, sem_marcacao):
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
