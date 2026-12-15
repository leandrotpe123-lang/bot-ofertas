"""
REINJEÇÃO TRANSITÓRIA — a conversão de uma mensagem falhou por um motivo
que passa sozinho: UMA nova passagem, depois de uma espera, pelo ponto
de entrada de sempre.

POR QUE EXISTE (produção, 27–28/11/2026): a lista própria do Mercado
Livre não publicava enquanto o ML não refletia o que o bot acabou de
fazer, e a mensagem morria como NORMALIZACAO_VAZIA. Às 00:17:06 a
Promotom 116418 foi descartada com "não vistos na lista pública"; às
02:22 os mesmos itens seguiam fora da página 45 s depois da inclusão e
apareceram até 02:23:36 (COMPLETA 6/6). A espera dentro da passagem
(lista_propria) cobre o atraso curto; o longo precisa de outra passagem,
e ela só vinha se a fonte editasse a mensagem.

COMO — o mesmo caminho de pipeline.sucessao e pipeline.completude
(CLAUDE.md §3: nunca um segundo caminho de escrita):
  1. o pipeline pede (`agendar`) quando a conversão declarou motivo
     transitório (`transitorio`) — a mensagem terminou sem link convertido,
     ou com PARTE dos links (a que converteu segue agora; a nova passagem
     pode trazer o que faltou e editar o post);
  2. depois de _ESPERA_S, a mensagem é BUSCADA DE NOVO na fonte, por id —
     a versão atual (com as edições da fonte); se não existe mais, nada;
  3. ela entra no `processar` como EventoRecuperado(via TRANSITORIA) e
     EDIÇÃO: a idempotência de mensagem nova já a marcou, e a trava de
     edição vale pela vida da oferta. Dali é a pipeline de sempre —
     família, decisão, publicação, com todas as travas: sem post da
     oferta, a decisão publica (SEM_ESTADO); com post, segue as regras de
     edição de quem não é líder.

LIMITES:
  - UMA por mensagem, por processo: a passagem reinjetada que falhar de
    novo NÃO agenda outra (_FEITAS). Memória limitada (_MAX_LEMBRADAS);
  - nada em disco: um reinício esquece o pedido — a passagem natural
    seguinte (edição da fonte) continua valendo;
  - não instalado (testes, processo sem cliente) ou encerrando: nada;
  - como EDIÇÃO, a passagem não cruza o que é só de mensagem nova — a
    trava de flood de reativação (deduplicacao: a única recusa de lá) e
    a memória de cupom do enriquecimento —, igual à edição natural da
    fonte de uma mensagem nunca publicada. Publicar, editar ou ignorar
    segue com a publicação, pela identidade.

A tarefa nasce com contexto VAZIO: não herda a execução nem o pedido da
passagem que falhou — a reinjetada abre a própria execução no
`processar`, como a recuperada.

Dependências INJETADAS em `instalar` (cliente, fontes, ponto de entrada):
este módulo não importa o orquestrador.
"""
from __future__ import annotations

import asyncio
import contextvars
import time
from collections import OrderedDict
from typing import Callable

import globals as g
from logger import log_sys
from pipeline.completude import EventoRecuperado
from pipeline.identidade import username_de

__all__ = ["VIA", "instalar", "agendar"]

VIA = "TRANSITORIA"

# Espera antes da nova passagem. Produção 28/11 02:22: o item seguia fora
# da página pública 45 s depois da inclusão e aparecia até 95 s depois;
# a passagem já esperou até ~30 s (lista_propria) — mais 60 s cobrem o
# caso medido, e ficam muito abaixo da vida da oferta (trava da edição).
_ESPERA_S = 60.0

_MAX_LEMBRADAS = 2048

_estado: dict = {"cliente": None, "entidades": {}, "despachar": None}
_FEITAS: "OrderedDict[tuple, float]" = OrderedDict()   # (chat, msg) já reinjetadas
_TAREFAS: set = set()


def instalar(cliente, fontes, despachar: Callable) -> None:
    """Uma vez por processo. `fontes`: as entidades monitoradas (ou um
    dict id → entidade); `despachar(evento, is_edit=)`: o ponto de
    entrada da pipeline."""
    if isinstance(fontes, dict):
        entidades = dict(fontes)
    else:
        from telethon.utils import get_peer_id
        entidades = {get_peer_id(e): e for e in fontes}
    _estado.update(cliente=cliente, entidades=entidades, despachar=despachar)


def _resetar_para_teste() -> None:
    for t in list(_TAREFAS):
        t.cancel()
    _TAREFAS.clear()
    _FEITAS.clear()
    _estado.update(cliente=None, entidades={}, despachar=None)


def _lembrar(chave: tuple) -> None:
    _FEITAS[chave] = time.time()
    _FEITAS.move_to_end(chave)
    while len(_FEITAS) > _MAX_LEMBRADAS:
        _FEITAS.popitem(last=False)


def _nome(chat: str) -> str:
    u = username_de(chat)
    return f"@{u}" if u else chat


def agendar(chat, msg_id: int, motivo: str) -> bool:
    """Agenda a ÚNICA reinjeção desta mensagem. True = agendada; False =
    não (não instalado, encerrando, ou já reinjetada uma vez)."""
    if _estado["cliente"] is None or g._encerrando:
        return False
    chave = (str(chat), int(msg_id))
    if chave in _FEITAS:
        log_sys.info(f"🔁 [REINJECAO] {_nome(chave[0])} id={msg_id} — falhou de novo "
                     f"({motivo}), mas já foi reinjetada uma vez: não repete")
        return False
    _lembrar(chave)
    tarefa = asyncio.get_running_loop().create_task(
        _reinjetar(chave, motivo), context=contextvars.Context())
    _TAREFAS.add(tarefa)
    tarefa.add_done_callback(_TAREFAS.discard)
    log_sys.info(f"🔁 [REINJECAO] {_nome(chave[0])} id={msg_id} — conversão transitória "
                 f"({motivo}): nova passagem em {_ESPERA_S:.0f}s")
    return True


async def _reinjetar(chave: tuple, motivo: str) -> None:
    chat, msg_id = chave
    try:
        await asyncio.sleep(_ESPERA_S)
        if g._encerrando:
            return
        ent = _estado["entidades"].get(int(chat))
        if ent is None:
            log_sys.warning(f"🔁 [REINJECAO] {_nome(chat)} id={msg_id} — fonte não monitorada: "
                            f"nada reinjetado")
            return
        msgs = await _estado["cliente"].get_messages(ent, ids=[msg_id])
        m = (msgs or [None])[0]
        if m is None or getattr(m, "action", None) is not None:
            log_sys.info(f"🔁 [REINJECAO] {_nome(chat)} id={msg_id} — não existe mais na "
                         f"fonte: nada reinjetado")
            return
        log_sys.info(f"🔁 [REINJECAO] {_nome(chat)} id={msg_id} — reinjetada ({motivo})")
        await _estado["despachar"](EventoRecuperado(m, via=VIA), is_edit=True)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_sys.error(f"❌ [REINJECAO] {_nome(chat)} id={msg_id}: {type(e).__name__}: {e}")
