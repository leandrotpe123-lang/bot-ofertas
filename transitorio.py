"""
Conversão TRANSITÓRIA — o canal pelo qual uma plataforma avisa que a
conversão da mensagem corrente falhou por um motivo que passa sozinho.

POR QUE EXISTE (produção, 27–28/11/2026): a lista própria do Mercado
Livre devolvia AUSENTE quando o ML ainda não tinha refletido o que o bot
acabou de fazer — "Pública" desabilitada logo depois de incluir os itens
(19:16:14; habilitada às 19:16:16), item aceito que a página pública
ainda não mostrava (meli.la/1AoXPNh, 22:51, 00:17, 02:07, 02:22) — e a
mensagem morria como NORMALIZACAO_VAZIA, sem outra passagem.

COMO: o pipeline ABRE um pedido por mensagem (`abrir`, antes de
normalizar); a plataforma, lá no fundo da conversão, PEDE (`pedir`) com
um dos motivos da lista fechada. Havendo pedido — a mensagem terminou sem
nenhum link convertido, ou com parte deles —, o pipeline agenda a próxima
nova passagem da série (pipeline.reinjecao); sem pedido, a série acaba. O
canal é um ContextVar com um objeto mutável: as
tarefas filhas da conversão (asyncio.gather) copiam o contexto e veem o
MESMO pedido; mensagens diferentes, cada uma na sua tarefa, nunca se
misturam.

NÃO decide nada: quem decide se há reinjeção é o pipeline, e quem decide
publicar é a passagem seguinte, com as provas de sempre. Fora de um
pedido aberto (testes, chamadas avulsas), `pedir` não faz nada.

Folha do grafo de imports: só a stdlib — as plataformas o importam sem
depender do pipeline.
"""
from __future__ import annotations

import contextvars
from typing import Optional

__all__ = ["Pedido", "MOTIVOS", "abrir", "pedir"]

# Lista FECHADA (pedido do dono, 29/11): só o que passa sozinho.
#   nao_visto            — aceito pela API e ainda fora da página pública
#   publica_desabilitada — "Pública" desabilitada logo depois de incluir
#   http_transitorio     — o ML pediu para esperar (408/425/429)
#   vitrine_sem_item     — a vitrine caiu na lista geral do perfil: o `ref`
#                          do link ainda não resolve (link recém-criado;
#                          produção 14/12/2026, a pedido do dono: "se tiver
#                          lista, eu preciso do link da lista")
#   sem_resposta         — o encurtador da Shopee não respondeu (3 s sem
#                          resposta ou conexão caída) ao link da mensagem.
#                          Caso real 47696 (23/12/2026): o link da Smart TV
#                          LG ficou sem resposta às 03:48:33 e converteu às
#                          03:48:35 (t=1); o do Samuel 133767, 03:49:20 →
#                          03:49:21. Sem nova passagem, a mensagem seguia
#                          só com a página de cupons e se ligava ao post
#                          errado. DECISÃO DO DONO PENDENTE: entra na lista
#                          fechada por esta frente (o MR pede a aprovação).
MOTIVOS = frozenset({"nao_visto", "publica_desabilitada", "http_transitorio",
                     "vitrine_sem_item", "sem_resposta"})


class Pedido:
    """O pedido de UMA mensagem. `motivo` None = nada transitório."""
    __slots__ = ("motivo",)

    def __init__(self) -> None:
        self.motivo: Optional[str] = None


_ATUAL: contextvars.ContextVar = contextvars.ContextVar("conversao_transitoria",
                                                         default=None)


def abrir() -> Pedido:
    """Abre o pedido da mensagem corrente (substitui o anterior deste
    contexto) e o devolve."""
    pedido = Pedido()
    _ATUAL.set(pedido)
    return pedido


def pedir(motivo: str) -> None:
    """A conversão corrente falhou por `motivo` (da lista fechada). O
    PRIMEIRO vence; motivo fora da lista e chamada sem pedido aberto não
    fazem nada. Nunca levanta."""
    try:
        pedido = _ATUAL.get()
        if pedido is not None and pedido.motivo is None and motivo in MOTIVOS:
            pedido.motivo = motivo
    except Exception:                                   # noqa: BLE001
        pass
