"""A FOTO DA FONTE, publicada direto — sem baixar e sem reenviar os bytes.

POR QUE EXISTE (medido em produção, 11–22/12/2026)
---------------------------------------------------
A publicação nova baixava a foto da mensagem de origem e subia os bytes de
novo para o Telegram. Nas 876 publicações com foto pareadas ao download:
download p50 134 ms, p95 743 ms, p99 1.221 ms; envio com os bytes p50
465 ms, p95 712 ms, p99 921 ms (931 envios), crescendo com o tamanho da foto
(≈ 350 ms + 2,4 ms por KB); envio só texto p50 160 ms (195 envios). A versão de 04/2026 (232 linhas) mandava a foto da fonte
direto: `client.send_file(destino, event.message.photo, caption=...)`. O
Telegram reaproveita o arquivo que já tem: nenhum byte trafega.

O QUE É
-------
`FotoDaFonte` carrega o Photo da mensagem de origem (o Telethon monta o
InputMediaPhoto com id, access_hash e file_reference) — ou None, quando a
mídia não pode ir direto (protegida, documento, vídeo, pequena…) — e o
PLANO B: a corrotina que baixa os bytes pelo caminho de sempre
(montagem_imagem.preparar_imagem_tg). Só pipeline.montagem_imagem cria
uma FotoDaFonte — e só para a PUBLICAÇÃO NOVA (Portão B de
pipeline.publicacao). Edição e troca de imagem (Portão A) seguem com os
bytes, como sempre.

NADA é baixado antes da decisão: quem decide foto + legenda ou só texto
(pipeline.saida, pelo limite de legenda da conta — limites_telegram) só
chama baixar() quando a legenda cabe e a foto direto não deu (ou não há).

Folha do grafo: só a stdlib. Não conhece Telethon, banco nem canal.
"""
from __future__ import annotations

from typing import Awaitable, Callable, Optional

__all__ = ["FotoDaFonte"]


class FotoDaFonte:
    """O Photo da mensagem de origem + o plano B (baixar os bytes).

    Sempre verdadeira (`if img:`): é uma imagem candidata, como os bytes
    eram. Uma por publicação: os bytes baixados são desta publicação."""

    __slots__ = ("foto", "recusa", "_baixar", "_bytes", "_baixou")

    def __init__(self, foto, baixar: Callable[[], Awaitable[Optional[object]]]):
        self.foto = foto               # o types.Photo da fonte (None: só o plano B)
        self.recusa: str = ""          # a classe do erro do plano A (só o nome)
        self._baixar = baixar
        self._bytes = None
        self._baixou = False

    def __bool__(self) -> bool:
        return True

    async def baixar(self) -> Optional[object]:
        """PLANO B: os bytes pelo caminho de sempre (None se o download
        falhar). Baixa UMA vez — a nova tentativa reaproveita."""
        if not self._baixou:
            self._baixou = True
            self._bytes = await self._baixar()
        return self._bytes

    def __repr__(self) -> str:
        return f"FotoDaFonte(baixou={self._baixou})"
