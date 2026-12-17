"""A FOTO DA FONTE, publicada direto — sem baixar e sem reenviar os bytes.

POR QUE EXISTE (medido em produção, 10–17/12/2026)
---------------------------------------------------
A publicação nova baixava a foto da mensagem de origem (download_media,
mediana 125 ms, p99 2,5 s) e subia os bytes de novo para o Telegram
(envio com foto 478 ms × 163 ms sem foto). Juntos, ~0,45 s de cada post
com foto — quase metade do tempo do bot entre receber a oferta e
publicá-la. A versão de 04/2026 (232 linhas) mandava a foto da fonte
direto: `client.send_file(destino, event.message.photo, caption=...)`. O
Telegram reaproveita o arquivo que já tem: nenhum byte trafega.

O QUE É
-------
`FotoDaFonte` carrega o Photo da mensagem de origem (o Telethon monta o
InputMediaPhoto com id, access_hash e file_reference) e o PLANO B: a
corrotina que baixa os bytes pelo caminho de sempre
(montagem_imagem.preparar_imagem_tg). Só pipeline.montagem_imagem cria
uma FotoDaFonte — e só para a PUBLICAÇÃO NOVA (Portão B de
pipeline.publicacao). Edição e troca de imagem (Portão A) seguem com os
bytes, como sempre.

PLANO A → PLANO B (pipeline.saida._enviar_msg_no_sem)
------------------------------------------------------
Plano A: a foto por referência. Se o Telegram RECUSAR (conteúdo
protegido, referência vencida, qualquer erro), nada saiu no canal: o
plano B baixa uma vez (fica guardado para as novas tentativas) e segue o
caminho de bytes de sempre, com as mesmas degradações de antes.

`via` diz o que de fato aconteceu: DIRETA (o plano A publicou a foto),
BAIXADA (o plano B tem os bytes) ou SEM_IMAGEM (o plano A falhou e o
download também — igual ao download que falhava antes: o post sai sem
imagem). É o que a linha ⏱ [ENVIO_MS] mostra em `foto=`.

Folha do grafo: só a stdlib. Não conhece Telethon, banco nem canal.
"""
from __future__ import annotations

from typing import Awaitable, Callable, Optional

DIRETA = "direta"          # o plano A publicou a foto da fonte por referência
BAIXADA = "baixada"        # bytes baixados: o caminho de sempre (plano B ou mídia que não é foto)
SEM_IMAGEM = "sem_imagem"  # o plano A falhou e o download também: sai sem imagem

__all__ = ["FotoDaFonte", "DIRETA", "BAIXADA", "SEM_IMAGEM", "via", "efetiva"]


class FotoDaFonte:
    """O Photo da mensagem de origem + o plano B (baixar os bytes).

    Sempre verdadeira (`if img:`): é uma imagem candidata, como os bytes
    eram. Uma por publicação: `via` e os bytes baixados são desta
    publicação, não da mensagem."""

    __slots__ = ("foto", "via", "recusa", "_baixar", "_bytes", "_baixou")

    def __init__(self, foto, baixar: Callable[[], Awaitable[Optional[object]]]):
        self.foto = foto               # o types.Photo da fonte
        self.via: Optional[str] = None
        self.recusa: str = ""          # a classe do erro do plano A (só o nome)
        self._baixar = baixar
        self._bytes = None
        self._baixou = False

    def __bool__(self) -> bool:
        return True

    async def baixar(self) -> Optional[object]:
        """PLANO B: os bytes pelo caminho de sempre. Baixa UMA vez — a nova
        tentativa do envio reaproveita (como os bytes de antes)."""
        if not self._baixou:
            self._baixou = True
            self._bytes = await self._baixar()
        self.via = BAIXADA if self._bytes is not None else SEM_IMAGEM
        return self._bytes

    def __repr__(self) -> str:
        return f"FotoDaFonte(via={self.via!r})"


def via(img) -> str:
    """Como a imagem foi (ou iria) ao ar, para a medição: `-` sem imagem,
    `baixada` para os bytes de sempre, ou o `via` da FotoDaFonte
    (`pendente` se ainda não foi enviada)."""
    if img is None:
        return "-"
    if isinstance(img, FotoDaFonte):
        return img.via or "pendente"
    return BAIXADA


def efetiva(img):
    """A imagem que de fato existiu no envio: a FotoDaFonte que terminou SEM
    IMAGEM (plano A recusado e download falho) vale None — o mesmo que o
    download falho devolvia antes. Todo o resto volta igual."""
    if isinstance(img, FotoDaFonte) and img.via == SEM_IMAGEM:
        return None
    return img
