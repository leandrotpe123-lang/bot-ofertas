"""
Singleton do TelegramClient.
Módulo sem dependências internas — pode ser importado por qualquer camada.
Resolve o ciclo main ↔ pipeline.montagem / pipeline.publicacao.

[Envio sem duplicar, 22/12/2026] A IDENTIDADE DO ENVIO
------------------------------------------------------
O Telegram deduplica o envio pelo `random_id` da requisição
(messages.sendMessage / messages.sendMedia): a MESMA identidade repetida
não cria uma segunda mensagem (o servidor responde RANDOM_ID_DUPLICATE).
O Telethon 1.45 sorteia um `random_id` NOVO a cada `send_message` /
`send_file` (os.urandom no construtor da requisição) e não oferece
parâmetro para fixá-lo. As tentativas INTERNAS dele (erro 500, prazo do
servidor, FloodWait até flood_sleep_threshold, reconexão) reenviam o MESMO
objeto — a mesma identidade. Já uma nova tentativa NOSSA é outra chamada:
outra identidade, e o Telegram aceitaria a cópia.

`ClienteFoguetao` é o TelegramClient de sempre com UMA diferença, que só
age dentro de `identidade_do_envio(random_id)`: o pedido de envio
(SendMessageRequest / SendMediaRequest) daquela chamada sai com o
`random_id` dado — o mesmo em todas as tentativas da mesma publicação
(pipeline.saida). Fora do contexto, nada muda: toda outra operação do
FOGUETÃO (edição, leitura, apagar, cupons, comentários) segue byte a byte
o Telethon. Um contexto vale para UM pedido de envio: um segundo, na mesma
chamada, é erro de programação e não sai.

Alcance: a identidade é escolhida e guardada por pipeline.saida na memória
do processo — protege as tentativas da mesma execução, não um reinício
brusco entre o Telegram aceitar e o banco registrar (ver pipeline.saida).
"""
from __future__ import annotations

import contextlib
import contextvars

from telethon import TelegramClient
from telethon.sessions import StringSession

from config import API_ID, API_HASH, SESSION_STRING

# Pelo NOME da classe: o Telethon falso da bancada (tests/_harness_e5) não
# tem telethon.tl.functions, e este módulo é importado por todas as camadas.
_PEDIDOS_DE_ENVIO = frozenset({"SendMessageRequest", "SendMediaRequest"})

_IDENTIDADE: contextvars.ContextVar = contextvars.ContextVar(
    "foguetao_identidade_do_envio", default=None)


class _Identidade:
    __slots__ = ("random_id", "usada")

    def __init__(self, random_id: int):
        self.random_id = random_id
        self.usada = False


@contextlib.contextmanager
def identidade_do_envio(random_id: int):
    """O pedido de envio feito DENTRO deste contexto (por esta task) sai com
    `random_id`. A contextvar é da task: envios de outras tasks, ao mesmo
    tempo, seguem com a identidade que o Telethon sorteia."""
    token = _IDENTIDADE.set(_Identidade(int(random_id)))
    try:
        yield
    finally:
        _IDENTIDADE.reset(token)


class ClienteFoguetao(TelegramClient):
    async def __call__(self, request, ordered=False, flood_sleep_threshold=None):
        ident = _IDENTIDADE.get()
        if ident is not None and type(request).__name__ in _PEDIDOS_DE_ENVIO:
            if ident.usada:
                raise RuntimeError("identidade_do_envio: um segundo pedido de envio "
                                   "no mesmo contexto — não sai")
            ident.usada = True
            request.random_id = ident.random_id
        return await super().__call__(request, ordered=ordered,
                                      flood_sleep_threshold=flood_sleep_threshold)


client = ClienteFoguetao(StringSession(SESSION_STRING), API_ID, API_HASH)
