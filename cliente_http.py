"""Cliente HTTP comum do processo (aiohttp): a sessão singleton.

Responsabilidade ÚNICA: criar, sob lock, a sessão HTTP compartilhada
(conector, timeouts e User-Agent) e guardá-la para quem a pede. É o par
de `client.py`, o cliente do Telegram: recurso de I/O do processo, não
estado de negócio.

  - Quem pede: pipeline.normalizacao_links e pipeline.curadoria
    (`_get_session`).
  - Quem fecha: main._encerrar (passo 4, depois do drain e antes do
    Telegram e do banco), por `_http_session`.
  - Quem reinicia o lock: globals._init_globals, o ponto único de
    (re)inicialização do processo, que o recria a cada chamada.

Plataformas com sessão própria (Amazon, Mercado Livre) não usam esta.

Mora fora de globals para que o estado de processo (fila, workers,
memórias) não carregue aiohttp: só quem faz HTTP o carrega.

Cirurgia 20 (Bug #34): _session_lock protege _get_session.
"""
from __future__ import annotations
import asyncio
import random
from typing import Optional

import aiohttp

import config

# CIRURGIA 20 (Bug #34): lock pra proteger lazy init de _http_session
_session_lock: Optional[asyncio.Lock] = None

# ── HTTP Session singleton ────────────────────────────────────────
_http_session: Optional[aiohttp.ClientSession] = None


async def _get_session() -> aiohttp.ClientSession:
    """
    Retorna a session singleton, criando-a sob lock se não existir.

    CIRURGIA 20 (Bug #34): antes era lazy init sem lock — duas tasks
    podiam ver `_http_session is None` simultaneamente e criar duas
    sessions, segunda sobrescreve primeira (memory leak da órfã).
    """
    global _http_session, _session_lock
    if _session_lock is None:
        _session_lock = asyncio.Lock()
    async with _session_lock:
        if _http_session is None or _http_session.closed:
            conn = aiohttp.TCPConnector(limit=50, ttl_dns_cache=300, ssl=False)
            _http_session = aiohttp.ClientSession(
                connector=conn,
                timeout=aiohttp.ClientTimeout(total=40, connect=8),
                headers={"User-Agent": random.choice(config.USER_AGENTS)},
            )
        return _http_session
