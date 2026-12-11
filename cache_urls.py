"""Caches de URL em memória do processo: expansão e afiliação.

_raw_cache guarda a URL expandida (utils.url_resolver); _final_cache guarda
a Afiliacao convertida, camada em memória de utils.cache_links. Os dois
dividem o mesmo lock de thread e o mesmo limite, e a chave é sempre
utils.urls._cache_key (importada dentro de cada acessor).

Saíram do globals sem mudar uma linha: o globals guarda o estado do
processo e não precisa conhecer o contrato das plataformas.
_init_globals não os zera (nunca zerou).

Só este módulo toca as estruturas; os outros pedem pelos acessores. A
poda periódica também é daqui (_aparar), sob o mesmo lock: até a frente
C1, database_manutencao.db_limpar apagava direto nos dois caches, sem o
lock que os acessores tomam. Hoje ela só chama _aparar a cada varredura.
O lock NÃO é reentrante: nada que roda com ele tomado chama outra função
daqui (todas o tomam) — a thread travaria nela mesma.
"""
from __future__ import annotations
from collections import OrderedDict
from threading import Lock
from typing import Optional

from plataformas.contrato import Afiliacao

# ── Caches in-memory ─────────────────────────────────────────────
_raw_cache:   OrderedDict[str, str] = OrderedDict()
_final_cache: OrderedDict[str, Afiliacao] = OrderedDict()
_cache_lock  = Lock()
_CACHE_LIMIT = 5000


# ── Helpers de cache ─────────────────────────────────────────────
def _set_raw(url: str, valor: str):
    from utils.urls import _cache_key
    key = _cache_key(url)
    with _cache_lock:
        _raw_cache[key] = valor
        _raw_cache.move_to_end(key)
        if len(_raw_cache) > _CACHE_LIMIT:
            _raw_cache.popitem(last=False)


def _set_final(url: str, valor: Afiliacao):
    from utils.urls import _cache_key
    key = _cache_key(url)
    with _cache_lock:
        _final_cache[key] = valor
        _final_cache.move_to_end(key)
        if len(_final_cache) > _CACHE_LIMIT:
            _final_cache.popitem(last=False)


def _del_final(url: str) -> None:
    from utils.urls import _cache_key
    with _cache_lock:
        _final_cache.pop(_cache_key(url), None)


def _get_raw(url: str) -> Optional[str]:
    from utils.urls import _cache_key
    with _cache_lock:
        return _raw_cache.get(_cache_key(url))


def _get_final(url: str) -> Optional[Afiliacao]:
    from utils.urls import _cache_key
    with _cache_lock:
        return _final_cache.get(_cache_key(url))


def _aparar() -> None:
    """Poda periódica (database_manutencao.db_limpar, a cada varredura):
    acima de 3000, saem os 1000 mais antigos, nos dois caches — a regra de
    sempre, agora sob o lock dos acessores."""
    with _cache_lock:
        if len(_raw_cache) > 3000:
            for k in list(_raw_cache.keys())[:1000]:
                del _raw_cache[k]
        if len(_final_cache) > 3000:
            for k in list(_final_cache.keys())[:1000]:
                del _final_cache[k]
