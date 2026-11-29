"""Camada 7 — Banco / Manutenção e diagnóstico.

Responsabilidade ÚNICA: retenção (varredura por TTL sobre as tabelas de
estado) e contagem para diagnóstico.

FICAM SEM PRAZO as duas tabelas de URL: `short_links` (link publicado
continua valendo) e `links_cache` — o link CONVERTIDO para o dono é
guardado para sempre e reaproveitado sem chamar a API de novo; limpar é
decisão dele (pedido de 29/11/2026; antes: 30 dias sem uso → saía).
Medido: 100 mil links = 22 MB e 0,03 ms por consulta; em 29/11 eram
16.939.

É o único módulo do banco que atravessa domínios de propósito: a
limpeza é transversal por natureza. Por isso NÃO mora na conexão —
a camada de conexão não deve conhecer as tabelas do sistema.

Usa _db de database_conexao — contrato interno da camada.

Extraído de database sem qualquer alteração de comportamento.
"""
from __future__ import annotations
import time

from logger import log_db

# Contrato INTERNO da camada — ver cabeçalho de database_conexao.
from database_conexao import _db

# ── limpeza ───────────────────────────────────────────────────────
def db_limpar():
    from globals import _raw_cache, _final_cache
    try:
        agora = time.time()
        with _db() as db:
            # links_cache e short_links: sem prazo (ver o cabeçalho).
            db.execute("DELETE FROM post_estado  WHERE ts<?", (agora - 30 * 86400,))
            db.execute("DELETE FROM oferta_index WHERE ts<?", (agora - 30 * 86400,))
            db.execute("DELETE FROM cupom_idx    WHERE ts<?", (agora - 30 * 86400,))
            db.execute("DELETE FROM origem_post  WHERE ts<?", (agora - 30 * 86400,))
            db.execute("DELETE FROM post_exibida WHERE ts<?", (agora - 30 * 86400,))
            db.execute("DELETE FROM espelho_post WHERE ts<?", (agora - 30 * 86400,))
            db.execute("DELETE FROM conflito_estrutural WHERE ts<?", (agora - 30 * 86400,))
            # Curadoria: a janela é de minutos; 1 dia de aval e 3 de
            # retida bastam para diagnóstico ("por que não passou?").
            db.execute("DELETE FROM curadoria_aval   WHERE ts<?", (agora - 86400,))
            db.execute("DELETE FROM curadoria_retida WHERE ts<?", (agora - 3 * 86400,))
            db.execute("DELETE FROM curadoria_chave  WHERE ts_entrada<?", (agora - 3 * 86400,))
        if len(_raw_cache) > 3000:
            for k in list(_raw_cache.keys())[:1000]:
                del _raw_cache[k]
        if len(_final_cache) > 3000:
            for k in list(_final_cache.keys())[:1000]:
                del _final_cache[k]
        log_db.debug("🗑 Limpeza temp OK")
    except Exception as e:
        log_db.error(f"❌ db_limpar: {e}")

def _db_count_links() -> int:
    try:
        with _db() as db:
            row = db.execute("SELECT COUNT(*) FROM links_cache").fetchone()
            return row[0] if row else 0
    except Exception:
        return 0


