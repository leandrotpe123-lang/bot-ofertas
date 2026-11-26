"""
Camada 7 — Banco: a lista própria de cada lista de afiliado de terceiro.

Responsabilidade ÚNICA: a tabela `ml_lista_propria` — para cada lista
de origem (uuid da lista de outro afiliado), QUAL lista da nossa conta
a espelha, o link curto dela e os itens que JÁ entraram. É o que faz
a mesma lista de origem nunca virar duas listas nossas, e o link
publicado nunca mudar.

Escritor único: plataformas.mercadolivre.lista_propria, sob o lock da
lista de origem. Os fatos só entram depois do I/O que os prova: a
lista depois que o servidor devolveu o id dela; um item depois que o
servidor aceitou a inclusão; o link depois que o servidor o devolveu.

Não participa de identidade, família, decisão nem publicação.
"""
from __future__ import annotations

import json
import time
from typing import Optional, Tuple

from database_conexao import _db


def db_lista_obter(origem: str) -> Tuple[bool, Optional[dict]]:
    """(ok, registro). ok=False é banco indisponível — DIFERENTE de
    "não existe": quem chama não pode criar lista nova sem saber."""
    try:
        with _db() as db:
            row = db.execute(
                "SELECT lista, link, itens FROM ml_lista_propria WHERE origem=?",
                (str(origem),)).fetchone()
    except Exception:
        return False, None
    if row is None:
        return True, None
    try:
        itens = [str(i) for i in json.loads(row[2] or "[]")]
    except Exception:
        itens = []
    return True, {"lista": row[0], "link": row[1] or "", "itens": itens}


def db_lista_gravar(origem: str, lista: str, link: str, itens) -> bool:
    """Grava (ou substitui) o registro inteiro. True = gravado."""
    agora = time.time()
    try:
        with _db() as db:
            antigo = db.execute(
                "SELECT ts FROM ml_lista_propria WHERE origem=?", (str(origem),)).fetchone()
            db.execute(
                "INSERT OR REPLACE INTO ml_lista_propria(origem,lista,link,itens,ts,ts_sync)"
                " VALUES(?,?,?,?,?,?)",
                (str(origem), str(lista), str(link or ""),
                 json.dumps(sorted({str(i) for i in itens})),
                 antigo[0] if antigo else agora, agora))
        return True
    except Exception:
        return False
