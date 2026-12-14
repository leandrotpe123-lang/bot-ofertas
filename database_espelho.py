"""
Camada 7 — Banco: espelho do post no canal de cupons.

Responsabilidade ÚNICA: a tabela `espelho_post` — qual mensagem do
canal de cupons corresponde a qual post do canal principal. É PROJEÇÃO:
não participa de identidade, família, decisão nem convergência. Os
escritores são as operações de pipeline.espelho_cupons, em fila por
post (nunca duas ao mesmo tempo no mesmo post).
"""
from __future__ import annotations

import time
from typing import Optional

from database_conexao import _db

# [Frente M — cupons] Intenção de exclusão do PRÓPRIO worker no canal de
# cupons, em DUAS fases: gravada PENDENTE antes do delete e FEITA quando o
# delete se prova (ou a leitura confirma que a cópia sumiu). Com ela, o
# aviso dessa exclusão nunca é do dono — nem depois de uma queda entre o
# delete e o banco. A PENDENTE que sobra de uma queda ANTES do delete (ou
# de um delete que falhou sem resposta) é conferida pela leitura
# (espelho_cupons.reconciliar_intencoes, no boot): a cópia ainda no ar →
# a intenção sai, e a exclusão do dono depois conta. Guardada por 30 dias
# (um aviso atrasado chega em horas; a cópia apagada não volta).
_GUARDAR_S = 30 * 24 * 3600


def db_espelho_apagando(msg_id_espelho: int) -> Optional[str]:
    """Grava, PENDENTE, que o worker VAI apagar a mensagem `msg_id_espelho`
    do canal de cupons (e esquece as intenções com mais de _GUARDAR_S).
    Devolve o estado ANTERIOR — "nova" (nenhuma tentativa do worker antes),
    "pendente" ou "feita" (uma FEITA nunca volta a PENDENTE: o worker já
    apagou) — ou None sem a intenção gravada: sem ela, quem chama não
    apaga."""
    try:
        agora = time.time()
        mid = int(msg_id_espelho)
        with _db() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute("DELETE FROM espelho_apagando WHERE ts < ?",
                           (agora - _GUARDAR_S,))
                row = db.execute("SELECT feito FROM espelho_apagando"
                                 " WHERE msg_id_espelho=?", (mid,)).fetchone()
                if row is None:
                    db.execute("INSERT INTO espelho_apagando(msg_id_espelho, ts, feito)"
                               " VALUES(?,?,0)", (mid, agora))
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise
        return "nova" if row is None else ("feita" if row[0] else "pendente")
    except Exception:
        return None


def db_espelho_apagou(msg_id_espelho: int) -> None:
    """A exclusão pelo worker se provou (ou a cópia sumiu depois do delete
    dele): a intenção vira FEITA."""
    try:
        with _db() as db:
            db.execute("UPDATE espelho_apagando SET feito=1, ts=? WHERE msg_id_espelho=?",
                       (time.time(), int(msg_id_espelho)))
    except Exception:
        pass


def db_espelho_apagando_pendentes() -> list:
    """TODAS as intenções ainda PENDENTES (o worker caiu antes de provar o
    delete, ou o delete ficou sem resposta), em ordem de id — sem teto: a
    conferência (espelho_cupons.reconciliar_intencoes) as pergunta em lotes
    de 100. A tabela não cresce sem limite: intenção com mais de
    _GUARDAR_S sai a cada gravação."""
    try:
        with _db() as db:
            return [int(r[0]) for r in db.execute(
                "SELECT msg_id_espelho FROM espelho_apagando WHERE feito=0"
                " ORDER BY msg_id_espelho")]
    except Exception:
        return []


def db_espelho_nao_apagou(msg_id_espelho: int) -> None:
    """A cópia provadamente SEGUE no ar (o delete não a apagou): a
    intenção sai, para que uma exclusão do dono depois conte."""
    try:
        with _db() as db:
            db.execute("DELETE FROM espelho_apagando WHERE msg_id_espelho=?",
                       (int(msg_id_espelho),))
    except Exception:
        pass


def db_espelho_get(msg_id_dest: int) -> Optional[int]:
    """msg_id do espelho do post, ou None quando não há espelho."""
    try:
        with _db() as db:
            row = db.execute(
                "SELECT msg_id_espelho FROM espelho_post WHERE msg_id_dest=?",
                (msg_id_dest,)).fetchone()
        return row[0] if row else None
    except Exception:
        return None


def db_espelho_set(msg_id_dest: int, msg_id_espelho: int) -> None:
    try:
        with _db() as db:
            db.execute(
                "INSERT OR REPLACE INTO espelho_post(msg_id_dest,msg_id_espelho,ts)"
                " VALUES(?,?,?)", (msg_id_dest, msg_id_espelho, time.time()))
    except Exception:
        pass


def db_espelho_del(msg_id_dest: int) -> None:
    try:
        with _db() as db:
            db.execute("DELETE FROM espelho_post WHERE msg_id_dest=?",
                       (msg_id_dest,))
    except Exception:
        pass


def db_espelho_ausentar(msg_id_espelho: int) -> Optional[int]:
    """[Frente M — cupons] Aviso de exclusão da mensagem `msg_id_espelho`
    do canal de cupons. Numa transação só: se o PRÓPRIO worker gravou a
    intenção de apagá-la (espelho_apagando — persistente, vale depois de
    reinício), None e nada muda; senão foi o DONO: o vínculo que aponta
    para ELA vira AUSENTE (0) e devolve o post do canal principal. None
    também quando nenhum vínculo aponta para esse id (não é cópia nossa, o
    vínculo já mudou de mensagem ou já está AUSENTE)."""
    try:
        mid = int(msg_id_espelho)
    except (TypeError, ValueError):
        return None
    if mid <= 0:
        return None
    try:
        with _db() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                do_worker = db.execute(
                    "SELECT 1 FROM espelho_apagando WHERE msg_id_espelho=?",
                    (mid,)).fetchone()
                row = None if do_worker else db.execute(
                    "SELECT msg_id_dest FROM espelho_post WHERE msg_id_espelho=?",
                    (mid,)).fetchone()
                if row is not None:
                    db.execute(
                        "UPDATE espelho_post SET msg_id_espelho=0, ts=?"
                        " WHERE msg_id_dest=? AND msg_id_espelho=?",
                        (time.time(), row[0], mid))
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise
        return int(row[0]) if row is not None else None
    except Exception:
        return None


def db_espelho_mover(antigo: int, novo: int) -> None:
    """O post principal foi substituído (apagar+reenviar): o MESMO
    espelho passa a responder pelo msg_id novo."""
    try:
        with _db() as db:
            db.execute(
                "UPDATE espelho_post SET msg_id_dest=?, ts=? WHERE msg_id_dest=?",
                (novo, time.time(), antigo))
    except Exception:
        pass
