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
# (espelho_cupons.reconciliar_intencoes, a cada ciclo da conferência
# periódica): a cópia ainda no ar → a intenção sai, e a exclusão do dono
# depois conta.
#
# GERAÇÃO (`ger`, AUTOINCREMENT — o SQLite nunca reusa um valor, nem depois
# de a linha sair): cada tentativa do worker grava uma geração NOVA. A
# conferência só muda a geração que ela OBSERVOU (db_espelho_nao_apagou,
# db_espelho_sumiu): uma tentativa que começou depois da leitura dela torna
# o resultado obsoleto, e ele não vale.
#
# VALIDADE: _GUARDAR_S (30 dias; um aviso atrasado chega em horas, a cópia
# apagada não volta). Vencida, a intenção não decide nada — nem a autoria
# (db_espelho_ausentar), nem a conferência — e sai na próxima gravação.
_GUARDAR_S = 30 * 24 * 3600


def db_espelho_apagando(msg_id_espelho: int) -> Optional[str]:
    """Grava, PENDENTE e com geração NOVA, que o worker VAI apagar a
    mensagem `msg_id_espelho` do canal de cupons (e esquece as intenções
    vencidas). Devolve o estado ANTERIOR — "nova" (nenhuma tentativa válida
    do worker antes), "pendente" ou "feita" (uma FEITA nunca volta a
    PENDENTE: o worker já apagou; ela fica como está) — ou None sem a
    intenção gravada: sem ela, quem chama não apaga."""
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
                if row is None or not row[0]:
                    # tentativa nova → geração nova (sai e volta: AUTOINCREMENT)
                    db.execute("DELETE FROM espelho_apagando WHERE msg_id_espelho=?", (mid,))
                    db.execute("INSERT INTO espelho_apagando(msg_id_espelho, ts, feito)"
                               " VALUES(?,?,0)", (mid, agora))
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise
        return "nova" if row is None else ("feita" if row[0] else "pendente")
    except Exception:
        return None


def db_espelho_geracao(msg_id_espelho: int) -> Optional[int]:
    """A geração da intenção da mensagem (a tentativa do worker que a
    gravou por último), ou None sem intenção."""
    try:
        with _db() as db:
            row = db.execute("SELECT ger FROM espelho_apagando WHERE msg_id_espelho=?",
                             (int(msg_id_espelho),)).fetchone()
        return int(row[0]) if row is not None else None
    except Exception:
        return None


def db_espelho_apagou(msg_id_espelho: int) -> None:
    """O WORKER provou a exclusão (ou a cópia sumiu durante/depois do delete
    dele): a intenção vira FEITA — e é gravada FEITA mesmo que a linha tenha
    se perdido no meio: a prova é o fato."""
    try:
        with _db() as db:
            db.execute(
                "INSERT INTO espelho_apagando(msg_id_espelho, ts, feito) VALUES(?,?,1)"
                " ON CONFLICT(msg_id_espelho) DO UPDATE SET feito=1, ts=excluded.ts",
                (int(msg_id_espelho), time.time()))
    except Exception:
        pass


def db_espelho_apagando_geracoes() -> dict:
    """{msg_id: geração} de TODAS as intenções PENDENTES válidas (o worker
    caiu antes de provar o delete, ou o delete ficou sem resposta) — sem
    teto. A conferência guarda a geração de cada uma ANTES de perguntar ao
    Telegram (ver GERAÇÃO)."""
    try:
        with _db() as db:
            return {int(i): int(g) for i, g in db.execute(
                "SELECT msg_id_espelho, ger FROM espelho_apagando"
                " WHERE feito=0 AND ts >= ?", (time.time() - _GUARDAR_S,))}
    except Exception:
        return {}


def db_espelho_apagando_pendentes() -> list:
    """Os ids das intenções PENDENTES válidas, em ordem — sem teto."""
    return sorted(db_espelho_apagando_geracoes())


def db_espelho_nao_apagou(msg_id_espelho: int, ger) -> bool:
    """A cópia provadamente SEGUE no ar (o delete não a apagou): a intenção
    sai, para que uma exclusão do dono depois conte — SÓ se ela ainda é a
    PENDENTE da geração `ger` (quem leu). Resultado obsoleto (o worker
    tentou de novo, ou já provou) não muda nada. True = saiu."""
    if ger is None:
        return False
    try:
        with _db() as db:
            return db.execute(
                "DELETE FROM espelho_apagando WHERE msg_id_espelho=? AND feito=0 AND ger=?",
                (int(msg_id_espelho), int(ger))).rowcount > 0
    except Exception:
        return False


def db_espelho_sumiu(msg_id_espelho: int, ger) -> bool:
    """A conferência confirmou (falta dupla) que a cópia sumiu: a PENDENTE
    da geração `ger` vira FEITA (pode ter sido o worker: na dúvida, nada
    sai do principal). Obsoleta não muda nada. True = mudou."""
    if ger is None:
        return False
    try:
        with _db() as db:
            return db.execute(
                "UPDATE espelho_apagando SET feito=1, ts=?"
                " WHERE msg_id_espelho=? AND feito=0 AND ger=?",
                (time.time(), int(msg_id_espelho), int(ger))).rowcount > 0
    except Exception:
        return False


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
    reinício; só a VÁLIDA, até _GUARDAR_S), None e nada muda; senão foi o DONO: o vínculo que aponta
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
                do_worker = db.execute(                 # só intenção VÁLIDA decide
                    "SELECT 1 FROM espelho_apagando WHERE msg_id_espelho=? AND ts >= ?",
                    (mid, time.time() - _GUARDAR_S)).fetchone()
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
