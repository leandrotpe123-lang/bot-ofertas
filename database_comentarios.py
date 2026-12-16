"""
Camada 7 — Banco: estado do REPASSE DE COMENTÁRIOS (pipeline.comentarios).

Responsabilidade ÚNICA: as tabelas `comentario_repasse`, `comentario_dono`
e `comentario_lote`.

  comentario_repasse  o comentário (chat, msg_id) da fonte que foi ACEITO e
                      reservou a resposta ao nosso post `dest` (o ÚLTIMO
                      post publicado do lote dele). `estado`:
                        reservado  a resposta é dele; vai sair (ou saiu e o
                                   processo caiu antes de confirmar)
                        enviado    a resposta saiu: `resposta` é o id da
                                   nossa mensagem no canal (a prova)
                        falhou     o envio falhou; a vaga continua dele
  comentario_lote     os nossos posts publicados do LOTE de cada comentário
                      (chat, msg_id, dest) — a identidade estável do lote é
                      o conjunto dos destinos.
  comentario_dono     o DONO de cada post nosso para o repasse: a primeira
                      fonte que reservou validamente um lote que o contém
                      (dest → chat). Persistente: vale depois do reinício.

A REGRA (decisão do Léo, 09/11/2026 — exclusividade da fonte):
  · a primeira fonte que reserva um lote vira dona de TODOS os posts dele;
  · a dona pode repassar vários comentários DISTINTOS sobre os mesmos
    posts (Fada dos Cupons: "Liberado!" e depois "Esgotado");
  · outra fonte não repassa nada sobre um lote que tem QUALQUER post de
    outra dona (LOTE_DE_OUTRA_FONTE) — não substitui, não assume;
  · lote independente (nenhum post em comum) aceita qualquer fonte: a
    exclusividade é por post, nunca da fonte inteira.

IDEMPOTÊNCIA E CORRIDA — uma transação (BEGIN IMMEDIATE, sob o mutex da
conexão única do processo): duas fontes ao mesmo tempo → uma vence, a outra
recebe LOTE_DE_OUTRA_FONTE. PRIMARY KEY(chat, msg_id): o mesmo comentário
nunca reserva duas vezes (evento repetido, edição, reentrega, reinício).
MESMO_TEXTO: o mesmo texto (sem acento, maiúscula, emoji ou pontuação) da
mesma fonte não sai de novo sobre o mesmo lote. LIMITE: no máximo
MAX_POR_POST respostas sob o mesmo post (no corpus de 66 mil mensagens, a
mesma fonte comentou no máximo 2 vezes o mesmo post).
Comentário recusado pela política nunca chega aqui — não ocupa nada.
No máximo uma vez: `reservado` e `falhou` contam (um reinício no meio do
envio não reenvia — a resposta duplicada é pior que a perdida).
"""
from __future__ import annotations

import unicodedata
from typing import Iterable, Optional

from database_conexao import _db
from logger import log_db

RESERVADO, ENVIADO, FALHOU = "reservado", "enviado", "falhou"
# Respostas de db_comentario_reservar
OK_RESERVA, REPETIDO, ERRO = "reservado", "repetido", "erro"
LOTE_DE_OUTRA_FONTE = "lote_de_outra_fonte"
MESMO_TEXTO, LIMITE = "mesmo_texto", "limite"
MAX_POR_POST = 5


def _chave_texto(texto: str) -> str:
    """O texto sem acento, maiúscula, emoji ou pontuação ("❌ Esgotado!" ==
    "Esgotado ❌")."""
    t = unicodedata.normalize("NFD", (texto or "").lower())
    return "".join(c for c in t if c.isalnum() and unicodedata.category(c) != "Mn")


def db_comentario_reservar(chat: str, msg_id: int, dests: Iterable[int],
                           dest_resposta: int, texto: str, agora: float) -> str:
    """Reserva, numa transação, a resposta do comentário (chat, msg_id) ao
    post `dest_resposta`, em nome do LOTE `dests` (todos os posts nossos
    publicados do lote; `dest_resposta` é um deles). OK_RESERVA | REPETIDO |
    LOTE_DE_OUTRA_FONTE | MESMO_TEXTO | LIMITE | ERRO (banco fora ou pedido
    inválido: o chamador NÃO envia)."""
    lote = sorted({int(d) for d in (dests or ()) if d})
    if not lote or int(dest_resposta) not in lote:
        log_db.error(f"❌ db_comentario_reservar: lote inválido {lote} / {dest_resposta}")
        return ERRO
    chat = str(chat)
    marcas = ",".join("?" * len(lote))
    try:
        with _db() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                if db.execute("SELECT 1 FROM comentario_repasse WHERE chat=? AND msg_id=?",
                              (chat, int(msg_id))).fetchone():
                    db.execute("COMMIT")
                    return REPETIDO
                donos = db.execute(f"SELECT chat FROM comentario_dono WHERE dest IN ({marcas})",
                                   lote).fetchall()
                if any(c != chat for (c,) in donos):
                    db.execute("COMMIT")
                    return LOTE_DE_OUTRA_FONTE
                textos = db.execute(
                    "SELECT r.texto FROM comentario_lote l JOIN comentario_repasse r"
                    "   ON r.chat=l.chat AND r.msg_id=l.msg_id"
                    f" WHERE l.chat=? AND l.dest IN ({marcas})", [chat, *lote]).fetchall()
                if any(_chave_texto(t) == _chave_texto(texto) for (t,) in textos):
                    db.execute("COMMIT")
                    return MESMO_TEXTO
                n = db.execute("SELECT COUNT(*) FROM comentario_repasse WHERE dest=?",
                               (int(dest_resposta),)).fetchone()[0]
                if n >= MAX_POR_POST:
                    db.execute("COMMIT")
                    return LIMITE
                db.executemany("INSERT OR IGNORE INTO comentario_dono(dest,chat,msg_id,ts)"
                               " VALUES(?,?,?,?)", [(d, chat, int(msg_id), agora) for d in lote])
                db.execute(
                    "INSERT INTO comentario_repasse(chat,msg_id,dest,estado,resposta,texto,"
                    "ts,ts_estado) VALUES(?,?,?,?,NULL,?,?,?)",
                    (chat, int(msg_id), int(dest_resposta), RESERVADO, texto, agora, agora))
                db.executemany("INSERT INTO comentario_lote(chat,msg_id,dest) VALUES(?,?,?)",
                               [(chat, int(msg_id), d) for d in lote])
                db.execute("COMMIT")
                return OK_RESERVA
            except Exception:
                db.execute("ROLLBACK")
                raise
    except Exception as e:
        log_db.error(f"❌ db_comentario_reservar: {type(e).__name__}: {e}")
        return ERRO


def db_comentario_desfecho(chat: str, msg_id: int, estado: str, resposta,
                           agora: float) -> None:
    """Fato DEPOIS do I/O: ENVIADO com o id da resposta (prova) ou FALHOU."""
    try:
        with _db() as db:
            db.execute("UPDATE comentario_repasse SET estado=?, resposta=?, ts_estado=?"
                       " WHERE chat=? AND msg_id=?",
                       (estado, resposta, agora, str(chat), int(msg_id)))
    except Exception as e:
        log_db.error(f"❌ db_comentario_desfecho: {type(e).__name__}: {e}")


def db_comentario_de_post(dest: int):
    """(chat, msg_id, estado, resposta) da PRIMEIRA resposta do post, ou None."""
    try:
        with _db() as db:
            return db.execute("SELECT chat,msg_id,estado,resposta FROM comentario_repasse"
                              " WHERE dest=? ORDER BY ts, rowid LIMIT 1", (int(dest),)).fetchone()
    except Exception as e:
        log_db.error(f"❌ db_comentario_de_post: {type(e).__name__}: {e}")
        return None


def db_comentario_dono(dest: int) -> Optional[str]:
    """O chat dono do post `dest` para o repasse, ou None."""
    try:
        with _db() as db:
            row = db.execute("SELECT chat FROM comentario_dono WHERE dest=?",
                             (int(dest),)).fetchone()
        return row[0] if row else None
    except Exception as e:
        log_db.error(f"❌ db_comentario_dono: {type(e).__name__}: {e}")
        return None
