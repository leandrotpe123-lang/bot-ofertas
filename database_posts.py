"""Camada 7 — Banco / Persistência de posts, ofertas e origem.

Responsabilidade ÚNICA: o modelo container/oferta — `post_estado` e
`oferta_index` — e o vínculo `origem_post`.

Por que origem_post mora AQUI e não em módulo próprio: db_registrar_post
grava o vínculo de Origem na MESMA transação do post, por exigência dos
invariantes I4/I5 ("cobertura por construção", ver a docstring da
função). Separar as tabelas separaria a transação e quebraria o
invariante. Origem é apêndice transacional do post, não domínio
autônomo.

NÃO conhece link, cupom nem encurtador.

Usa _db de database_conexao — contrato interno da camada.

Extraído de database sem qualquer alteração de comportamento.
"""
from __future__ import annotations
import time
from typing import Optional

from logger import log_db
from pipeline.resolucao_identidade import eh_chave_forte

# Contrato INTERNO da camada — ver cabeçalho de database_conexao.
from database_conexao import _db

# ─────────────────────────────────────────────────────────────────
# [Frente 8] POSSE × EXIBIÇÃO
#
#   oferta_index  — MEMÓRIA da família: quem é o DONO de cada âncora.
#                   Cresce por união e por aprendizado (absorver).
#   post_exibida  — o que o post EXIBE agora: as âncoras da mensagem
#                   cujo texto está no ar. Muda só quando o conteúdo
#                   muda (publicação, evolução, sincronização).
#
# A fusão se prova SÓ pelo que é exibido: uma âncora aprendida não diz
# que o post mostra aquele produto, cupom ou destino.
#
# POSSE DE ÂNCORA FORTE: um post vivo nunca perde uma âncora forte por
# gravação normal. Só a fusão (db_fundir_posts) e o renascimento
# (`superar`) transferem posse. Âncoras fracas seguem a política de
# sempre (a última gravação aponta).
# ─────────────────────────────────────────────────────────────────
_VIVO_SQL = "janela_fim > ? AND fused_into IS NULL"
_VIVO_PE = "pe.janela_fim > ? AND pe.fused_into IS NULL"


# ── post_estado / oferta_index (modelo container/oferta) ──────────
def db_get_post(msg_id_dest: int) -> Optional[dict]:
    """Estado real do post, consumido por decidir(...)."""
    try:
        with _db() as db:
            row = db.execute(
                "SELECT msg_id_dest,score,texto,plat,lider,janela_fim,"
                "edit_count,ts,midia_chat,score_versao,fused_into,"
                "delete_status,lider_msg"
                " FROM post_estado WHERE msg_id_dest=?",
                (msg_id_dest,)).fetchone()
        if row:
            return {
                "msg_id_dest": row[0], "score": row[1], "texto": row[2],
                "plat": row[3], "lider": row[4] or "",
                "janela_fim": row[5] or 0.0, "edit_count": row[6] or 0,
                "ts": row[7],
                # NÃO normalizar com `or ""`: None (legado) e ""
                # (post sem mídia) são estados DISTINTOS.
                "midia_chat": row[8],
                # NÃO normalizar: None = legado v1, 2 = conteúdo puro.
                "score_versao": row[9],
                # [Frente 8] None = post nunca fundido.
                "fused_into": row[10],
                "delete_status": row[11],
                # [Live/24262] None = legado: SYNC pela regra antiga (chat).
                "lider_msg": row[12],
            }
    except Exception as e:
        log_db.error(f"❌ db_get_post: {e}")
    return None

def db_post_vivo(msg_id_dest: int, agora: float) -> bool:
    """[Canais] O post segue VIVO para ser OPERADO: a régua de toda leitura
    de post vivo deste módulo (_VIVO_SQL: janela aberta e não fundido) e sem
    remoção marcada (delete_status) — a mesma de db_posts_vivos_recentes e
    db_transferir_lideranca. False também quando o banco falha: quem
    pergunta não age sobre o que não provou. Uso: pipeline.transferencia
    (post expirado, fundido ou removido não muda de canal)."""
    try:
        with _db() as db:
            return db.execute(
                f"SELECT 1 FROM post_estado WHERE msg_id_dest=? AND {_VIVO_SQL}"
                " AND delete_status IS NULL", (int(msg_id_dest), agora)).fetchone() is not None
    except Exception as e:
        log_db.error(f"❌ db_post_vivo: {e}")
        return False


def db_overlap_posts(ofertas: list[str]) -> list[tuple[int, int]]:
    """Posts VIVOS que compartilham >=1 oferta com a lista dada, como
    (msg_id_dest, n_sobreposicao), ordenados por sobreposicao desc.
    V3: só entram posts cujo ciclo de vida ainda está aberto
    (post_estado.janela_fim > agora) — a estampa gravada no nascimento
    (vida_oferta) É a autoridade; o overlap apenas não enxerga os mortos.
    Fora da vida, a oferta não casa e renasce como post novo. A retenção
    do banco (30d) volta a ser só lixeira, nunca regra de família.
    [Frente 8] A família de um post é o que ele POSSUI (oferta_index) e o
    que ele EXIBE (post_exibida); post fundido não é candidato.
    Lista vazia → []."""
    if not ofertas:
        return []
    try:
        agora = time.time()
        marcadores = ",".join("?" * len(ofertas))
        with _db() as db:
            rows = db.execute(
                f"SELECT x.msg_id_dest, COUNT(DISTINCT x.identity) AS n"
                f"  FROM (SELECT identity, msg_id_dest FROM oferta_index"
                f"         WHERE identity IN ({marcadores})"
                f"        UNION"
                f"        SELECT identity, msg_id_dest FROM post_exibida"
                f"         WHERE identity IN ({marcadores})) x"
                f"  JOIN post_estado pe ON pe.msg_id_dest = x.msg_id_dest"
                f" WHERE pe.janela_fim > ? AND pe.fused_into IS NULL"
                f" GROUP BY x.msg_id_dest ORDER BY n DESC",
                tuple(ofertas) * 2 + (agora,)).fetchall()
        return [(r[0], r[1]) for r in rows]
    except Exception as e:
        log_db.error(f"❌ db_overlap_posts: {e}")
        return []


def db_posts_vivos_com_prefixo(prefixo: str) -> list[int]:
    """Posts VIVOS (mesma régua de db_overlap_posts: janela aberta e não
    fundido) que possuem ou exibem alguma âncora começando por
    `prefixo`. Uso: adoção de cupom sem nome (familia), que precisa
    enxergar as famílias de assinatura de uma plataforma sem conhecer
    os valores. Prefixo vazio → [].
    [Frente M] Sem o post que o DONO apagou (remoção marcada): ele só
    absorve a própria identidade, nunca é escolhido por adoção ou regra."""
    if not prefixo:
        return []
    padrao = (prefixo.replace("\\", "\\\\").replace("%", "\\%")
              .replace("_", "\\_") + "%")
    try:
        with _db() as db:
            rows = db.execute(
                "SELECT DISTINCT x.msg_id_dest"
                "  FROM (SELECT identity, msg_id_dest FROM oferta_index"
                "         WHERE identity LIKE ? ESCAPE '\\'"
                "        UNION"
                "        SELECT identity, msg_id_dest FROM post_exibida"
                "         WHERE identity LIKE ? ESCAPE '\\') x"
                "  JOIN post_estado pe ON pe.msg_id_dest = x.msg_id_dest"
                f" WHERE {_VIVO_PE} AND pe.delete_status IS NULL"
                " ORDER BY x.msg_id_dest",
                (padrao, padrao, time.time())).fetchall()
        return [r[0] for r in rows]
    except Exception as e:
        log_db.error(f"❌ db_posts_vivos_com_prefixo: {e}")
        return []


def db_textos_que_exibem(identity: str, limite: int = 12) -> list[tuple]:
    """[(msg_id_dest, texto, encerrado, lider)] dos posts VÁLIDOS — vivos ou
    encerrados, enquanto o banco os retém — que EXIBEM `identity`
    (post_exibida), do mais recente ao mais antigo (pela janela), no máximo
    `limite`. UMA consulta (idx_px_identity + a chave de post_estado), só
    leitura.

    Só a EXIBIÇÃO liga o texto à página. post_exibida é a composição do
    conteúdo no ar e é trocada junto com post_estado.texto (publicação,
    evolução, sincronização); oferta_index é a MEMÓRIA de posse e preserva
    âncoras antigas quando o conteúdo muda — juntar as duas associaria uma
    página antiga ao texto NOVO do mesmo post (evidência histórica falsa).

    VÁLIDO: não fundido (o conteúdo vive no sobrevivente) e não apagado
    pelo dono (delete_status). `encerrado`: o ciclo do post acabou — uma
    ocasião PASSADA. `lider`: o chat da mensagem líder (a fonte da ocasião;
    "" no legado). Uso: familia.classe_da_pagina."""
    if not identity or limite <= 0:
        return []
    try:
        with _db() as db:
            rows = db.execute(
                "SELECT pe.msg_id_dest, pe.texto, (pe.janela_fim <= ?),"
                "       COALESCE(pe.lider, '')"
                "  FROM post_exibida px"
                "  JOIN post_estado pe ON pe.msg_id_dest = px.msg_id_dest"
                " WHERE px.identity = ?"
                "   AND pe.fused_into IS NULL AND pe.delete_status IS NULL"
                " ORDER BY pe.janela_fim DESC, pe.msg_id_dest DESC LIMIT ?",
                (time.time(), identity, int(limite))).fetchall()
        return [(r[0], r[1] or "", bool(r[2]), str(r[3] or "")) for r in rows]
    except Exception as e:
        log_db.error(f"❌ db_textos_que_exibem: {e}")
        return []


def db_ofertas_de_post(msg_id_dest: int) -> list[str]:
    """Todas as ofertas que compõem um post (caminho inverso, via
    idx_oi_dest). Usado para calcular ofertas novas na evolução e
    re-apontar na substituição."""
    try:
        with _db() as db:
            rows = db.execute(
                "SELECT identity FROM oferta_index WHERE msg_id_dest=?",
                (msg_id_dest,)).fetchall()
        return [r[0] for r in rows]
    except Exception as e:
        log_db.error(f"❌ db_ofertas_de_post: {e}")
        return []

def db_absorver_ofertas(msg_id_dest: int, ofertas: list[str],
                        herdar_de_morto: bool = False) -> int:
    """Aponta ofertas para um post SEM tocar em post_estado.

    Escreve EXCLUSIVAMENTE em oferta_index. Nenhuma coluna de
    post_estado — texto, score, lider, edit_count, janela_fim,
    midia_chat, ts — é lida ou escrita aqui. É essa restrição, e não
    disciplina do chamador, que garante que aprender uma âncora nova
    jamais altere o vencedor textual, o orçamento de edição, a vida do
    ciclo ou a mídia publicada.

    NÃO REAPONTA âncora de outro post VIVO. `identity` é PRIMARY KEY de
    oferta_index: um INSERT OR REPLACE cego roubaria a âncora do post
    a que ela já pertence. Absorção é APRENDIZADO, não evolução — só
    entram âncoras órfãs (ou já deste post). Reapontar âncora de post
    vivo é privilégio de db_registrar_post, no caminho de
    evolução/renascimento.

    [Destino comum] `herdar_de_morto`: dono MORTO conta como órfão — a
    mesma régua de db_overlap_posts (janela aberta e não fundido). Só
    quem chama com prova forte de que a mensagem é a do post (o encontro
    por destino: mesma página, benefício provado igual, um candidato)
    pede a herança. Caso do replay de 14/11: a âncora `amazon|cupb|v:20-60`
    ainda pertencia ao post de 13/11, de ciclo encerrado; o post VIVO do
    mesmo cupom não a aprendia, e a fonte seguinte, só com ela, abria um
    post duplicado. Sem o parâmetro, nada muda: herdar em todo caminho
    faria a família por chave atravessar as janelas da Frente M (medido
    no replay da semana: ML a 55 min, "renovados" da mesma fonte).

    Idempotente. Devolve quantas âncoras foram efetivamente
    aprendidas; reexecutar com o mesmo conjunto devolve 0.
    """
    if not ofertas:
        return 0
    try:
        agora = time.time()
        with _db() as db:
            aprendidas = 0
            for oferta in ofertas:
                row = db.execute(
                    "SELECT oi.msg_id_dest, pe.janela_fim, pe.fused_into"
                    "  FROM oferta_index oi LEFT JOIN post_estado pe"
                    "    ON pe.msg_id_dest = oi.msg_id_dest"
                    " WHERE oi.identity=?", (oferta,)).fetchone()
                if row is not None:
                    dono, fim, fundido = row
                    if dono == msg_id_dest:
                        continue      # já é deste post
                    if not herdar_de_morto:
                        continue      # já tem dono — nunca rouba
                    if fim is not None and fim > agora and fundido is None:
                        continue      # dono VIVO — nunca rouba
                    db.execute(       # dono morto: âncora órfã
                        "UPDATE oferta_index SET msg_id_dest=?, ts=?"
                        " WHERE identity=?", (msg_id_dest, agora, oferta))
                    aprendidas += 1
                    continue
                db.execute(
                    "INSERT INTO oferta_index(identity,msg_id_dest,ts)"
                    " VALUES(?,?,?)",
                    (oferta, msg_id_dest, agora))
                aprendidas += 1
        return aprendidas
    except Exception as e:
        log_db.error(f"❌ db_absorver_ofertas: {e}")
        return 0

def db_registrar_post(msg_id_dest: int, ofertas: list[str], score: int,
                      texto: str, plat: str, lider: str = "",
                      janela_fim: float = 0.0, edit_count: int = 0,
                      *, chat_origem: str = "", msg_id_origem: int = 0,
                      midia_chat: Optional[str] = None,
                      score_versao: Optional[int] = None,
                      exibidas: Optional[list[str]] = None,
                      superar: Optional[int] = None,
                      lider_msg: Optional[int] = None,
                      substitui: Optional[int] = None):

    """Upsert do estado do post + mapeamento de cada oferta→post.
    Serve para publicação nova E evolução (idempotente).
    Se (chat_origem, msg_id_origem) vierem, grava o vínculo Origem na
    MESMA transação (invariantes I4/I5 — cobertura por construção).

    [Frente 8]
    `exibidas` — composição que o post passa a EXIBIR (âncoras da
      mensagem cujo texto está no ar). None = conteúdo não mudou:
      a composição gravada é preservada.
    `superar` — post que este SUPERA por renascimento: ele cede as
      âncoras e deixa de ser considerado exibidor (vira histórico).
    Âncora FORTE com dono vivo diferente NÃO é tomada: sobreposição
    parcial não é prova de nada; só a fusão transfere posse.

    `lider_msg` — msg_id de origem cujo TEXTO passou a estar no ar
      (publicação nova, evolução). None = preserva o atual (sincronização,
      mídia, gravações que não trocam o texto).

    `substitui` — corpo físico ANTIGO que este substitui (apagar+reenviar):
      TODAS as origens dele passam a este, não só a que disparou a troca
      (I5). Sem isso, as outras fontes do post ficavam apontando para uma
      mensagem que não existe mais."""
    try:
        agora = time.time()
        with _db() as db:
            # midia_chat=None significa PRESERVAR o valor atual (o
            # COALESCE resolve contra a própria linha). Só quem decide
            # mídia passa valor explícito — "" (post sem mídia) ou o
            # chat de origem. Nunca gravamos NULL de propósito: NULL é
            # exclusivamente o legado pré-Fase 2.
            # fused_into/delete_status são SEMPRE preservados: nenhuma
            # gravação de conteúdo desfaz uma fusão.
            db.execute(
                "INSERT OR REPLACE INTO post_estado"
                "(msg_id_dest,score,texto,plat,lider,"
                "janela_fim,edit_count,ts,midia_chat,score_versao,"
                "fused_into,delete_status,lider_msg)"
                " VALUES(?,?,?,?,?,?,?,?,"
                " COALESCE(?,(SELECT midia_chat FROM post_estado"
                "             WHERE msg_id_dest=?)),"
                " COALESCE(?,(SELECT score_versao FROM post_estado"
                "             WHERE msg_id_dest=?)),"
                " (SELECT fused_into FROM post_estado WHERE msg_id_dest=?),"
                " (SELECT delete_status FROM post_estado"
                "   WHERE msg_id_dest=?),"
                " COALESCE(?,(SELECT lider_msg FROM post_estado"
                "             WHERE msg_id_dest=?)))",
                (msg_id_dest, score, texto, plat, lider,
                 janela_fim, edit_count, agora,
                 midia_chat, msg_id_dest,
                 score_versao, msg_id_dest,
                 msg_id_dest, msg_id_dest,
                 lider_msg, msg_id_dest))
            preservadas = []
            for oferta in ofertas:
                if not eh_chave_forte(oferta):
                    db.execute(
                        "INSERT OR REPLACE INTO oferta_index"
                        "(identity,msg_id_dest,ts) VALUES(?,?,?)",
                        (oferta, msg_id_dest, agora))
                    continue
                cur = db.execute(
                    "INSERT INTO oferta_index(identity,msg_id_dest,ts)"
                    " VALUES(?,?,?)"
                    " ON CONFLICT(identity) DO UPDATE SET"
                    "  msg_id_dest=excluded.msg_id_dest, ts=excluded.ts"
                    " WHERE oferta_index.msg_id_dest = excluded.msg_id_dest"
                    "    OR oferta_index.msg_id_dest = ?"
                    "    OR NOT EXISTS (SELECT 1 FROM post_estado pe"
                    "      WHERE pe.msg_id_dest = oferta_index.msg_id_dest"
                    f"       AND {_VIVO_PE})",
                    (oferta, msg_id_dest, agora,
                     superar if superar is not None else -1, agora))
                if cur.rowcount == 0:
                    preservadas.append(oferta)
            if superar is not None:
                db.execute("DELETE FROM post_exibida WHERE msg_id_dest=?",
                           (superar,))
            if exibidas is not None:
                db.execute("DELETE FROM post_exibida WHERE msg_id_dest=?",
                           (msg_id_dest,))
                db.executemany(
                    "INSERT OR IGNORE INTO post_exibida"
                    "(msg_id_dest,identity,ts) VALUES(?,?,?)",
                    [(msg_id_dest, e, agora) for e in exibidas])
            if preservadas:
                log_db.info(
                    f"🧷 [ANCORA_PRESERVADA] post:{msg_id_dest} não toma "
                    f"{sorted(preservadas)} — já têm dono vivo (só a fusão "
                    f"transfere posse)")
            if substitui is not None:
                db.execute(
                    "UPDATE origem_post SET dest=?, ts=? WHERE dest=?",
                    (msg_id_dest, agora, substitui))
            if chat_origem and msg_id_origem:
                db.execute(
                    "INSERT OR REPLACE INTO origem_post"
                    "(chat,msg_id,dest,ts) VALUES(?,?,?,?)",
                    (chat_origem, msg_id_origem, msg_id_dest, agora))
    except Exception as e:
        log_db.error(f"❌ db_registrar_post: {e}")

def db_origem_get(chat: str, msg_id: int):
    """Vínculo Origem (Fase 1): dest do post lógico desta origem, ou None."""
    try:
        with _db() as db:
            row = db.execute(
                "SELECT dest FROM origem_post WHERE chat=? AND msg_id=?",
                (chat, msg_id)).fetchone()
        return int(row[0]) if row else None
    except Exception as e:
        log_db.error(f"❌ db_origem_get: {e}")
        return None


def db_origem_set(chat: str, msg_id: int, dest: int,
                  provisorio: bool = False):
    """REPLACE idempotente do vínculo Origem (I1). `provisorio`: o vínculo
    nasceu de um encontro FRACO (pipeline.origem)."""
    try:
        with _db() as db:
            db.execute(
                "INSERT OR REPLACE INTO origem_post"
                "(chat,msg_id,dest,ts,provisorio) VALUES(?,?,?,?,?)",
                (chat, msg_id, dest, time.time(), 1 if provisorio else 0))
    except Exception as e:
        log_db.error(f"❌ db_origem_set: {e}")


def db_origem_provisorio(chat: str, msg_id: int) -> bool:
    """O vínculo desta origem é PROVISÓRIO? Sem vínculo, ou na dúvida (erro
    de leitura): False — o vínculo vale como sempre valeu."""
    try:
        with _db() as db:
            row = db.execute(
                "SELECT provisorio FROM origem_post WHERE chat=? AND msg_id=?",
                (chat, msg_id)).fetchone()
        return bool(row and row[0])
    except Exception as e:
        log_db.error(f"❌ db_origem_provisorio: {e}")
        return False


def db_desvincular_origem(chat: str, msg_id: int, dest: int,
                          agora: float) -> tuple:
    """A FONTE APAGOU a mensagem (chat, msg_id). Numa transação só:
      1. confirma que o vínculo ainda aponta para `dest` — o chamador
         segura o lock do post `dest`, e fusão e substituição só mudam
         vínculo sob esse lock;
      2. apaga o vínculo;
      3. se o post ficou SEM NENHUMA origem, encerra a vida dele, marca a
         remoção física 'pendente' e apaga a composição exibida e as
         âncoras (oferta_index): deixa de existir para família, decisão
         e convergência — a identidade é esquecida.
    Devolve (situação, n):
      ("sem_vinculo", 0)    o vínculo já não existe;
      ("mudou", novo_dest)  o vínculo aponta para outro post: refazer;
      ("mantido", restam)   outras origens ainda seguram o post;
      ("sem_post", 0)       o post saiu do banco (retenção);
      ("ja_removido", 0)    post fundido ou já encerrado para remoção;
      ("morto", 0)          encerrado agora: remover do canal;
      ("erro", 0)           nada mudou (rollback)."""
    try:
        with _db() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                row = db.execute(
                    "SELECT dest FROM origem_post WHERE chat=? AND msg_id=?",
                    (chat, msg_id)).fetchone()
                if row is None:
                    res = ("sem_vinculo", 0)
                elif int(row[0]) != dest:
                    res = ("mudou", int(row[0]))
                else:
                    db.execute(
                        "DELETE FROM origem_post WHERE chat=? AND msg_id=?",
                        (chat, msg_id))
                    pe = db.execute(
                        "SELECT fused_into, delete_status FROM post_estado"
                        " WHERE msg_id_dest=?", (dest,)).fetchone()
                    restam = db.execute(
                        "SELECT COUNT(*) FROM origem_post WHERE dest=?",
                        (dest,)).fetchone()[0]
                    if pe is None:
                        res = ("sem_post", 0)
                    elif pe[0] is not None or pe[1] is not None:
                        res = ("ja_removido", 0)
                    elif restam:
                        res = ("mantido", restam)
                    else:
                        db.execute(
                            "UPDATE post_estado SET janela_fim=MIN(janela_fim, ?),"
                            " delete_status='pendente' WHERE msg_id_dest=?",
                            (agora, dest))
                        db.execute(
                            "DELETE FROM post_exibida WHERE msg_id_dest=?",
                            (dest,))
                        # ESQUECE a identidade: o post apagado não é dono
                        # de âncora nenhuma (a repostagem nasce limpa).
                        db.execute(
                            "DELETE FROM oferta_index WHERE msg_id_dest=?",
                            (dest,))
                        res = ("morto", 0)
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise
        return res
    except Exception as e:
        log_db.error(f"❌ db_desvincular_origem: {e}")
        return ("erro", 0)


def db_silenciar_post_apagado(dest: int, agora: float) -> str:
    """[Frente M] O DONO apagou o post `dest` do canal e não há post vivo da
    mesma campanha para recebê-lo (com post que ficou, o caminho é a fusão:
    db_fundir_posts). Numa transação só, se o post está vivo e não foi
    fundido nem encerrado: marca a remoção física 'pendente' e apaga a
    composição EXIBIDA — nada dele está no ar, e a convergência só enxerga o que é
    exibido. A vida, as âncoras (oferta_index) e o vínculo de origem NÃO
    mudam: até o fim da vida ele segue dono da identidade, e a publicação
    absorve o que chegar para ele sem tocar o canal (pipeline.publicacao).
    Esquecer a identidade, como na exclusão pela FONTE, traria o post
    apagado de volta na edição da própria fonte (NOVO ENVIO).
    Devolve:
      "silenciado"   apagado do ar, dono da identidade até o fim da vida;
      "ja_removido"  fundido, encerrado ou com remoção já marcada;
      "fora_da_vida" a vida já tinha acabado: só marca a remoção;
      "sem_post"     o post não está no banco;
      "erro"         nada mudou (rollback)."""
    try:
        with _db() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                pe = db.execute(
                    "SELECT fused_into, delete_status, janela_fim FROM post_estado"
                    " WHERE msg_id_dest=?", (dest,)).fetchone()
                if pe is None:
                    res = "sem_post"
                elif pe[0] is not None or pe[1] is not None:
                    res = "ja_removido"
                elif float(pe[2] or 0.0) <= agora:
                    # vida já acabou: nada a esquecer — a remoção fica
                    # marcada.
                    db.execute(
                        "UPDATE post_estado SET delete_status='pendente'"
                        " WHERE msg_id_dest=?", (dest,))
                    res = "fora_da_vida"
                else:
                    db.execute(
                        "UPDATE post_estado SET delete_status='pendente'"
                        " WHERE msg_id_dest=?", (dest,))
                    db.execute("DELETE FROM post_exibida WHERE msg_id_dest=?",
                               (dest,))
                    res = "silenciado"
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise
        return res
    except Exception as e:
        log_db.error(f"❌ db_silenciar_post_apagado: {e}")
        return "erro"


def db_posts_vivos_recentes(agora: float, limite: int = 100) -> list[int]:
    """[Frente M] Posts VIVOS (janela aberta, não fundidos, sem remoção
    marcada), do mais novo para o mais antigo — o lote que a conferência
    do destino pergunta ao Telegram (até 100 ids por chamada)."""
    try:
        with _db() as db:
            return [int(r[0]) for r in db.execute(
                f"SELECT msg_id_dest FROM post_estado WHERE {_VIVO_SQL}"
                " AND delete_status IS NULL"
                " ORDER BY msg_id_dest DESC LIMIT ?",
                (agora, int(limite))).fetchall()]
    except Exception as e:
        log_db.error(f"❌ db_posts_vivos_recentes: {e}")
        return []


def db_origens_do_post(dest: int) -> list:
    """[(chat, msg_id)] das origens ligadas ao post, da ligação mais
    recente para a mais antiga."""
    try:
        with _db() as db:
            return [(r[0], int(r[1])) for r in db.execute(
                "SELECT chat, msg_id FROM origem_post WHERE dest=?"
                " ORDER BY ts DESC, chat DESC, msg_id DESC", (dest,)).fetchall()]
    except Exception as e:
        log_db.error(f"❌ db_origens_do_post: {e}")
        return []


def _lider_ligado(db, dest: int, lider: str, lider_msg) -> bool:
    if lider_msg is None:                    # legado: líder por canal
        q = ("SELECT 1 FROM origem_post WHERE dest=? AND chat=?",
             (dest, lider))
    else:
        q = ("SELECT 1 FROM origem_post WHERE dest=? AND chat=? AND msg_id=?",
             (dest, lider, lider_msg))
    return db.execute(*q).fetchone() is not None


def db_transferir_lideranca(dest: int, chat: str, msg_id: int,
                            agora: float) -> bool:
    """SUCESSÃO — a mensagem (chat, msg_id) passa a ser a LÍDER do post.
    Numa transação, só se TUDO continua valendo: post vivo, não fundido,
    não encerrado; a líder atual não está mais entre as origens; e a
    sucessora ainda está ligada ao post. Texto e score não mudam aqui: a
    sincronização com a mensagem da sucessora é que os troca."""
    try:
        with _db() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                pe = db.execute(
                    "SELECT lider, lider_msg FROM post_estado"
                    f" WHERE msg_id_dest=? AND {_VIVO_SQL}"
                    " AND delete_status IS NULL", (dest, agora)).fetchone()
                ok = (pe is not None and bool(pe[0])
                      and not _lider_ligado(db, dest, pe[0], pe[1])
                      and db.execute(
                          "SELECT 1 FROM origem_post WHERE chat=? AND msg_id=?"
                          " AND dest=?", (chat, msg_id, dest)).fetchone()
                      is not None)
                if ok:
                    db.execute(
                        "UPDATE post_estado SET lider=?, lider_msg=?"
                        " WHERE msg_id_dest=?", (chat, msg_id, dest))
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise
        return ok
    except Exception as e:
        log_db.error(f"❌ db_transferir_lideranca: {e}")
        return False


def db_mover_post(antiga: int, nova: int) -> bool:
    """[Canais] O post mudou de canal (pipeline.canais): a chave dele passa de
    `antiga` a `nova` em TODO lugar que aponta para ele — estado, índice de
    ofertas, composição exibida, origens, os fundidos nele, a cópia antiga e
    os comentários — e a transferência (post_transferencia) FECHA, numa
    transação só. Nada é recalculado: é o mesmo post.

    IDEMPOTENTE (a retomada pode repetir): True = não resta post sob
    `antiga` — movido agora, já movido antes, ou o post saiu do banco no
    meio (substituição, retenção) — e a transferência está fechada. False =
    nada mudou: as DUAS chaves têm post (conflito: ninguém escolhe), ou o
    banco falhou. A decisão é toda lida dentro da transação."""
    try:
        antiga, nova = int(antiga), int(nova)
        with _db() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                tem_antiga = db.execute("SELECT 1 FROM post_estado WHERE msg_id_dest=?",
                                        (antiga,)).fetchone() is not None
                tem_nova = db.execute("SELECT 1 FROM post_estado WHERE msg_id_dest=?",
                                      (nova,)).fetchone() is not None
                if tem_antiga and tem_nova:
                    db.execute("ROLLBACK")
                    return False
                if tem_antiga:
                    for sql in (
                            "UPDATE post_estado SET msg_id_dest=? WHERE msg_id_dest=?",
                            "UPDATE post_estado SET fused_into=? WHERE fused_into=?",
                            "UPDATE oferta_index SET msg_id_dest=? WHERE msg_id_dest=?",
                            "UPDATE post_exibida SET msg_id_dest=? WHERE msg_id_dest=?",
                            "UPDATE origem_post SET dest=? WHERE dest=?",
                            "UPDATE comentario_repasse SET dest=? WHERE dest=?",
                            "UPDATE comentario_dono SET dest=? WHERE dest=?",
                            "UPDATE comentario_lote SET dest=? WHERE dest=?",
                            "UPDATE conflito_estrutural SET alvo=? WHERE alvo=?"):
                        db.execute(sql, (nova, antiga))
                db.execute("DELETE FROM post_transferencia WHERE antiga=?", (antiga,))
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise
        return True
    except Exception as e:
        log_db.error(f"❌ db_mover_post {antiga}→{nova}: {e}")
        return False


# ─────────────────────────────────────────────────────────────────
# [Canais] TRANSFERÊNCIA — o diário da mudança de canal
# (pipeline.transferencia). Uma linha por post EM mudança, escrita ANTES de
# cada passo no Telegram; some quando a mudança termina (db_mover_post, na
# mesma transação da troca de chave) ou é desfeita (db_transferencia_fechar).
#   pedida   — gravada antes da cópia (a cópia pode ou não ter saído); `topo`
#              é o maior id do canal novo ANTES dela: a cópia, se saiu, está
#              acima dele;
#   copiada  — a cópia `nova` existe; o worker AINDA NÃO pediu a exclusão do
#              antigo (se o antigo sumiu, não foi o worker);
#   apagando — gravada ANTES de pedir a exclusão do antigo;
#   apagada  — o antigo saiu com prova (ou o dono adotou a cópia da
#              congelada); falta só a troca de chave;
#   desfazer — a mudança não acontece; falta só a cópia sair;
#   congelada — o antigo sumiu sem a prova de que foi o worker e a cópia
#              está no ar: espera a resolução manual (pipeline.transferencia).
# Cada escritor devolve False sem gravar (nunca levanta): sem o registro,
# quem chama não dá o passo seguinte no Telegram.
# ─────────────────────────────────────────────────────────────────
_COLS_TRANSFERENCIA = "antiga, canal, nova, fase, assinatura, ts, tentativas, topo"


def _transferencia_dict(row) -> dict:
    return {"antiga": row[0], "canal": row[1], "nova": row[2], "fase": row[3],
            "assinatura": row[4], "ts": row[5], "tentativas": row[6], "topo": row[7]}


def db_transferencia_abrir(antiga: int, canal: str, assinatura: str, ts: float,
                           topo: Optional[int] = None) -> bool:
    """Grava a mudança PEDIDA. False: já há uma mudança deste post em
    aberto, ou o banco falhou."""
    try:
        with _db() as db:
            cur = db.execute(
                "INSERT OR IGNORE INTO post_transferencia(antiga, canal, nova, fase,"
                " assinatura, ts, topo) VALUES(?,?,NULL,'pedida',?,?,?)",
                (int(antiga), str(canal), str(assinatura), float(ts),
                 None if topo is None else int(topo)))
        return cur.rowcount == 1
    except Exception as e:
        log_db.error(f"❌ db_transferencia_abrir {antiga}: {e}")
        return False


def db_transferencia_copiada(antiga: int, nova: int) -> bool:
    """A cópia existe: `nova` é a chave dela. Só a partir de 'pedida'."""
    try:
        with _db() as db:
            cur = db.execute(
                "UPDATE post_transferencia SET fase='copiada', nova=?"
                " WHERE antiga=? AND fase='pedida'", (int(nova), int(antiga)))
        return cur.rowcount == 1
    except Exception as e:
        log_db.error(f"❌ db_transferencia_copiada {antiga}→{nova}: {e}")
        return False


def db_transferencia_apagando(antiga: int) -> bool:
    """O worker VAI pedir a exclusão do antigo (gravado antes do pedido).
    Só a partir de 'copiada'."""
    try:
        with _db() as db:
            cur = db.execute(
                "UPDATE post_transferencia SET fase='apagando'"
                " WHERE antiga=? AND fase='copiada'", (int(antiga),))
        return cur.rowcount == 1
    except Exception as e:
        log_db.error(f"❌ db_transferencia_apagando {antiga}: {e}")
        return False


def db_transferencia_congelada(antiga: int) -> bool:
    """O antigo sumiu sem a prova de que foi o worker, com a cópia no ar:
    nada automático até a resolução manual. Só a partir de 'apagando'."""
    try:
        with _db() as db:
            cur = db.execute(
                "UPDATE post_transferencia SET fase='congelada'"
                " WHERE antiga=? AND fase='apagando'", (int(antiga),))
        return cur.rowcount == 1
    except Exception as e:
        log_db.error(f"❌ db_transferencia_congelada {antiga}: {e}")
        return False


def db_transferencia_apagada(antiga: int) -> bool:
    """O antigo saiu com prova (a partir de 'apagando'), ou o dono adotou a
    cópia da mudança congelada (a partir de 'congelada')."""
    try:
        with _db() as db:
            cur = db.execute(
                "UPDATE post_transferencia SET fase='apagada'"
                " WHERE antiga=? AND fase IN ('apagando','congelada')", (int(antiga),))
        return cur.rowcount == 1
    except Exception as e:
        log_db.error(f"❌ db_transferencia_apagada {antiga}: {e}")
        return False


def db_transferencia_desfazer(antiga: int) -> bool:
    """Decidido que a mudança não acontece (antes de a cópia sair). Só a
    partir de 'pedida' ou 'copiada' — a 'apagada' só conclui."""
    try:
        with _db() as db:
            cur = db.execute(
                "UPDATE post_transferencia SET fase='desfazer'"
                " WHERE antiga=? AND fase IN ('pedida','copiada','apagando','desfazer',"
                "'congelada')", (int(antiga),))
        return cur.rowcount == 1
    except Exception as e:
        log_db.error(f"❌ db_transferencia_desfazer {antiga}: {e}")
        return False


def db_transferencia_fechar(antiga: int) -> bool:
    """A mudança foi DESFEITA (ou não havia o que trocar): a linha sai."""
    try:
        with _db() as db:
            db.execute("DELETE FROM post_transferencia WHERE antiga=?", (int(antiga),))
        return True
    except Exception as e:
        log_db.error(f"❌ db_transferencia_fechar {antiga}: {e}")
        return False


def db_transferencia_tentou(antiga: int) -> None:
    """Uma retomada que não fechou a mudança (para o log)."""
    try:
        with _db() as db:
            db.execute("UPDATE post_transferencia SET tentativas=tentativas+1"
                       " WHERE antiga=?", (int(antiga),))
    except Exception as e:
        log_db.error(f"❌ db_transferencia_tentou {antiga}: {e}")


def db_transferencia(antiga: int) -> Optional[dict]:
    """A mudança em aberto do post `antiga` (ou None)."""
    try:
        with _db() as db:
            row = db.execute(f"SELECT {_COLS_TRANSFERENCIA} FROM post_transferencia"
                             " WHERE antiga=?", (int(antiga),)).fetchone()
        return _transferencia_dict(row) if row else None
    except Exception as e:
        log_db.error(f"❌ db_transferencia {antiga}: {e}")
        return None


def db_chaves_ocupadas(chaves) -> Optional[set]:
    """Entre `chaves`, as que o banco CONHECE: post (vivo ou não) ou cópia
    nova de uma mudança em aberto. None: o banco falhou, e quem chama não
    decide nada com isso."""
    try:
        ks = sorted({int(k) for k in chaves})
        if not ks:
            return set()
        marcas = ",".join("?" * len(ks))
        with _db() as db:
            ocupadas = {r[0] for r in db.execute(
                f"SELECT msg_id_dest FROM post_estado WHERE msg_id_dest IN ({marcas})", ks)}
            ocupadas |= {r[0] for r in db.execute(
                f"SELECT nova FROM post_transferencia WHERE nova IN ({marcas})", ks)}
        return ocupadas
    except Exception as e:
        log_db.error(f"❌ db_chaves_ocupadas: {e}")
        return None


def db_transferencias() -> list:
    """Todas as mudanças em aberto, as mais antigas primeiro. LEVANTA na
    falha: diário ilegível não se confunde com diário vazio (o boot não
    sobe sem ele — pipeline.transferencia.carregar)."""
    try:
        with _db() as db:
            rows = db.execute(f"SELECT {_COLS_TRANSFERENCIA} FROM post_transferencia"
                              " ORDER BY ts, antiga").fetchall()
        return [_transferencia_dict(r) for r in rows]
    except Exception as e:
        log_db.error(f"❌ db_transferencias: {e}")
        raise


def db_remover_post(msg_id_dest: int):
    """Apaga o post e TODAS as suas ofertas do índice. Uso restrito ao
    fallback de SUBSTITUIÇÃO (msg antiga apagada no Telegram, nova criada),
    chamado no id ANTIGO antes de db_registrar_post(novo, ...). As ofertas
    levadas à nova msg são reapontadas pelo próprio INSERT OR REPLACE do
    db_registrar_post; esta função existe para (a) remover o post_estado
    órfão e (b) impedir que ofertas do post antigo NÃO levadas à nova msg
    fiquem apontando para uma mensagem já apagada. NÃO usar no caminho de
    EDIÇÃO (msg_id preservado) — ali apagaria o post vivo."""
    try:
        with _db() as db:
            db.execute("DELETE FROM post_estado WHERE msg_id_dest=?",
                       (msg_id_dest,))
            db.execute("DELETE FROM oferta_index WHERE msg_id_dest=?",
                       (msg_id_dest,))
            db.execute("DELETE FROM post_exibida WHERE msg_id_dest=?",
                       (msg_id_dest,))
    except Exception as e:
        log_db.error(f"❌ db_remover_post: {e}")


# ─────────────────────────────────────────────────────────────────
# [Frente 8] COMPOSIÇÃO EXIBIDA, FUSÃO E TOMBSTONE
# ─────────────────────────────────────────────────────────────────
def db_exibida(msg_id_dest: int) -> set:
    """Composição que o post EXIBE agora (vazio: legado ou sem conteúdo)."""
    try:
        with _db() as db:
            return {r[0] for r in db.execute(
                "SELECT identity FROM post_exibida WHERE msg_id_dest=?",
                (msg_id_dest,)).fetchall()}
    except Exception as e:
        log_db.error(f"❌ db_exibida: {e}")
        return set()


def db_composicoes(ids, agora: float) -> dict:
    """{msg_id: (chaves exibidas, score)} de cada post da lista que está
    VIVO e não fundido. Releitura sob os locks da consolidação."""
    # -1 é o post HIPOTÉTICO da auditoria (convergencia.auditar_composicao);
    # a chave negativa de verdade é o post do canal de cupons (pipeline.canais)
    ids = [i for i in ids if i is not None and i != -1]
    if not ids:
        return {}
    try:
        ph = ",".join("?" * len(ids))
        with _db() as db:
            rows = db.execute(
                f"SELECT pe.msg_id_dest, pe.score, px.identity"
                f"  FROM post_estado pe"
                f"  LEFT JOIN post_exibida px ON px.msg_id_dest = pe.msg_id_dest"
                f" WHERE pe.msg_id_dest IN ({ph}) AND {_VIVO_PE}",
                (*ids, agora)).fetchall()
        comp: dict = {}
        for mid, score, ident in rows:
            chaves, _ = comp.get(mid, (set(), score))
            if ident is not None:
                chaves.add(ident)
            comp[mid] = (chaves, score or 0)
        return comp
    except Exception as e:
        log_db.error(f"❌ db_composicoes: {e}")
        return {}


def db_vizinhos(chaves, excluir, agora: float, limite: int = 50) -> dict:
    """{msg_id: (chaves exibidas, score)} dos posts VIVOS, não fundidos e
    fora de `excluir`, que EXIBEM ao menos uma das `chaves`. Uma consulta
    indexada (idx_px_identity) + a composição completa deles."""
    chaves = [k for k in (chaves or ()) if k]
    if not chaves:
        return {}
    excl = [x for x in (excluir or ()) if x is not None]
    try:
        ph = ",".join("?" * len(chaves))
        filtro = (f" AND a.msg_id_dest NOT IN ({','.join('?' * len(excl))})"
                  if excl else "")
        with _db() as db:
            ids = [r[0] for r in db.execute(
                f"SELECT DISTINCT a.msg_id_dest FROM post_exibida a"
                f"  JOIN post_estado pe ON pe.msg_id_dest = a.msg_id_dest"
                f" WHERE a.identity IN ({ph}){filtro} AND {_VIVO_PE}"
                f" ORDER BY a.msg_id_dest LIMIT ?",
                (*chaves, *excl, agora, limite)).fetchall()]
        return db_composicoes(ids, agora) if ids else {}
    except Exception as e:
        log_db.error(f"❌ db_vizinhos: {e}")
        return {}


def db_fundir_posts(sobrevivente: int, perdedores: list[int],
                    agora: float, donos: Optional[dict] = None) -> list[int]:
    """FUSÃO ATÔMICA — a única operação que transfere posse de âncora
    forte entre posts vivos. Numa transação só, para cada perdedor:
      1. reconfirma que ele e o sobrevivente estão vivos e não fundidos;
      2. o sobrevivente HERDA o maior fim de vida (a vida da identidade
         transferida não é encurtada pela fusão);
      3. transfere TODAS as âncoras dele (memória) ao sobrevivente e,
         para as fortes listadas em `donos`, ao post que as EXIBE;
      4. grava fused_into=sobrevivente, encerra a vida e marca a
         remoção física como 'pendente';
      5. reaponta quem já tinha sido fundido nele (cadeia de 1 salto);
      6. apaga a composição exibida dele (não exibe mais nada);
      7. redireciona as origens dele ao sobrevivente.
    Devolve os perdedores efetivamente fundidos. Qualquer erro desfaz
    a transação inteira: nunca há fusão pela metade."""
    if not perdedores:
        return []
    feitos: list[int] = []
    donos = donos or {}
    try:
        with _db() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                ok = db.execute(
                    f"SELECT 1 FROM post_estado WHERE msg_id_dest=?"
                    f" AND {_VIVO_SQL}", (sobrevivente, agora)).fetchone()
                for p in ([] if not ok else perdedores):
                    if p == sobrevivente:
                        continue
                    vivo = db.execute(
                        f"SELECT janela_fim FROM post_estado WHERE msg_id_dest=?"
                        f" AND {_VIVO_SQL}", (p, agora)).fetchone()
                    if not vivo:
                        continue
                    db.execute(
                        "UPDATE post_estado SET janela_fim=MAX(janela_fim, ?)"
                        " WHERE msg_id_dest=?", (vivo[0], sobrevivente))
                    chaves_p = [r[0] for r in db.execute(
                        "SELECT identity FROM oferta_index WHERE msg_id_dest=?",
                        (p,)).fetchall()]
                    db.execute(
                        "UPDATE oferta_index SET msg_id_dest=?, ts=?"
                        " WHERE msg_id_dest=?", (sobrevivente, agora, p))
                    for k in chaves_p:
                        dono = donos.get(k)
                        if dono is not None and dono != sobrevivente:
                            db.execute(
                                "UPDATE oferta_index SET msg_id_dest=?"
                                " WHERE identity=?", (dono, k))
                    db.execute(
                        "UPDATE post_estado SET fused_into=?,"
                        " janela_fim=MIN(janela_fim, ?),"
                        " delete_status='pendente' WHERE msg_id_dest=?",
                        (sobrevivente, agora, p))
                    db.execute(
                        "UPDATE post_estado SET fused_into=?"
                        " WHERE fused_into=?", (sobrevivente, p))
                    db.execute("DELETE FROM post_exibida WHERE msg_id_dest=?",
                               (p,))
                    db.execute(
                        "UPDATE origem_post SET dest=?, ts=? WHERE dest=?",
                        (sobrevivente, agora, p))
                    feitos.append(p)
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise
        return feitos
    except Exception as e:
        log_db.error(f"❌ db_fundir_posts: {e}")
        return []


def db_registrar_conflito(alvo: int, chat: str, msg_id: int, motivo: str,
                          duplicadas, exclusivas, pendentes) -> None:
    """Registro persistente de um conflito estrutural IRRESOLVÍVEL (a
    escrita foi bloqueada). Auditoria: o que duplicaria, o que é
    exclusivo de quem, o que ficou pendente."""
    try:
        with _db() as db:
            db.execute(
                "INSERT INTO conflito_estrutural(ts,alvo,chat,msg_id,motivo,"
                "duplicadas,exclusivas,pendentes) VALUES(?,?,?,?,?,?,?,?)",
                (time.time(), alvo, chat or "", msg_id or 0, motivo,
                 ",".join(sorted(duplicadas)), ",".join(sorted(exclusivas)),
                 ",".join(sorted(pendentes))))
    except Exception as e:
        log_db.error(f"❌ db_registrar_conflito: {e}")


def db_set_delete_status(msg_id_dest: int, status: str) -> None:
    """Estado da remoção física do post fundido: pendente|ok|falhou."""
    try:
        with _db() as db:
            db.execute(
                "UPDATE post_estado SET delete_status=? WHERE msg_id_dest=?",
                (status, msg_id_dest))
    except Exception as e:
        log_db.error(f"❌ db_set_delete_status: {e}")


def db_remocoes_pendentes(limite: int = 100) -> list[int]:
    """Posts fundidos OU apagados em todas as fontes cuja remoção física
    não se concluiu (boot). delete_status só é gravado por esses dois
    caminhos; post vivo nunca o tem."""
    try:
        with _db() as db:
            rows = db.execute(
                "SELECT msg_id_dest FROM post_estado"
                " WHERE delete_status IN ('pendente','falhou')"
                " ORDER BY msg_id_dest LIMIT ?", (limite,)).fetchall()
        return [r[0] for r in rows]
    except Exception as e:
        log_db.error(f"❌ db_remocoes_pendentes: {e}")
        return []

