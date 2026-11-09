"""Repasse SELETIVO de comentários da fonte como RESPOSTA ao nosso post.

O canal-fonte responde (marca) o próprio post com "Precinho", "Esgotado ❌",
"VOLTOU!". Quando a resposta é um SINAL OBJETIVO (pipeline.comentario_sinal)
e o post respondido virou um post nosso, o canal principal responde o nosso
post com o mesmo texto. Nada além disso.

INDEPENDENTE DA OFERTA — o handler daqui só decide e AGENDA (microssegundos,
sem banco, sem rede, sem espera). A mensagem segue também para o pipeline
pelo handler de sempre, que a descarta como antes (sem link). Comentário
nunca vira oferta: este módulo não chama o pipeline e não cria post.

ÂNCORA — só o vínculo de origem (origem_post: chat, msg_id → nosso post),
o mesmo que roteia as edições. Inclui a duplicata: a resposta do Fada ao
post dele que caiu como DUP_SILENCIOSO no nosso post 34670 acha o 34670.
Sem âncora, espera em segundo plano (o post pode estar saindo, ou segurado
pela curadoria — até 300 s) e desiste: comentário sem destino não sai.

SOLTO — a fonte também comenta SEM marcar: "Precin nas TV's!" (Promotom
113626) logo depois de duas TVs. Para saber de que post ele fala, este
módulo lembra, em memória, as últimas mensagens de cada fonte (id, hora,
título, se é oferta e de que loja que converte — `_RECENTES`, limitado) e
pergunta a comentario_sinal.alvo_solto (regra fixa: o lote que o
comentário nomeia, a loja que ele elogia, ou a oferta imediatamente
anterior). Daí em diante é o mesmo caminho do
marcado: âncora, lock do post, uma resposta. Fada dos Cupons fica FORA do
solto: lá o solto é estado de cupom ("Esgotado", "CORRE") entre mensagens
que são só o código — pela posição, erraria o post. Reinício zera a
memória: solto que chega antes de a fonte postar de novo não sai.

UM POR POST — database_comentarios: o primeiro comentário ELEGÍVEL reserva
a vaga (UNIQUE dest); o mesmo comentário nunca reserva duas vezes (evento
repetido, edição, reinício: PRIMARY KEY chat, msg_id). Edição de comentário
não é ouvida (só NewMessage). Destaque que o post já tem não repete e não
ocupa a vaga.

Fontes: as 5 públicas onde o corpus foi medido. Fora: o Nerd (só aval da
curadoria — nunca publica) e o Oferta Convertida (canal de teste/manual).
"""
from __future__ import annotations

import asyncio
import collections
import contextvars
import re
import time
from typing import Optional, Sequence

import config
import globals as g
from database import db_get_post
from database_comentarios import (ENVIADO, FALHOU, OK_RESERVA, db_comentario_desfecho,
                                  db_comentario_reservar)
from logger import log_out
from pipeline import comentario_sinal as sinal
from pipeline import origem, saida
from pipeline.exclusao import lock_post
from pipeline.filtros_linha import sem_convites
from pipeline.ingestao import links_de

FONTES = frozenset(config.GRUPO_ID[n] for n in (
    "promotom", "fumotom", "SamuelF3lipePromo", "fadapromos", "fadadoscupons"))
_NOME = {cid: nome.lower() for nome, cid in config.GRUPO_ID.items()}
# Solto: as fontes de produto. Fada dos Cupons fora (ver o topo).
FONTES_SOLTO = FONTES - {config.GRUPO_ID["fadadoscupons"]}
RECENTES_MAX = 60          # por fonte; a janela do lote é 10 min
_RECENTES: dict = {}
_TG = re.compile(r"^(?:https?://)?(?:t\.me|telegram\.(?:me|dog))/|^tg://", re.I)

IDADE_MAX_S = 600.0          # comentário mais velho que isso (reentrega) não sai
# Espera pela âncora: ~6 min no total (curadoria segura até 300 s). Uma
# consulta local por degrau; o caso comum acha na primeira.
ESPERA_ANCORA_S = (1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 128.0)
PENDENTES_MAX = 50

_TAREFAS: set = set()
_EM_VOO: set = set()


def instalar(client, fontes) -> int:
    """Handler próprio, UMA vez por processo (main._preparar_processo),
    só sobre as fontes autorizadas. Devolve quantas."""
    from telethon import events
    from telethon.utils import get_peer_id
    alvos = [f for f in fontes if get_peer_id(f) in FONTES]
    if not alvos:
        log_out.warning("⚠️ comentários: nenhuma fonte autorizada resolvida")
        return 0

    @client.on(events.NewMessage(chats=alvos))
    async def on_comentario(event):
        try:
            ao_receber(event)
        except Exception as e:
            log_out.error(f"❌ comentário: {type(e).__name__}: {e}")

    log_out.info(f"💬 comentários: repasse seletivo ligado em {len(alvos)} fontes")
    return len(alvos)


def ao_receber(event, agora: Optional[float] = None) -> str:
    """SÍNCRONO e barato: decide e agenda. Devolve o desfecho imediato."""
    m = event.message
    chat = event.chat_id
    if chat not in FONTES:
        return "fonte_fora"
    lembrada = _lembrar(chat, m)
    rt = getattr(m, "reply_to", None)
    alvo = getattr(rt, "reply_to_msg_id", None) if rt is not None else None
    if not alvo:
        if lembrada is None or lembrada.oferta:
            return "nao_e_resposta"              # 99% (as ofertas) saem aqui
        return _solto(chat, m, agora)
    peer = getattr(rt, "reply_to_peer_id", None)
    if peer is not None:
        from telethon.utils import get_peer_id
        if get_peer_id(peer) != chat:
            return "resposta_de_outro_chat"
    if not getattr(m, "post", False):
        return "nao_e_post_do_canal"
    if g._encerrando:
        return "encerrando"
    agora = time.time() if agora is None else agora
    data = getattr(m, "date", None)
    if data is None or agora - data.timestamp() > IDADE_MAX_S:
        return "velho"
    d = sinal.avaliar(getattr(m, "message", "") or "", _NOME.get(chat, ""), int(alvo))
    if not d.aceito:
        log_out.info(f"💬 [COMENTARIO_RECUSADO] {_NOME.get(chat, chat)} id={m.id} "
                     f"→ id={alvo} motivo={d.motivo}")
        return "recusado:" + d.motivo
    texto = sem_convites(d.texto)               # garantia final (nunca convite)
    if not texto:
        return "recusado:vazio"
    return _agendar_repasse(chat, m, (int(alvo),), texto, d.familias, "marcado")


def _titulo(texto: str) -> str:
    for linha in (texto or "").splitlines():
        if re.search(r"[^\W\d_]", linha):
            return linha.strip()[:120]
    return ""


def _loja(urls) -> str:
    """A plataforma que CONVERTE (plataformas.registry, puro, sem rede) do
    primeiro link reconhecido; "" se nenhum (encurtador desconhecido, loja
    que não converte)."""
    from plataformas import registry
    for u in urls:
        p = registry.resolver(u)
        if p is not None:
            return p.identificador
    return ""


def _lembrar(chat, m):
    """Guarda a mensagem na memória curta da fonte (para o solto) e a
    devolve. Barato: o mesmo texto e as mesmas URLs que a ingestão lê."""
    try:
        texto = getattr(m, "text", None) or getattr(m, "message", "") or ""   # = texto_de
        if not texto.strip():
            # Sem texto (as outras fotos de um álbum, mídia solta): não diz de
            # que post se fala e não pode virar "a mensagem anterior".
            return None
        data = getattr(m, "date", None)
        ts = data.timestamp() if data is not None else time.time()
        urls = [u for u in links_de(texto) if not _TG.search(u)]
        r = sinal.Recente(int(m.id), ts, _titulo(texto), bool(urls), _loja(urls))
        fila = _RECENTES.get(chat)
        if fila is None:
            fila = _RECENTES[chat] = collections.deque(maxlen=RECENTES_MAX)
        fila.append(r)
        return r
    except Exception as e:                       # memória é ajuda, nunca derruba
        log_out.debug(f"comentário: memória da fonte falhou {type(e).__name__}: {e}")
        return None


def _solto(chat, m, agora) -> str:
    """Comentário SEM marcar: só nas fontes de produto, só sinal objetivo,
    só com alvo pela regra fixa (comentario_sinal.alvo_solto)."""
    texto_cru = getattr(m, "message", "") or ""
    if not texto_cru.strip():
        return "nao_e_resposta"
    if chat not in FONTES_SOLTO:
        return "solto_fora"
    if not getattr(m, "post", False):
        return "nao_e_post_do_canal"
    if g._encerrando:
        return "encerrando"
    agora = time.time() if agora is None else agora
    data = getattr(m, "date", None)
    if data is None or agora - data.timestamp() > IDADE_MAX_S:
        return "velho"
    nome = _NOME.get(chat, "")
    d = sinal.avaliar(texto_cru, nome, 0)
    if not d.aceito:
        if d.motivo != "sem_sinal_objetivo":
            log_out.info(f"💬 [COMENTARIO_RECUSADO] {nome or chat} id={m.id} solto "
                         f"motivo={d.motivo}")
        return "recusado:" + d.motivo
    texto = sem_convites(d.texto)
    if not texto:
        return "recusado:vazio"
    alvos, como = sinal.alvo_solto(texto, int(m.id), data.timestamp(),
                                   list(_RECENTES.get(chat, ())))
    if not alvos:
        log_out.info(f"💬 [COMENTARIO_SOLTO_SEM_ALVO] {nome or chat} id={m.id} "
                     f"motivo={como} texto={texto!r}")
        return "solto_sem_alvo:" + como
    return _agendar_repasse(chat, m, alvos, texto, d.familias, como)


def _agendar_repasse(chat, m, alvos, texto, familias, como) -> str:
    chave = (str(chat), int(m.id))
    if chave in _EM_VOO:
        return "em_voo"
    if len(_TAREFAS) >= PENDENTES_MAX:
        log_out.warning(f"⚠️ [COMENTARIO_CHEIO] {_NOME.get(chat, chat)} id={m.id} — "
                        f"{PENDENTES_MAX} pendentes")
        return "cheio"
    _EM_VOO.add(chave)
    _agendar(_repassar(str(chat), int(m.id), tuple(alvos), texto, familias, como))
    return "agendado"


def _agendar(coro) -> None:
    """Task própria, contexto VAZIO (o padrão da casa: curadoria,
    origem_apagada): vive mais que o handler que a pediu e não leva execução
    nenhuma. O término só tira a task do conjunto."""
    t = asyncio.get_running_loop().create_task(coro, context=contextvars.Context())
    _TAREFAS.add(t)
    t.add_done_callback(_TAREFAS.discard)


def _primeira_ancora(chat: str, alvos: Sequence[int]):
    for alvo in alvos:
        dest = origem.consultar(chat, alvo)
        if dest is not None:
            return alvo, dest
    return None, None


async def _esperar_ancora(chat: str, alvos: Sequence[int]):
    """(alvo, nosso post) do primeiro candidato, na ordem, que tem post
    nosso; espera em degraus (o post pode estar saindo ou na curadoria)."""
    alvo, dest = _primeira_ancora(chat, alvos)
    for espera in ESPERA_ANCORA_S:
        if dest is not None or g._encerrando:
            break
        await asyncio.sleep(espera)
        alvo, dest = _primeira_ancora(chat, alvos)
    return alvo, dest


def _vivo(post) -> bool:
    return bool(post) and not post.get("fused_into") and not post.get("delete_status")


async def _repassar(chat: str, msg_id: int, alvos, texto: str, familias,
                    como: str = "marcado") -> str:
    nome = _NOME.get(int(chat), chat)
    try:
        return await _repassar_um(chat, msg_id, tuple(alvos), texto, familias, nome, como)
    except Exception as e:
        log_out.error(f"❌ [COMENTARIO_FALHOU] {nome} id={msg_id}: {type(e).__name__}: {e}")
        return "erro"
    finally:
        _EM_VOO.discard((chat, msg_id))


async def _repassar_um(chat: str, msg_id: int, alvos, texto: str, familias,
                       nome, como: str) -> str:
    alvo, dest = await _esperar_ancora(chat, alvos)
    if dest is None:
        log_out.info(f"💬 [COMENTARIO_SEM_DESTINO] {nome} id={msg_id} → "
                     f"id={'/'.join(map(str, alvos))} ({como}) — o post não está no canal")
        return "sem_destino"
    lk = await lock_post(dest)
    async with lk:
        post = db_get_post(dest)
        if not _vivo(post):
            log_out.info(f"💬 [COMENTARIO_POST_FORA] {nome} id={msg_id} → post:{dest}")
            return "post_fora"
        if sinal.ja_no_post(familias, post.get("texto") or ""):
            log_out.info(f"💬 [COMENTARIO_JA_NO_POST] {nome} id={msg_id} → post:{dest} "
                         f"{'/'.join(familias)}")
            return "ja_no_post"
        r = db_comentario_reservar(chat, msg_id, dest, texto, time.time())
        if r != OK_RESERVA:
            log_out.info(f"💬 [COMENTARIO_{r.upper()}] {nome} id={msg_id} → post:{dest}")
            return r
        try:
            resp = await saida.responder(dest, texto)
        except Exception as e:
            db_comentario_desfecho(chat, msg_id, FALHOU, None, time.time())
            log_out.error(f"❌ [COMENTARIO_FALHOU] {nome} id={msg_id} → post:{dest} "
                          f"{type(e).__name__}: {e}")
            return "falhou"
        rid = getattr(resp, "id", None)
        if not rid:
            db_comentario_desfecho(chat, msg_id, FALHOU, None, time.time())
            log_out.error(f"❌ [COMENTARIO_FALHOU] {nome} id={msg_id} → post:{dest} "
                          f"sem prova do envio")
            return "falhou"
        db_comentario_desfecho(chat, msg_id, ENVIADO, int(rid), time.time())
        log_out.info(f"💬 [COMENTARIO_OK] {nome} id={msg_id} → id={alvo} post:{dest} "
                     f"({como}) resposta={rid} texto={texto!r}")
        return "enviado"
