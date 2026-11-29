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
Sem post nosso, nada sai: loja que não converte nunca vira post, logo nunca
recebe comentário.

LOTE — o comentário fala de um ou mais posts da fonte (o respondido; no
solto, o lote de comentario_sinal.alvo_solto). Antes de responder, TODOS
eles chegam a um estado FINAL (decisão do Léo, 09/11/2026):
  1. BARREIRA da lane da fonte (orchestrator_fila.aguardar_lane, injetada
     no instalar): tudo o que chegou antes do comentário terminou de rodar
     o pipeline — o alvo publicou, caiu como duplicata, foi descartado
     (loja que não converte…) ou ficou segurado na curadoria;
  2. SINAL POSITIVO (comentario_sinal.positivo) da própria fonte solta as
     seguradas dela que ele identificou: curadoria.liberar_por_sinal (só o
     mesmo chat, só esses ids, só a até 300 s da data do comentário — o
     lote de 10 min não alarga a janela). A soltura é a do aval: reinjeção
     pelo ponto de entrada e o pipeline de sempre (deduplicação, lojas…);
  3. ESPERA, em degraus, com nova barreira a cada volta: o alvo é
       PUBLICADO  tem post nosso vivo (nem fundido nem apagado);
       FORA       não tem e não terá (rodou sem virar post; a curadoria
                  expirou, a fonte apagou, a soltura falhou; post fundido
                  ou apagado);
       PENDENTE   segurado na curadoria dentro da janela, ou sendo solto —
                  inclusive a EDIÇÃO de um post já publicado (a fonte trocou
                  o produto): o post ainda vai mudar.
     Enquanto houver PENDENTE, nada sai. Prazo limitado (ESPERA_LOTE_S, a
     janela da curadoria + a folga + margem): vencido com pendente, o
     desfecho é o seguro — nenhuma resposta;
  4. UMA resposta, ao ÚLTIMO post publicado do lote (o mais novo no canal).
     Dois produtos publicados = dois posts e uma resposta, no último. Nenhum
     publicado: nada sai.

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

DONA DO LOTE — database_comentarios: a primeira fonte que reserva um lote
vira dona de todos os posts dele (persistente, numa transação); ela pode
repassar vários comentários distintos; outra fonte não repassa nada sobre
esses posts; o mesmo comentário nunca reserva duas vezes (evento repetido,
edição, reinício: PRIMARY KEY chat, msg_id); o mesmo texto não repete;
lote sem post em comum é independente. Edição de comentário não é ouvida
(só NewMessage). Destaque que o post já tem não repete e não reserva nada.

ENCERRAMENTO — encerrar() (main._encerrar, antes da curadoria, do HTTP, do
Telegram e do banco): fecha a admissão, dá DRENO_S às tarefas, cancela e
aguarda as restantes, limpa _TAREFAS e _EM_VOO. Nenhuma tarefa órfã.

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
from database import db_curadoria_estado, db_get_post
from database_comentarios import (ENVIADO, FALHOU, OK_RESERVA, db_comentario_desfecho,
                                  db_comentario_reservar)
from database_curadoria import ERRO as CURADORIA_ERRO
from database_curadoria import LIBERANDO, REAVALIANDO, RETIDA
from logger import log_out
from pipeline import comentario_sinal as sinal
from pipeline import curadoria, espelho_cupons, origem, saida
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
# Espera do LOTE: a segurada mais velha que o comentário pode soltar tem
# a janela da curadoria (300 s) mais a folga de ver o aval (120 s) — depois
# disso ela é FORA. Margem de 60 s para a reinjeção rodar o pipeline.
ESPERA_LOTE_S = float(config.CURADORIA_JANELA_S) + 120.0 + 60.0
# Degraus entre as consultas (cada uma com barreira de lane); o último se
# repete até o prazo. O caso comum resolve na primeira.
PASSOS_S = (0.0, 1.0, 2.0, 4.0, 8.0, 15.0)
PENDENTES_MAX = 50
DRENO_S = 5.0                # encerramento: prazo para as tarefas terminarem

PUBLICADO, FORA, PENDENTE = "publicado", "fora", "pendente"

_TAREFAS: set = set()
_EM_VOO: set = set()
_aberto = True
# Injetados no instalar (main): a barreira da lane da fonte. Relógio e
# espera ficam trocáveis para os testes controlarem o tempo sem sleep longo.
_estado: dict = {"barreira": None}
_relogio = time.monotonic
_dormir = asyncio.sleep


def instalar(client, fontes, barreira=None) -> int:
    """Handler próprio, UMA vez por processo (main._preparar_processo),
    só sobre as fontes autorizadas. `barreira(chat_id)`: a barreira da lane
    da fonte (orchestrator_fila.aguardar_lane) — sem ela o lote não sabe
    quando o pipeline terminou os alvos (o log diz). Devolve quantas."""
    global _aberto
    from telethon import events
    from telethon.utils import get_peer_id
    _estado["barreira"] = barreira
    _aberto = True
    if barreira is None:
        log_out.error("❌ comentários: sem a barreira da lane — o lote não espera o pipeline")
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
    if not _aberto or g._encerrando:
        return "encerrando"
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
    return _agendar_repasse(chat, m, (int(alvo),), texto, d, "marcado")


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
    return _agendar_repasse(chat, m, alvos, texto, d, como)


def _agendar_repasse(chat, m, alvos, texto, decisao, como) -> str:
    chave = (str(chat), int(m.id))
    if chave in _EM_VOO:
        return "em_voo"
    if len(_TAREFAS) >= PENDENTES_MAX:
        log_out.warning(f"⚠️ [COMENTARIO_CHEIO] {_NOME.get(chat, chat)} id={m.id} — "
                        f"{PENDENTES_MAX} pendentes")
        return "cheio"
    data = getattr(m, "date", None)
    ts_sinal = data.timestamp() if data is not None else time.time()
    coro = _repassar(str(chat), int(m.id), tuple(alvos), texto, decisao.familias, como,
                     ts_sinal, sinal.positivo(decisao))
    if not _agendar(coro):
        return "encerrando"
    _EM_VOO.add(chave)
    return "agendado"


def _agendar(coro) -> bool:
    """Task própria, contexto VAZIO (o padrão da casa: curadoria,
    origem_apagada): vive mais que o handler que a pediu e não leva execução
    nenhuma. O término só tira a task do conjunto. Admissão fechada: a
    corrotina é fechada sem rodar."""
    if not _aberto or g._encerrando:
        coro.close()
        return False
    t = asyncio.get_running_loop().create_task(coro, context=contextvars.Context())
    _TAREFAS.add(t)
    t.add_done_callback(_TAREFAS.discard)
    return True


async def encerrar(prazo: Optional[float] = None) -> None:
    """Shutdown (main._encerrar, antes da curadoria, do HTTP, do Telegram e
    do banco — também quando o drain geral não converge): fecha a admissão,
    dá até `prazo` (DRENO_S) às tarefas — a espera do lote vê a admissão
    fechada e desiste sem responder —, cancela e AGUARDA as restantes e
    limpa _TAREFAS e _EM_VOO. Nenhuma tarefa órfã. O comentário que estava
    reservado e não saiu não é reenviado (no máximo uma vez). Nunca levanta."""
    global _aberto
    _aberto = False
    try:
        loop = asyncio.get_running_loop()
        fim = loop.time() + (DRENO_S if prazo is None else prazo)
        pendentes: list = []
        while True:
            pendentes = [t for t in list(_TAREFAS) if not t.done()]
            restante = fim - loop.time()
            if not pendentes or restante <= 0:
                break
            await asyncio.wait(pendentes, timeout=restante)
        for t in pendentes:
            t.cancel()
        if pendentes:
            await asyncio.gather(*pendentes, return_exceptions=True)
            log_out.warning(f"⚠️ [COMENTARIO_ENCERRADO] {len(pendentes)} tarefa(s) "
                            f"cancelada(s) no encerramento — não respondem")
    except Exception as e:                                  # noqa: BLE001
        log_out.error(f"❌ comentários: encerrar {type(e).__name__}: {e}")
    finally:
        _TAREFAS.clear()
        _EM_VOO.clear()


async def _barreira(chat) -> None:
    b = _estado.get("barreira")
    if b is None:
        await asyncio.sleep(0)
        return
    await b(int(chat))


def _estado_alvo(chat: str, msg_id: int):
    """(PUBLICADO, dest) | (FORA, motivo) | (PENDENTE, motivo) do alvo —
    SÍNCRONO, lido logo depois da barreira (nenhum pipeline da fonte em
    voo). Falha do banco é PENDENTE: nunca vira "não publicado".

    Post vivo com a EDIÇÃO da mensagem ainda na curadoria (segurada dentro
    da janela, ou sendo solta — a fonte trocou o produto do post publicado)
    é PENDENTE: o post ainda vai mudar; a resposta espera a edição sair ou
    vencer (e o sinal positivo do próprio comentário a solta)."""
    dest = origem.consultar(chat, msg_id)
    linha = db_curadoria_estado(chat, msg_id)
    if linha == CURADORIA_ERRO:
        return PENDENTE, "banco_indisponivel"
    na_curadoria = _na_curadoria(linha)
    if dest:
        post = db_get_post(dest)
        if not _vivo(post):
            return FORA, "post_fundido_ou_apagado"
        if na_curadoria:
            return PENDENTE, "edicao_" + na_curadoria
        return PUBLICADO, int(dest)
    if linha is None:
        return FORA, "rodou_sem_virar_post"
    if na_curadoria:
        return PENDENTE, "curadoria_" + na_curadoria
    estado, _ = linha
    if estado == RETIDA:
        return FORA, "curadoria_expirou"
    return FORA, f"curadoria_{estado}"


def _na_curadoria(linha) -> str:
    """"segurada" (retida e ainda pode ser solta), "soltando" (liberando /
    reavaliando) ou "" (sem linha, estado final, ou curadoria que não segura
    — em SOMBRA a linha `retida` é só registro: a mensagem seguiu)."""
    if not linha or not curadoria.ativa():
        return ""
    estado, ts_ref = linha
    if estado == RETIDA:
        return "segurada" if time.time() <= curadoria.fim_da_segurada(ts_ref) else ""
    if estado in (LIBERANDO, REAVALIANDO):
        return "soltando"
    return ""


async def _aguardar_lote(chat: str, alvos) -> Optional[dict]:
    """Espera TODOS os alvos chegarem a estado final: {alvo: (estado, x)}.
    None = prazo vencido (ou encerramento) com alvo PENDENTE — o desfecho
    seguro é não responder."""
    fim = _relogio() + ESPERA_LOTE_S
    passos = iter(PASSOS_S)
    while True:
        await _barreira(chat)
        estados = {a: _estado_alvo(chat, a) for a in alvos}      # sem await: consistente
        if all(e != PENDENTE for e, _ in estados.values()):
            return estados
        if not _aberto or g._encerrando or _relogio() >= fim:
            return None
        espera = next(passos, PASSOS_S[-1])
        await _dormir(max(0.0, min(espera, fim - _relogio())))


def _vivo(post) -> bool:
    return bool(post) and not post.get("fused_into") and not post.get("delete_status")


async def _repassar(chat: str, msg_id: int, alvos, texto: str, familias,
                    como: str = "marcado", ts_sinal: Optional[float] = None,
                    positivo: bool = False) -> str:
    nome = _NOME.get(int(chat), chat)
    try:
        return await _repassar_um(chat, msg_id, tuple(alvos), texto, familias, nome, como,
                                  time.time() if ts_sinal is None else ts_sinal, positivo)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        log_out.error(f"❌ [COMENTARIO_FALHOU] {nome} id={msg_id}: {type(e).__name__}: {e}")
        return "erro"
    finally:
        _EM_VOO.discard((chat, msg_id))


async def _repassar_um(chat: str, msg_id: int, alvos, texto: str, familias,
                       nome, como: str, ts_sinal: float, positivo: bool) -> str:
    rotulo = "/".join(map(str, alvos))
    # 1. tudo o que a fonte mandou antes do comentário já rodou o pipeline
    await _barreira(chat)
    # 2. sinal positivo da própria fonte solta as seguradas DELA deste lote
    if positivo:
        soltas = curadoria.liberar_por_sinal(chat, alvos, msg_id, ts_sinal)
        if soltas:
            log_out.info(f"💬 [COMENTARIO_SOLTA_CURADORIA] {nome} id={msg_id} → "
                         f"solta={soltas} ({como})")
    # 3. todos os alvos em estado final
    estados = await _aguardar_lote(chat, alvos)
    if estados is None:
        pend = {a: x for a, (e, x) in _estados_txt(chat, alvos).items() if e == PENDENTE}
        log_out.info(f"💬 [COMENTARIO_LOTE_INDEFINIDO] {nome} id={msg_id} → id={rotulo} "
                     f"({como}) pendentes={pend} — prazo vencido ou encerrando: não responde")
        return "indefinido"
    publicados = sorted({x for e, x in estados.values() if e == PUBLICADO})
    if not publicados:
        log_out.info(f"💬 [COMENTARIO_SEM_DESTINO] {nome} id={msg_id} → id={rotulo} "
                     f"({como}) — nenhum post do lote no canal: "
                     f"{ {a: x for a, (_, x) in estados.items()} }")
        return "sem_destino"
    # 4. UMA resposta, ao último post publicado do lote
    dest = publicados[-1]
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
        r = db_comentario_reservar(chat, msg_id, publicados, dest, texto, time.time())
        if r != OK_RESERVA:
            log_out.info(f"💬 [COMENTARIO_{r.upper()}] {nome} id={msg_id} → "
                         f"lote={publicados} post:{dest}")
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
        # A cópia do post no canal de cupons recebe a mesma resposta (na
        # fila do post de lá; nunca aguardada — espelho_cupons.responder).
        cupons = espelho_cupons.responder(dest, texto) is not None
        log_out.info(f"💬 [COMENTARIO_OK] {nome} id={msg_id} → lote={publicados} "
                     f"post:{dest} ({como}) resposta={rid} texto={texto!r}"
                     + (" +cupons" if cupons else ""))
        return "enviado"


def _estados_txt(chat: str, alvos) -> dict:
    try:
        return {a: _estado_alvo(chat, a) for a in alvos}
    except Exception:                                       # noqa: BLE001
        return {}
