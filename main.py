"""
FOGUETÃO v80.2 — Ponto de entrada.

Responsabilidades exclusivas deste módulo, em DOIS lifecycles
deliberadamente separados:

  PROCESSO (_preparar_processo — roda UMA vez, fora do laço):
    - boot do catálogo de plataformas (Auto Discovery)
    - globals, DB, handlers de evento e tarefas de fundo
    - resolução das fontes monitoradas

  CONEXÃO (_run — pode reexecutar a cada reconexão):
    - conectar, autorizar e aguardar desconexão, e NADA ALÉM DISSO

A separação é o contrato desta camada: uma reconexão NUNCA pode
acumular worker, health check, servidor, handler, semáforo ou
conexão de banco. Ver o bloco LIFECYCLE abaixo.

═══════════════════════════════════════════════════════════════════
Mudanças v80.2 (em relação a v80.0):
  • Detecção de cupom em 4 níveis de confiança (crases, formato
    profissional, palavra-chave, fallback)
  • Captura de entidades CODE/PRE do Telegram (cupom em crases)
  • Identidade canônica respeita cupom no produto
    (mesmo produto + cupom diferente = ofertas distintas)
  • Janelas por TIPO (cupom 30min, produto 60min, evento 20min)
  • _MAX_EDITS=1 (1 edição estética entre grupos)
  • Edição do grupo original (correção) NÃO conta no limite
  • Lock atômico por identidade (resolve race condition)
  • Magalu: desencurtador agressivo até a alma + Opção A
═══════════════════════════════════════════════════════════════════
"""
from __future__ import annotations

import asyncio
import contextvars
import functools
import os
import signal

from telethon import events
from telethon.errors import AuthKeyUnregisteredError, SessionPasswordNeededError

import globals as g

from client import client
import ack_imediato
import heartbeat_sessao
import espera_telethon
import medicao_desempenho
from pipeline import espelho_cupons

import config
from config import (
    GRUPOS_ORIGEM, GRUPO_DESTINO,
    _PIL_OK,
)

from database import _init_db, _db, db_limpar, _fechar_db
from globals import _init_globals
from logger import log_sys, log_hc

from pipeline.orchestrator import processar, _iniciar_orchestrator
from pipeline.orchestrator_fila import aguardar_lane
from pipeline.identidade import precarregar_usernames
from pipeline import comentarios
from pipeline import completude
from pipeline import convergencia
from pipeline import curadoria
from pipeline import origem_apagada
from pipeline import post_apagado
from pipeline import reinjecao
from pipeline import sucessao

import plataformas

from web.redirect import _iniciar_servidor_web, _encerrar_servidor_web

import eventos
from eventos import api_privada


# ── Health check ────────────────────────────────────────────────
async def _health_check() -> None:
    while True:
        await asyncio.sleep(300)
        try:
            db_limpar()
            try:
                with _db() as db:
                    n_links = db.execute(
                        "SELECT COUNT(*) FROM links_cache").fetchone()[0]
            except Exception:
                n_links = "?"
            log_hc.info(
                f"💚 links={n_links} | claims={len(g._atomic_mem)} | "
                f"anti-loop={len(g._IDS_PROC)} | fila={len(g._buf)} "
                f"w={g._w_ativos} | "
                f"PIL={'OK' if _PIL_OK else 'OFF'}"
            )
        except Exception as e:
            log_hc.error(f"❌ Health: {e}", exc_info=True)


# ── Observabilidade de LIFECYCLE (E-P5) ───────────────────────────
# Bloco INERTE: não altera comportamento, não persiste nada, não faz
# rede. Emite UMA linha por ciclo de conexão — nunca por mensagem,
# nunca por chamada. Existe para PROVAR em produção as invariantes
# desta frente: `id()` idêntico entre ciclos significa que a
# reconexão não recriou o objeto. Removível isoladamente: apagar
# este bloco e as duas chamadas a _log_lifecycle.
_CICLO = 0
_TASKS_FUNDO: dict = {}

# ── Shutdown gracioso (E3.4) ──────────────────────────────────────
# Parametro do LIFECYCLE DE PROCESSO, mora aqui pelo mesmo precedente
# de _FILA_MAX/_ORCAMENTO, que vivem no modulo dono e nao em config.
# NAO e' um worst-case: e' janela de CORTESIA para as tasks em voo
# terminarem naturalmente. Vencida, nada e' cancelado nem fechado — a
# janela externa do Railway e' a autoridade final de terminacao.
_DRAIN_TIMEOUT = 30
_TAREFA_SHUTDOWN = None


def _log_lifecycle(fase: str) -> None:
    try:
        n_tasks = len(asyncio.all_tasks())
    except Exception:
        n_tasks = -1
    try:
        n_handlers = len(client.list_event_handlers())
    except Exception:
        n_handlers = -1
    try:
        with _db() as _cx:
            id_db = id(_cx)
    except Exception:
        id_db = 0
    vivas = "".join(
        "1" if (t is not None and not t.done()) else "0"
        for t in (_TASKS_FUNDO.get("health"), _TASKS_FUNDO.get("web"))
    )
    log_sys.info(
        f"🔁 LIFECYCLE | fase={fase} ciclo={_CICLO} "
        f"tasks={n_tasks} handlers={n_handlers} "
        f"fundo={vivas} "
        f"sem_http={id(config._SEM_HTTP)} "
        f"sem_envio={id(config._SEM_ENVIO)} db={id_db} "
        f"w={g._w_ativos} fila={len(g._buf)}"
    )


# ── [F1.1] Proveniência: API privada + sinal de vida dos eventos ──
# Só existe com API_PRIVADA_PORTA e API_PRIVADA_SEGREDO válidos (ver
# _preparar_processo). O worker nunca envia nada: o Brain lê a API.
_VIDA_EVENTOS_S = 60


def _saude_processo() -> dict:
    """Retrato do processo para /v1/saude e processo.vida — só memória.
    [F1.2-A1] `coleta`: contadores da coleta segura (nunca levanta)."""
    return {"fila": len(g._buf), "workers": g._w_ativos,
            "encerrando": bool(g._encerrando), "ciclo": _CICLO,
            "coleta": eventos.saude_coleta()}


async def _ligar_api_privada() -> None:
    """Liga a API privada (rede privada dual-stack) e, ligada, emite
    processo.vida a cada _VIDA_EVENTOS_S. Sem escuta privada ou com erro
    a proveniência inteira é desligada — sem leitor, nada se acumula — e
    o worker segue igual."""
    try:
        ok = await api_privada.iniciar(
            config.API_PRIVADA_PORTA, config.API_PRIVADA_SEGREDO,
            eventos.registro_atual, _saude_processo,
            porta_publica=config._PORTA_PUBLICA,
            porta_tcp_publica=config._PORTA_TCP_PUBLICA)
    except Exception as e:
        log_sys.error(f"❌ api privada: {e}")
        ok = False
    if not ok:
        eventos.desligar()
        return
    while True:
        await asyncio.sleep(_VIDA_EVENTOS_S)
        reg = eventos.registro_atual()
        if reg is None:
            return
        try:
            eventos.emitir("processo.vida",
                           {**_saude_processo(), "anel": reg.saude()})
        except Exception as e:
            log_sys.error(f"❌ processo.vida: {e}")


# ── Handlers de evento ──────────────────────────────────────────
def _registrar_handlers(fontes) -> None:
    """
    Registra os handlers SOBRE AS FONTES RESOLVIDAS. Registrar com a
    lista crua de usernames faz o Telethon re-resolver o filtro de
    chats; uma fonte morta faz a resolução falhar e repetir a cada
    update. Com entidades já resolvidas, a fonte morta foi descartada
    uma vez no boot.

    Chamada EXATAMENTE UMA VEZ, por _preparar_processo. Os handlers
    vivem no objeto client e sobrevivem a connect/disconnect — não há
    razão para re-registrar. Re-registrar acumulava callbacks e fazia
    cada EDIÇÃO ser processada N vezes, porque a idempotência do
    pipeline cobre apenas mensagens novas.
    """
    @client.on(events.NewMessage(chats=fontes))
    async def on_new(event):
        try:
            completude.observar(event.chat_id, event.message.id)
            await processar(event, is_edit=False)
        except Exception as e:
            log_sys.error(f"❌ on_new: {e}", exc_info=True)

    @client.on(events.MessageEdited(chats=fontes))
    async def on_edit(event):
        try:
            completude.observar(event.chat_id, event.message.id)
            await processar(event, is_edit=True)
        except Exception as e:
            log_sys.error(f"❌ on_edit: {e}", exc_info=True)


# ── Shutdown: handler de sinal e teardown (E3.4) ──────────────────
def _on_sinal(sig) -> None:
    """Handler de SIGTERM/SIGINT. Roda NO LOOP e e' SINCRONO.

    Fecha a admissao sem janela: como _enfileirar corre do guard ate' o
    create_task sem nenhum await, ou a task ja' nasceu (e sera' drenada)
    ou e' recusada. Idempotente — um segundo sinal nao abre um segundo
    drain.
    """
    global _TAREFA_SHUTDOWN
    if g._encerrando:
        return
    g._encerrando = True
    log_sys.info(f"🛑 sinal {sig!s} recebido — admissao fechada")
    eventos.emitir("processo.encerrando", {"sinal": str(sig)})
    _TAREFA_SHUTDOWN = asyncio.create_task(_encerrar())


async def _encerrar() -> None:
    """Fase 3 — TEARDOWN. Task INDEPENDENTE, jamais dentro de handler.

    Ordem: drain -> health -> HTTP -> Telegram -> web -> DB.
    Os passos 3-7 so' acontecem se o drain convergir: fechar recurso
    com task de pipeline viva converteria publicacao bem-sucedida em
    post orfao. Vencido o deadline, NENHUMA acao destrutiva.
    """
    # 2. drenar g._buf — CORTESIA. Nao cancela nada.
    pendentes = set(g._buf)
    if pendentes:
        log_sys.info(f"⏳ drenando | tasks={len(pendentes)} timeout={_DRAIN_TIMEOUT}s")
        try:
            await asyncio.wait(pendentes, timeout=_DRAIN_TIMEOUT)
        except Exception as e:
            log_sys.error(f"❌ drain: {e}", exc_info=True)

    if g._buf:
        log_sys.warning(
            f"⏳ deadline vencido | vivas={len(g._buf)} — teardown abortado; "
            f"terminacao externa decide")
        # [Comentários] Mesmo sem teardown: fecha a admissão e cancela, com
        # espera, as tarefas de repasse — nada destrutivo (não fecha HTTP,
        # Telegram nem banco) e nenhuma tarefa de comentário fica órfã.
        try:
            await comentarios.encerrar()
        except Exception as e:
            log_sys.error(f"❌ encerrar comentarios: {e}")
        return

    log_sys.info("🧹 drain concluido")

    # 3. health
    t = _TASKS_FUNDO.get("health")
    if t is not None and not t.done():
        t.cancel()

    # [S6.8-A] heartbeat — cancela e aguarda: sem task órfã, sem traceback.
    t = _TASKS_FUNDO.get("heartbeat")
    if t is not None and not t.done():
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)

    # [P0] amostrador do event loop — cancela e aguarda.
    t = _TASKS_FUNDO.get("loop")
    if t is not None and not t.done():
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)

    # [Frente M] conferência do destino — cancela e aguarda.
    t = _TASKS_FUNDO.get("conferencia_destino")
    if t is not None and not t.done():
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)

    # [Frente M] tasks do handler do destino e das suspeitas — admissão
    # fechada, prazo curto e cancelamento aguardado, ANTES do canal de
    # cupons, do HTTP, do Telegram e do banco.
    try:
        await post_apagado.encerrar()
    except Exception as e:
        log_sys.error(f"❌ encerrar frente M: {e}")

    # [Comentários] repasses em curso — ANTES da curadoria (o sinal da fonte
    # solta seguradas por ela), do HTTP, do Telegram e do banco: admissão
    # fechada, prazo curto, cancelamento aguardado.
    try:
        await comentarios.encerrar()
    except Exception as e:
        log_sys.error(f"❌ encerrar comentarios: {e}")

    # [Curadoria] varredura do canal de aval e liberações em curso — antes
    # do canal de cupons, do HTTP, do Telegram e do banco.
    try:
        await curadoria.encerrar()
    except Exception as e:
        log_sys.error(f"❌ encerrar curadoria: {e}")

    # [F1.1] sinal de vida dos eventos — cancela e aguarda. A porta da
    # API privada é solta adiante, depois do web e antes do banco.
    t = _TASKS_FUNDO.get("api_privada")
    if t is not None and not t.done():
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)

    # [Cupons] canal de cupons — dá alguns segundos para o que está em
    # curso terminar e cancela limpo (antes de fechar HTTP/Telegram).
    await espelho_cupons.encerrar()

    # 4. HTTP
    try:
        if g._http_session is not None and not g._http_session.closed:
            await g._http_session.close()
            log_sys.info("🌐 HTTP session fechada")
    except Exception as e:
        log_sys.error(f"❌ close http: {e}")

    # 5. Telegram — e' isto que faz run_until_disconnected retornar
    try:
        await client.disconnect()
    except Exception as e:
        log_sys.error(f"❌ disconnect: {e}")

    # 6. web
    try:
        await _encerrar_servidor_web()
    except Exception as e:
        log_sys.error(f"❌ web cleanup: {e}")

    # 6b. [F1.1] API privada — idempotente; antes do banco.
    try:
        await api_privada.encerrar()
    except Exception as e:
        log_sys.error(f"❌ api privada cleanup: {e}")

    # 7. DB
    try:
        _fechar_db()
    except Exception as e:
        log_sys.error(f"❌ close db: {e}")

    log_sys.info("👋 encerrado")


# ── Lifecycle de PROCESSO — roda UMA vez ──────────────────────────
async def _preparar_processo() -> bool:
    """
    Boot único do processo, FORA do laço de restart.

    Aqui mora tudo cuja IDENTIDADE deve sobreviver a uma reconexão:
    primitivas asyncio, conexão do banco, handlers e tarefas de fundo.
    É a mesma razão já registrada para plataformas.inicializar(),
    estendida aos demais itens de processo.

    Devolve False quando o boot não pode prosseguir (sessão inválida
    ou nenhuma fonte resolvida). Nesse caso o processo termina sem
    entrar no laço de restart.
    """
    # 1. Locks, semáforos e caches — no loop correto, UMA vez.
    _init_globals()

    # 2. Banco de dados — UMA conexão por processo.
    _init_db()

    # 2b. [F1.1] Proveniência — DESLIGADA sem API_PRIVADA_PORTA e
    # API_PRIVADA_SEGREDO válidos: nada é instalado e emitir() segue
    # no-op. Ligada, só guarda eventos em memória (eventos/anel.py);
    # quem lê é a API privada, ligada no passo 6.
    _motivo = api_privada.motivo_desligada(
        config.API_PRIVADA_PORTA, config.API_PRIVADA_SEGREDO,
        config._PORTA_PUBLICA, config._PORTA_TCP_PUBLICA)
    if _motivo:
        log_sys.info(f"🧾 proveniência desligada | {_motivo}")
    elif eventos.instalar(config.EVENTOS_ANEL_MAX,
                          config.EVENTOS_ANEL_MAX_BYTES) is None:
        log_sys.error("❌ proveniência: registro não pôde ser criado — segue desligada")
    else:
        eventos.emitir("processo.iniciado", {
            "anel_max": config.EVENTOS_ANEL_MAX,
            "anel_max_bytes": config.EVENTOS_ANEL_MAX_BYTES,
            "catalogo": eventos.resumo_catalogo()})

    # 3. Primeira conexão ao Telegram.
    log_sys.info("🔌 Conectando...")
    await client.connect()
    if not await client.is_user_authorized():
        log_sys.error("❌ Sessão inválida")
        return False

    me = await client.get_me()
    log_sys.info(f"✅ {me.first_name} (@{me.username}) | ID={me.id}")
    log_sys.info(f"📡 {GRUPOS_ORIGEM} → {GRUPO_DESTINO}")

    # 4. Fontes resolvidas UMA vez por processo — decisão registrada:
    # alteração da lista de grupos monitorados exige redeploy.
    fontes = await precarregar_usernames(client, GRUPOS_ORIGEM)
    if not fontes:
        log_sys.error("❌ Nenhuma fonte de origem resolvida — encerrando.")
        return False
    # [Curadoria] Canais só de AVAL (config.GRUPOS_AVAL — Nerd Ofertas):
    # resolvidos pela mesma função, mas NUNCA entram nos handlers das fontes
    # — nada deles vai ao canal. Sem o canal resolvido, só o aval dele falta.
    avais = (await precarregar_usernames(client, config.GRUPOS_AVAL)
             if config.GRUPOS_AVAL else [])
    fontes = curadoria.fontes_sem_aval(fontes, avais)

    # [S6.1] Sonda de ENTREGA — diagnóstico temporário, DESLIGADO por
    # padrão. Sem SONDA_ENTREGA=1 o módulo nem é importado. Registrada
    # ANTES dos handlers da casa para carimbar a chegada antes de
    # qualquer processamento. Reverter: apagar este bloco e diagnostico/.
    if os.environ.get("SONDA_ENTREGA") == "1":
        from diagnostico.sonda_entrega import instalar as _instalar_sonda
        _instalar_sonda(client, fontes)

    # [S6.4] ACK imediato — transporte. ANTES dos handlers da casa: o
    # _dispatch_update aguarda os callbacks em sequência e este só agenda
    # (nunca espera o pipeline). Pré-condição falhando => não instala,
    # loga o motivo e o Telethon segue nativo. Ver ack_imediato.py.
    ack_imediato.instalar(client)

    # [S6.8-A] Heartbeat de sessão — PING público adicional, desligado
    # sem HEARTBEAT_PING_S. Não bloqueia o boot; cancelado em _encerrar.
    _TASKS_FUNDO["heartbeat"] = heartbeat_sessao.iniciar(client)

    # [Cupons] Espera automática de FloodWait do Telethon passa a ter UMA
    # linha no log (⏳ [ESPERA_TELETHON]); o comportamento do Telethon e o
    # destino dos registros dele não mudam. Ver espera_telethon.py.
    espera_telethon.instalar()

    # [Cupons] Post de CUPOM sai também no canal de cupons (com mídia, a
    # cópia logo depois do principal) — desligado sem CANAL_CUPONS. Não
    # cria task; o canal principal nunca espera.
    espelho_cupons.iniciar()

    # [Frente 8] Remoções de posts FUNDIDOS que ficaram pendentes antes
    # do restart: UMA consulta local, agora, sem varredura periódica.
    # Só agenda tasks (não bloqueia o boot). [F1.2] Raiz MANUTENCAO: cobre
    # este passo (a consulta e o agendamento) e o desfecho dele. As remoções
    # retomadas são tasks próprias, que vivem mais que o passo: nascem no
    # contexto de FORA da execução, copiado antes de abri-la — sem exec,
    # nunca penduradas numa execução já encerrada.
    fora = contextvars.copy_context()
    with eventos.execucao(tipo="MANUTENCAO"):
        try:
            fora.run(convergencia.retomar_remocoes)
        except Exception as e:
            log_sys.error(f"❌ retomar_remocoes: {e}")
            eventos.marcar_desfecho("ERRO", e)

    # 5. Handlers — UMA vez. A completude da entrada é ligada antes:
    # os handlers a alimentam desde o primeiro update, e ela devolve ao
    # MESMO ponto de entrada as mensagens que o Telegram não entregou.
    completude.instalar(client, fontes, processar)
    _registrar_handlers(fontes)
    # [Origem apagada] A fonte apagou → o post sai do canal quando
    # nenhuma origem dele ficou no ar. O handler só agenda. Se quem
    # apagou era a CHEFE e outra fonte segura o post, ela assume
    # (sucessão), entrando pelo MESMO ponto de entrada. [F1.2, B5] A origem
    # que a sucessão acha sumida chega à exclusão com via SUCESSAO.
    origem_apagada.instalar(client, fontes)
    sucessao.instalar(client, fontes, processar,
                      functools.partial(origem_apagada.apagadas, via="SUCESSAO"))
    # [Lista própria ML] Conversão que falhou por atraso do Mercado Livre
    # ganha UMA nova passagem pelo MESMO ponto de entrada (via TRANSITORIA).
    reinjecao.instalar(client, fontes, processar)
    # [Frente M] O DONO apagou um post do canal → a campanha segue no post
    # que ficou (fusão) e o espelho sai junto; sem post que ficou, o
    # apagado fica apagado até o fim da vida. Handler só sobre o destino;
    # a conferência periódica (passo 6) cobre o aviso perdido.
    try:
        post_apagado.instalar(client, await client.get_entity(GRUPO_DESTINO))
    except Exception as e:
        log_sys.error(f"❌ handler do destino (frente M): {e}")
    # [Curadoria] Hardware só com aval (Fada Promoções / Nerd Ofertas): o
    # portão roda no pipeline; aqui liga a leitura do canal de aval e a
    # liberação das seguradas pelo MESMO ponto de entrada (processar).
    # UMA varredura por processo; encerrada em _encerrar.
    try:
        _TASKS_FUNDO["curadoria"] = curadoria.instalar(client, fontes, avais, processar)
    except Exception as e:
        log_sys.error(f"❌ curadoria: {e}")
    # [Comentários] A resposta da fonte ao próprio post que é SINAL OBJETIVO
    # ("Precinho", "Esgotado") vira resposta ao nosso post. Handler próprio,
    # depois dos da casa: só decide e agenda — nunca espera, nunca entra no
    # pipeline da oferta. A barreira da lane da fonte diz quando o pipeline
    # terminou os alvos do lote; o sinal positivo solta a curadoria pelo
    # mesmo ponto de entrada (curadoria.liberar_por_sinal → processar).
    try:
        comentarios.instalar(client, fontes, barreira=aguardar_lane)
    except Exception as e:
        log_sys.error(f"❌ comentarios: {e}")

    # 6. Tarefas de fundo — UMA instância de cada por processo.
    # _iniciar_orchestrator é aguardado, não posto em task: ele apenas
    # loga os parâmetros operacionais e retorna de imediato. Envolvê-lo
    # numa task criava uma task supérflua que morria em seguida.
    _TASKS_FUNDO["health"] = asyncio.create_task(_health_check())
    await _iniciar_orchestrator()
    _TASKS_FUNDO["web"] = asyncio.create_task(_iniciar_servidor_web())
    # [F1.1] API privada (só leitura, rede privada) + processo.vida — UMA task
    # por processo, e só com a proveniência ligada no passo 2b.
    if eventos.registro_atual() is not None:
        _TASKS_FUNDO["api_privada"] = asyncio.create_task(_ligar_api_privada())
    # [Frente M] conferência do canal de destino (cobre o aviso de exclusão
    # perdido) — UMA task por processo, contexto vazio.
    _TASKS_FUNDO["conferencia_destino"] = post_apagado.iniciar_conferencia()
    # [P0] amostrador do atraso do event loop — UMA task por processo (a
    # própria corrotina recusa uma segunda instância); encerrada em _encerrar.
    _TASKS_FUNDO["loop"] = asyncio.create_task(medicao_desempenho.amostrar_loop())

    # 7. Sinais — instalados no PROCESSO, onde nascem os recursos que o
    # teardown finaliza (simetria criar/finalizar). add_signal_handler e
    # nao signal.signal: o callback roda NO LOOP, nunca entre bytecodes,
    # que e' o que torna o fechamento da admissao atomico.
    _loop = asyncio.get_running_loop()
    for _s in (signal.SIGTERM, signal.SIGINT):
        try:
            _loop.add_signal_handler(_s, _on_sinal, _s)
        except (NotImplementedError, RuntimeError) as e:
            log_sys.warning(f"⚠️ sem handler para {_s!s}: {e}")

    _log_lifecycle("boot")
    return True


# ── Lifecycle de CONEXÃO — pode reexecutar ────────────────────────
async def _run() -> bool:
    """
    Ciclo de conexão. Contém EXCLUSIVAMENTE o que pertence à sessão do
    Telegram.

    NÃO inicializa globals, NÃO abre banco, NÃO registra handler e NÃO
    cria tarefa de fundo. Tudo isso é de processo e vive em
    _preparar_processo. Esta função pode rodar mil vezes sem acumular
    nada — é o contrato da Frente E.
    """
    global _CICLO
    _CICLO += 1

    if not client.is_connected():
        log_sys.info(f"🔌 Reconectando... (ciclo={_CICLO})")
        await client.connect()

    if not await client.is_user_authorized():
        log_sys.error("❌ Sessão inválida")
        return False

    log_sys.info("🚀 FOGUETÃO — ONLINE")
    eventos.emitir("processo.online", {"ciclo": _CICLO})
    _log_lifecycle("run")

    await client.run_until_disconnected()
    return True


# ── Loop principal com restart automático ──────────────────────────
async def main() -> None:
    plataformas.inicializar()  # boot do catálogo (único por processo)

    # Boot do processo — fora do laço, pela MESMA razão do catálogo.
    if not await _preparar_processo():
        log_sys.error("❌ Boot interrompido — encerrando sem restart.")
        return

    while True:
        try:
            conectado = await _run()
        except (AuthKeyUnregisteredError, SessionPasswordNeededError) as e:
            log_sys.error(f"❌ Auth fatal: {e}")
            break
        except Exception as e:
            # [E3.4] Durante o shutdown, sair ANTES do disconnect do
            # caminho de restart: o Telegram deve ser desconectado
            # exclusivamente por _encerrar(), depois do drain.
            if g._encerrando:
                log_sys.error(f"🛑 erro durante shutdown: {e}", exc_info=True)
                break
            log_sys.error(f"💥 Caiu: {e} — restart em 15s", exc_info=True)
            try:
                await client.disconnect()
            except Exception:
                pass
            await asyncio.sleep(15)
            continue

        # _run() retornou sem exceção:
        #   False → sessão inválida: terminal, NÃO reiniciar;
        #   True  → desconexão limpa: reconecta (resiliência do worker).
        if not conectado:
            log_sys.error("❌ Sessão inválida — encerrando sem restart.")
            break

        # [E3.4] Desconexao provocada pelo shutdown: terminal, nao
        # reconecta. Sem este guard o laco trataria como queda de rede.
        if g._encerrando:
            break

    # [E3.4] OBRIGATORIO: client.disconnect() (passo 5) faz _run()
    # retornar e o laco sair, mas _encerrar() ainda precisa executar os
    # passos 6 (web) e 7 (DB). Sem este await, asyncio.run() cancela a
    # task de shutdown no meio do teardown.
    if _TAREFA_SHUTDOWN is not None:
        await _TAREFA_SHUTDOWN


if __name__ == "__main__":
    asyncio.run(main())
