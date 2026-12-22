"""
TAREFAS DE FUNDO — o contexto em que nascem, o inventário de quem agenda
trabalho e a ordem do desligamento. E a extração de texto e links da
ingestão.

De onde veio: estas guardas viviam nos testes da proveniência (o "Brain":
tests/test_eventos_tarefas.py E01/E02/E03/E05/E06 e
tests/test_eventos_entrada.py R02). A proveniência saiu do worker; as
regras que elas protegem são do NEGÓCIO e ficam — por isso vieram para cá,
sem a coleta de eventos.

A REGRA DO CONTEXTO VAZIO: a tarefa INDEPENDENTE — a que quem a cria não
aguarda e que pode viver mais que ele — nasce num contexto VAZIO
(`context=contextvars.Context()`). Hoje as ContextVars do processo são
DUAS: `transitorio._ATUAL`, o pedido de conversão transitória de UMA
mensagem, que o pipeline abre em toda passagem, antes de normalizar — uma
tarefa independente que o herdasse pediria reinjeção em nome de uma
mensagem alheia, já descartada; e `client._IDENTIDADE` ([Foto direto,
22/12/2026]), a identidade (random_id) do envio da publicação nova — aberta
só em volta de UM send_file/send_message (pipeline.saida), e uma tarefa
independente que a herdasse mandaria a mensagem DELA com a identidade da
publicação (o Telegram a descartaria como cópia). As duas: contexto VAZIO.
ContextVar NOVA, importador novo de contextvars ou
ponto novo de agendamento quebram este arquivo de propósito: a linhagem
tem de ser decidida (manter o contexto vazio ou copiar um de referência).

  T01  as fábricas independentes criam a task num contexto vazio (AST);
       todo ponto INDEPENDENTE do inventário também
  T02  inventário FECHADO dos mecanismos de agendamento (tirados da própria
       stdlib), por (arquivo, função, mecanismo) — ponto novo, ou que some,
       quebra o teste; o mecanismo é visto por qualquer nome que o arquivo
       lhe dê (alias de módulo, nome renomeado, submódulo do asyncio,
       atribuição simples, __import__/import_module com texto)
  T03  as ContextVars são transitorio._ATUAL e client._IDENTIDADE; os
       importadores de contextvars são uma lista fechada
  T04  os callbacks de término (add_done_callback rodam no contexto de quem
       os registrou) só limpam estrutura
  T05  dinâmico: com o pedido transitório aberto em quem cria, a remoção da
       fusão (convergencia) NÃO o vê; controle positivo: uma task comum o vê
       ([Limpeza, 16/12/2026] as tarefas do espelho do canal de cupons saíram
       com ele). T05b: o mesmo para a identidade do envio
  T06  ingestão: o padrão de URL é o histórico; texto_de/links_de/ingerir
       iguais às expressões originais num corpus de casos de borda
  T07  desligamento (main._encerrar): drain → conferência do destino →
       frente M (post_apagado) → HTTP → Telegram → banco (o encerramento do
       espelho saiu com ele);
       post_apagado.encerrar fecha a admissão, aguarda com prazo e cancela
       aguardando; agendar/suspeito recusam depois do encerramento
  T08  admissão da fila: cheia (200) recusa com o aviso de sempre;
       encerrando recusa calada; nos dois casos nenhuma task nasce e nada
       chega ao pipeline (ex-F09 de tests/test_eventos_entrada.py)
  T09  remoção da fusão: idempotente por post enquanto corre; ao terminar,
       o post sai de convergencia._EM_CURSO (nada preso); o callback de
       uma remoção antiga nunca tira a mais nova do mesmo post (ex-"nada
       preso" de tests/test_eventos_tarefas.py)
  T10  a conferência do canal de destino nasce no boot: iniciar_conferencia
       devolve a task viva e ela confere de fato (ex-E01 dinâmico)
  T11  isolamento por evento (orchestrator_fila._blindado): a exceção no
       pipeline de UM evento vira "❌ Worker: <erro>" (ERROR, com o
       traceback — exc_info) e não sobe; o evento seguinte da mesma
       origem roda normal; cancelamento atravessa, sem log (lacuna nova
       da medição da !28: apagar esse log não quebrava nenhum teste)

    python tests/test_tarefas_de_fundo.py
"""
from __future__ import annotations

import ast
import asyncio
import contextvars
import datetime as dt
import inspect
import itertools
import os
import re
import sys
import types as _pytypes

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import telethon  # noqa: E402  — REAL, antes do harness
from telethon import TelegramClient, utils  # noqa: E402
from telethon.sessions import StringSession  # noqa: E402
from telethon.tl import types  # noqa: E402

assert hasattr(telethon.TelegramClient, "_dispatch_update"), "telethon FALSO — abortado"

from _harness_e5 import preparar, rodar, RAIZ  # noqa: E402

preparar()

import logging                                                   # noqa: E402

import globals as g                                              # noqa: E402
import plataformas                                               # noqa: E402
import transitorio                                               # noqa: E402
from database import _init_db                                    # noqa: E402
from pipeline import convergencia, identidade, ingestao  # noqa: E402
from pipeline import orchestrator_fila, post_apagado             # noqa: E402
from pipeline.completude import EventoRecuperado                 # noqa: E402

plataformas.inicializar()
_init_db()
g._init_globals()

_REAVALIAR = "reavaliar o contexto vazio das tarefas independentes"
_IGNORAR = {".git", "tests", "venv", ".venv", "__pycache__", "node_modules"}


# ─────────────────────────────────────────────────────────────────
# AST do repositório (código de produção)
# ─────────────────────────────────────────────────────────────────
def _arquivos():
    for raiz, dirs, arquivos in os.walk(RAIZ):
        dirs[:] = [d for d in dirs if d not in _IGNORAR]
        for a in arquivos:
            if a.endswith(".py"):
                yield os.path.relpath(os.path.join(raiz, a), RAIZ)


def _arvore(rel):
    with open(os.path.join(RAIZ, rel), encoding="utf-8") as f:
        return ast.parse(f.read())


def _nome_final(func):
    if isinstance(func, ast.Attribute):
        return func.attr
    if isinstance(func, ast.Name):
        return func.id
    return ""


def _funcao(rel, nome):
    return next(n for n in ast.walk(_arvore(rel))
                if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == nome)


def _create_tasks(no):
    return [n for n in ast.walk(no) if isinstance(n, ast.Call)
            and _nome_final(n.func) == "create_task"]


def _contexto_vazio(call):
    return ([(k.arg, ast.unparse(k.value)) for k in call.keywords]
            == [("context", "contextvars.Context()")])


# ─────────────────────────────────────────────────────────────────
# T01 — fábricas independentes: contexto vazio
# ─────────────────────────────────────────────────────────────────
_FABRICAS = (("pipeline/convergencia.py", "agendar_remocao", "_remover"),
             ("pipeline/post_apagado.py", "agendar", "apagados"),
             ("pipeline/post_apagado.py", "agendar_copias", "copias_apagadas"),
             ("pipeline/post_apagado.py", "iniciar_conferencia", "_laco"),
             ("pipeline/post_apagado.py", "suspeito", "_verificar"),
             ("pipeline/reinjecao.py", "agendar", "_reinjetar"))


def test_t01_fabricas_criam_em_contexto_vazio(r):
    for rel, fn, co in _FABRICAS:
        cts = _create_tasks(_funcao(rel, fn))
        ok = (len(cts) == 1 and len(cts[0].args) == 1
              and isinstance(cts[0].args[0], ast.Call)
              and _nome_final(cts[0].args[0].func) == co
              and _contexto_vazio(cts[0]))
        r.check(ok, f"T01.{rel}:{fn}.contexto_vazio", str([ast.unparse(c) for c in cts]))
    # Todo ponto que o inventário (T02) classifica como INDEPENDENTE.
    nos = _pontos_de_agendamento(com_no=True)
    indep = [k for k, v in _INVENTARIO.items()
             if k[2] == "create_task" and v.startswith("INDEPENDENTE")]
    r.check(len(indep) >= len(_FABRICAS), "T01.inventario_tem_as_fabricas", str(indep))
    for k in indep:
        r.check(k in nos and all(_contexto_vazio(c) for c in nos[k]),
                f"T01.{k[0]}:{k[1]}.independente_em_contexto_vazio",
                str([ast.unparse(c) for c in nos.get(k, [])]))


# ─────────────────────────────────────────────────────────────────
# T02 — inventário fechado dos mecanismos de agendamento
# ─────────────────────────────────────────────────────────────────
# Os mecanismos, TIRADOS da própria stdlib (não de uma lista escrita à mão):
# as funções públicas do asyncio cujo 1º parâmetro é o que será agendado, os
# métodos do laço que agendam (call_*, add_*, create_task, run_in_executor,
# set_task_factory) e os add_* do Future (add_done_callback). Mais o que cria
# execução sem aparecer assim: Task e TaskGroup (asyncio), Thread e Timer
# (threading), submit (executores). Função do asyncio (ou de um submódulo
# dele) só conta chamada pelo módulo ou importada de lá — por qualquer nome
# que o arquivo lhe dê: `import asyncio as _aio`, `from asyncio import
# to_thread as _tt`, `import asyncio.tasks as _t`, `_tt = asyncio.to_thread`,
# `__import__("asyncio")` (Event.wait não é asyncio.wait); Thread e Timer,
# o mesmo, pelo threading; método do
# laço/Future conta em qualquer objeto. Fora do alcance (a AST não segue
# valor): getattr com texto, a função passada como valor
# (functools.partial(asyncio.to_thread, f)), subclasse de Thread,
# Executor.map, _thread, signal.signal. É uma rede, não uma prova: o que
# não pode ser tocado de outra thread tem de se proteger sozinho (como os
# caches de URL, sob o lock do dono).
_NAO_AGENDAM = {"iscoroutinefunction": "introspecção", "call_exception_handler": "só reporta"}


def _mecanismos():
    fun = {"Task", "TaskGroup"}
    for n in asyncio.__all__:
        f = getattr(asyncio, n, None)
        if inspect.isfunction(f):
            ps = list(inspect.signature(f).parameters)
            if ps and ps[0] in ("coro", "coro_or_future", "coros_or_futures", "aws", "fs",
                                "arg", "fut", "func", "main"):
                fun.add(n)
    met = {n for n in dir(asyncio.AbstractEventLoop)
           if n.startswith(("call_", "add_", "create_task", "run_in_executor", "set_task_factory"))}
    met |= {n for n in dir(asyncio.Future) if n.startswith("add_")} | {"submit"}
    return fun - set(_NAO_AGENDAM), met - set(_NAO_AGENDAM), {"Thread", "Timer"}


# O inventário FECHADO: todo (arquivo, função mais interna, mecanismo) de
# produção que agenda trabalho, e a linhagem dele.
_INVENTARIO = {
    ("main.py", "<módulo>", "run"): "boot: asyncio.run(main())",
    ("main.py", "_on_sinal", "create_task"): "shutdown: _encerrar, handler de sinal",
    ("main.py", "_preparar_processo", "create_task"): "boot: health e web",
    ("main.py", "_preparar_processo", "add_signal_handler"): "boot: callback de sinal",
    ("main.py", "_encerrar", "wait"): "shutdown: drena tasks já existentes (aguardado)",
    ("main.py", "_encerrar", "gather"): "shutdown: tasks de fundo já existentes (aguardado)",
    ("heartbeat_sessao.py", "iniciar", "create_task"): "boot: laço do heartbeat",
    # [Heartbeat] o ping corre num executor para o timeout nunca o cancelar
    # (pong de ping cancelado = InvalidStateError no _handle_container do
    # Telethon, e o resto do contêiner se perde): UM por laço — outro só se
    # o Telethon cancelar o ping (desconexão) ou a válvula deixar um ping
    # perdido com ele; nunca mais de dois vivos. Herda o contexto do laço
    # (boot, sem pedido transitório — o heartbeat não passa pelo pipeline)
    ("heartbeat_sessao.py", "_enviar", "create_task"): "DO HEARTBEAT: executor dos pings (contexto do laço, boot)",
    ("heartbeat_sessao.py", "pingar", "wait"): "AGUARDADA com prazo, sem cancelar o ping",
    ("ack_imediato.py", "_ao_update", "call_later"): "CALLBACK: contexto do laço de updates do Telethon (raiz)",
    ("pipeline/orchestrator_fila.py", "_enfileirar", "create_task"): "DONA: a task da fila (lane)",
    ("pipeline/orchestrator_fila.py", "_enfileirar", "add_done_callback"): "CALLBACK: g._buf.discard",
    ("pipeline/normalizacao_links.py", "resolver_e_afiliar", "gather"): "AGUARDADA (copia o contexto: vê o pedido transitório, de propósito)",
    ("pipeline/montagem_imagem.py", "preparar_imagem_tg", "wait_for"): "AGUARDADA",
    # [Foto direto] prazo das consultas do limite de legenda da conta
    # (get_me, help.getAppConfig, help.getConfig): RPC comum — o Telethon
    # confere o cancelamento no _handle_rpc_result (diferente do pong do
    # heartbeat), então o prazo pode cancelar sem perder o contêiner
    ("pipeline/limites_telegram.py", "_chamar", "wait_for"): "AGUARDADA com prazo (RPC comum)",
    ("pipeline/completude.py", "_agendar", "create_task"): "handler: observar vem antes de processar (sem pedido aberto)",
    ("pipeline/sucessao.py", "agendar", "create_task"): "da exclusão (sem pedido aberto)",
    ("pipeline/sucessao.py", "agendar", "add_done_callback"): "CALLBACK: _EM_CURSO.pop",
    ("pipeline/origem_apagada.py", "agendar", "create_task"): "handler de exclusão (sem pedido aberto)",
    ("pipeline/origem_apagada.py", "agendar", "add_done_callback"): "CALLBACK: _TAREFAS.discard",
    ("pipeline/convergencia.py", "agendar_remocao", "create_task"): "INDEPENDENTE: contexto vazio",
    ("pipeline/convergencia.py", "agendar_remocao", "add_done_callback"): "CALLBACK: _EM_CURSO.pop",
    # [Frente M] post apagado à mão pelo dono: handler do destino e conferência
    ("pipeline/post_apagado.py", "agendar", "create_task"): "INDEPENDENTE: contexto vazio (handler do destino)",
    ("pipeline/post_apagado.py", "agendar", "add_done_callback"): "CALLBACK: _TAREFAS.discard",
    # [Frente M — cupons] o dono apagou a CÓPIA no canal de cupons: o post
    # sai do principal também (handler do canal de cupons)
    ("pipeline/post_apagado.py", "agendar_copias", "create_task"): "INDEPENDENTE: contexto vazio (handler do canal de cupons)",
    ("pipeline/post_apagado.py", "agendar_copias", "add_done_callback"): "CALLBACK: _TAREFAS.discard",
    ("pipeline/post_apagado.py", "iniciar_conferencia", "create_task"): "INDEPENDENTE: contexto vazio (conferência)",
    ("pipeline/post_apagado.py", "suspeito", "create_task"): "INDEPENDENTE: contexto vazio (verificação por suspeita do I/O)",
    ("pipeline/post_apagado.py", "suspeito", "add_done_callback"): "CALLBACK: _TAREFAS.discard",
    ("pipeline/post_apagado.py", "encerrar", "wait"): "shutdown: tasks da frente M em curso (aguardado, com prazo)",
    ("pipeline/post_apagado.py", "encerrar", "gather"): "shutdown: tasks da frente M canceladas (aguardado)",
    # [Curadoria] aval do canal curador e liberação da segurada pelo ponto de entrada
    ("pipeline/curadoria.py", "instalar", "create_task"): "INDEPENDENTE: contexto vazio (varredura do canal de aval)",
    ("pipeline/curadoria.py", "_agendar", "create_task"): "INDEPENDENTE: contexto vazio (aval do handler e liberação)",
    ("pipeline/curadoria.py", "_agendar", "add_done_callback"): "CALLBACK: _TAREFAS.discard",
    ("pipeline/curadoria.py", "encerrar", "wait"): "shutdown: liberações em curso (aguardado, com prazo)",
    ("pipeline/curadoria.py", "encerrar", "gather"): "shutdown: varredura e liberações canceladas (aguardado)",
    ("pipeline/curadoria.py", "_identificar", "gather"): "AGUARDADA dentro da observação do aval (contexto vazio)",
    # [Comentários] repasse seletivo da resposta da fonte ao nosso post
    ("pipeline/comentarios.py", "_agendar", "create_task"): "INDEPENDENTE: contexto vazio (repasse do comentário)",
    ("pipeline/comentarios.py", "_agendar", "add_done_callback"): "CALLBACK: _TAREFAS.discard",
    ("pipeline/comentarios.py", "encerrar", "wait"): "shutdown: repasses em curso (aguardado, com prazo)",
    ("pipeline/comentarios.py", "encerrar", "gather"): "shutdown: repasses cancelados (aguardado)",
    # [Lista própria ML] UMA nova passagem da mensagem cuja conversão falhou
    # por atraso do ML: nasce dentro da passagem da mensagem e vive mais que ela
    ("pipeline/reinjecao.py", "agendar", "create_task"): "INDEPENDENTE: contexto vazio (reinjeção transitória)",
    ("pipeline/reinjecao.py", "agendar", "add_done_callback"): "CALLBACK: _TAREFAS.discard",
}


def _nomes_importados(arv):
    """{nome local: caminho de origem} do arquivo inteiro (em qualquer ponto
    dele). Dos imports: `import asyncio as _aio` → _aio: asyncio; `import
    asyncio.tasks` → asyncio: asyncio; `from asyncio import to_thread as
    _tt` → _tt: asyncio.to_thread; `from threading import Thread as _T` →
    _T: threading.Thread. E das atribuições simples que ligam um nome a um
    desses caminhos: `_tt = asyncio.to_thread`, `rie = laco.run_in_executor`,
    `_aio = importlib.import_module("asyncio")`."""
    nomes = {}
    for n in ast.walk(arv):
        if isinstance(n, ast.Import):
            for a in n.names:
                raiz = a.name.split(".")[0]
                nomes[a.asname or raiz] = a.name if a.asname else raiz
        elif isinstance(n, ast.ImportFrom) and n.module and not n.level:
            for a in n.names:
                nomes[a.asname or a.name] = f"{n.module}.{a.name}"
    ligacoes = [(n.targets[0].id, n.value) for n in ast.walk(arv)
                if isinstance(n, ast.Assign) and len(n.targets) == 1
                and isinstance(n.targets[0], ast.Name)]
    ligacoes += [(n.target.id, n.value) for n in ast.walk(arv)
                 if isinstance(n, ast.AnnAssign) and n.value is not None
                 and isinstance(n.target, ast.Name)]
    mudou = True
    while mudou:
        mudou = False
        for nome, valor in ligacoes:
            if nome in nomes or not isinstance(valor, (ast.Name, ast.Attribute, ast.Call)):
                continue
            alvo = _caminho(valor, nomes)
            if alvo and ("." in alvo or alvo in ("asyncio", "threading")):
                nomes[nome] = alvo
                mudou = True
    return nomes


def _caminho(no, nomes):
    """Caminho pontuado de `no` (nome, cadeia de atributos ou import dinâmico
    — `__import__("m")`, `importlib.import_module("m")`, com qualquer alias),
    resolvido pelos nomes do arquivo. Nome não ligado vale por si:
    `asyncio.X` literal conta, como sempre contou."""
    if isinstance(no, ast.Name):
        return nomes.get(no.id, no.id)
    if isinstance(no, ast.Attribute):
        base = _caminho(no.value, nomes)
        return f"{base}.{no.attr}" if base else None
    if (isinstance(no, ast.Call) and no.args and isinstance(no.args[0], ast.Constant)
            and isinstance(no.args[0].value, str)):
        f = _caminho(no.func, nomes)
        if f in ("__import__", "builtins.__import__", "importlib.__import__"):
            return no.args[0].value.split(".")[0]      # __import__("a.b") devolve a
        if f == "importlib.import_module":
            return no.args[0].value
    return None


def _do_modulo(modulo, raiz):
    return modulo == raiz or modulo.startswith(raiz + ".")


def _mecanismo(func, fun, met, thr, nomes):
    modulo, _, nome = (_caminho(func, nomes) or "").rpartition(".")
    if _do_modulo(modulo, "asyncio") and nome in fun:
        return nome
    if _do_modulo(modulo, "threading") and nome in thr:
        return nome
    if isinstance(func, ast.Attribute) and func.attr in met:
        return func.attr
    if modulo and nome in met:          # método do laço/Future ligado a um nome
        return nome
    return None


def _pontos_da_arvore(rel, arv, fun, met, thr, pontos):
    """Acrescenta a `pontos` os (rel, função mais interna, mecanismo) de `arv`."""
    nomes = _nomes_importados(arv)

    def visita(no, dono):
        for filho in ast.iter_child_nodes(no):
            if isinstance(filho, (ast.FunctionDef, ast.AsyncFunctionDef)):
                visita(filho, filho.name)
                continue
            if isinstance(filho, ast.Call):
                m = _mecanismo(filho.func, fun, met, thr, nomes)
                if m:
                    pontos.setdefault((rel, dono, m), []).append(filho)
            visita(filho, dono)
    visita(arv, "<módulo>")
    return pontos


def _pontos_de_agendamento(com_no=False):
    """{(arquivo, função mais interna, mecanismo)} — com_no: também os nós."""
    fun, met, thr = _mecanismos()
    pontos = {}
    for rel in _arquivos():
        if rel.split(os.sep)[0] == "testes_ml":
            continue                    # sondas manuais, fora do processo do worker
        _pontos_da_arvore(rel, _arvore(rel), fun, met, thr, pontos)
    return pontos if com_no else set(pontos)


# Formas de escrever a chamada que o inventário tem de ver — e as que não
# agendam. As com alias escapavam até a main 3bc8ff50 (frente C1): `import
# asyncio as _aio` + `_aio.to_thread(f)` punha uma thread nova no processo
# sem quebrar o T02.
_FORMAS = (
    ("import asyncio\ndef f():\n    asyncio.to_thread(g)\n", "to_thread"),
    ("from asyncio import to_thread\ndef f():\n    to_thread(g)\n", "to_thread"),
    ("import threading\ndef f():\n    threading.Thread(target=g)\n", "Thread"),
    ("def f(laco):\n    laco.run_in_executor(None, g)\n", "run_in_executor"),
    ("import asyncio as _aio\ndef f():\n    _aio.to_thread(g)\n", "to_thread"),
    ("from asyncio import to_thread as _tt\ndef f():\n    _tt(g)\n", "to_thread"),
    ("import asyncio.tasks as _t\ndef f():\n    _t.ensure_future(g())\n", "ensure_future"),
    ("import asyncio.tasks\ndef f():\n    asyncio.tasks.ensure_future(g())\n", "ensure_future"),
    ("from asyncio import tasks as _t\ndef f():\n    _t.ensure_future(g())\n", "ensure_future"),
    ("from asyncio.tasks import ensure_future as _ef\ndef f():\n    _ef(g())\n", "ensure_future"),
    ("import threading as _th\ndef f():\n    _th.Thread(target=g)\n", "Thread"),
    ("from threading import Thread as _T\ndef f():\n    _T(target=g)\n", "Thread"),
    ("from threading import Timer as _Tm\ndef f():\n    _Tm(1, g)\n", "Timer"),
    ("import asyncio\ndef f():\n    _tt = asyncio.to_thread\n    _tt(g)\n", "to_thread"),
    ("def f(laco):\n    rie = laco.run_in_executor\n    rie(None, g)\n", "run_in_executor"),
    ("def f():\n    __import__('asyncio').to_thread(g)\n", "to_thread"),
    ("import importlib\ndef f():\n    importlib.import_module('threading').Thread(target=g)\n", "Thread"),
    ("from importlib import import_module as carregar\ndef f():\n    carregar('asyncio').to_thread(g)\n",
     "to_thread"),
    ("import importlib\n_aio = importlib.import_module('asyncio')\ndef f():\n    _aio.to_thread(g)\n",
     "to_thread"),
    # não agendam
    ("import threading\ndef f():\n    threading.Lock()\n", None),
    ("from threading import Lock as _L\ndef f():\n    _L()\n", None),
    ("def f(evento):\n    evento.wait()\n", None),
    ("import asyncio as _aio\ndef f():\n    _aio.sleep(1)\n", None),
    ("import threading\ndef f():\n    trava = threading.Lock\n    trava()\n", None),
    ("import importlib\ndef f():\n    importlib.import_module('json').loads(g)\n", None),
)


def test_t02_inventario_fechado_dos_mecanismos_de_agendamento(r):
    fun, met, thr = _mecanismos()
    essenciais = {"create_task", "ensure_future", "gather", "shield", "wait", "wait_for",
                  "as_completed", "to_thread", "run_coroutine_threadsafe", "Task", "TaskGroup"}
    r.check(essenciais <= fun and {"call_soon", "call_later", "call_at", "call_soon_threadsafe",
                                   "run_in_executor", "add_done_callback", "create_task",
                                   "set_task_factory", "add_signal_handler"} <= met,
            "T02.mecanismos_tirados_da_stdlib", f"funcoes={sorted(fun)} metodos={sorted(met)}")
    erradas = []
    for fonte, esperado in _FORMAS:
        achado = set(_pontos_da_arvore("forma.py", ast.parse(fonte), fun, met, thr, {}))
        if achado != ({("forma.py", "f", esperado)} if esperado else set()):
            erradas.append(f"{fonte.splitlines()[0]} | {fonte.splitlines()[-1].strip()} "
                           f"→ {sorted(m for _, _, m in achado)} (esperado {esperado})")
    r.check(not erradas, "T02.formas_de_chamada",
            f"{len(erradas)}/{len(_FORMAS)} formas lidas errado: {erradas}")
    pontos = _pontos_de_agendamento()
    r.check(pontos == set(_INVENTARIO), "T02.inventario_exato",
            f"novos={sorted(pontos - set(_INVENTARIO))} sumiram={sorted(set(_INVENTARIO) - pontos)}")


# ─────────────────────────────────────────────────────────────────
# T03 — a única ContextVar e os importadores de contextvars
# ─────────────────────────────────────────────────────────────────
def _referencias_contextvar(arv):
    """Nós que citam ContextVar: atributo .ContextVar, o nome ContextVar ou
    um alias importado de contextvars (from contextvars import ContextVar as X)."""
    aliases = {"ContextVar"}
    for n in ast.walk(arv):
        if isinstance(n, ast.ImportFrom) and n.module == "contextvars":
            aliases |= {a.asname or a.name for a in n.names if a.name == "ContextVar"}
    return [n for n in ast.walk(arv)
            if (isinstance(n, ast.Attribute) and n.attr == "ContextVar")
            or (isinstance(n, ast.Name) and n.id in aliases)]


def test_t03_a_unica_contextvar_e_o_pedido_transitorio(r):
    criadas, citacoes, importadores = [], set(), set()
    for rel in _arquivos():
        arv = _arvore(rel)
        if any((isinstance(n, ast.Import) and any(a.name.split(".")[0] == "contextvars"
                                                  for a in n.names))
               or (isinstance(n, ast.ImportFrom) and (n.module or "").split(".")[0] == "contextvars")
               for n in ast.walk(arv)):
            importadores.add(rel)
        refs = _referencias_contextvar(arv)
        if refs:
            citacoes.add(rel)
        ids = {id(x) for x in refs}
        for n in ast.walk(arv):
            if isinstance(n, ast.Call) and id(n.func) in ids:
                criadas.append((rel, ast.unparse(n.args[0]) if n.args else "?"))
    # [Foto direto, 22/12/2026] client._IDENTIDADE: decidida — contexto
    # VAZIO para a tarefa independente (T05b).
    r.check(sorted(criadas) == [("client.py", "'foguetao_identidade_do_envio'"),
                                ("transitorio.py", "'conversao_transitoria'")],
            "T03.so_o_pedido_transitorio", f"ContextVar nova: {_REAVALIAR} — {sorted(criadas)}")
    r.check(citacoes == {"client.py", "transitorio.py"}, "T03.contextvar_so_citada_em_transitorio",
            f"ContextVar citada fora de transitorio: {_REAVALIAR} — {sorted(citacoes)}")
    r.check(importadores == {"client.py",
                             "pipeline/comentarios.py", "pipeline/convergencia.py",
                             "pipeline/curadoria.py",
                             "pipeline/post_apagado.py", "pipeline/reinjecao.py",
                             "transitorio.py"},
            "T03.importadores_de_contextvars_lista_fechada",
            f"importador novo de contextvars: {_REAVALIAR} — {sorted(importadores)}")
    r.check(transitorio._ATUAL.name == "conversao_transitoria", "T03.identidade_da_contextvar")


# ─────────────────────────────────────────────────────────────────
# T04 — callbacks de término só limpam estrutura
# ─────────────────────────────────────────────────────────────────
def _so_limpa_estrutura(no):
    """O callback é método de limpeza de estrutura (discard/pop/remove de um
    dict/set do módulo) ou lambda que só chama pop/get/discard — nada de
    I/O."""
    if isinstance(no, ast.Attribute):
        return no.attr in ("discard", "pop", "remove")
    if isinstance(no, ast.Lambda):
        chamadas = [c for c in ast.walk(no.body) if isinstance(c, ast.Call)]
        return bool(chamadas) and all(
            _nome_final(c.func) in ("pop", "get", "discard") for c in chamadas)
    return False


def test_t04_callbacks_de_termino_so_limpam_estrutura(r):
    """add_done_callback roda o callback numa cópia do contexto de QUEM O
    REGISTROU — o contexto vazio da task não vale para ele."""
    sitios = {k: v for k, v in _pontos_de_agendamento(com_no=True).items()
              if k[2] == "add_done_callback"}
    ruins = []
    for (rel, dono, _m), nos in sorted(sitios.items()):
        for c in nos:
            arg = c.args[0] if c.args else None
            if not _so_limpa_estrutura(arg):
                ruins.append((rel, dono, ast.unparse(arg)[:80] if arg is not None else "?"))
    r.check(len(sitios) == 10 and ruins == [], "T04.callbacks_so_limpam_estrutura",
            f"sitios={len(sitios)} ruins={ruins}")


# ─────────────────────────────────────────────────────────────────
# T05 — dinâmico: a independente não vê o pedido de quem a criou
# ─────────────────────────────────────────────────────────────────
def test_t05_independente_nao_herda_o_pedido_transitorio(r):
    vistos = {}

    async def sonda(nome):
        vistos[nome] = transitorio._ATUAL.get()

    async def remover_falso(msg_id_dest, motivo="FUSAO"):
        await sonda("convergencia")

    async def cenario():
        pedido = transitorio.abrir()                # o que o pipeline faz em toda passagem
        orig = convergencia._remover
        convergencia._remover = remover_falso
        try:
            convergencia.agendar_remocao(987654321, "FUSAO")
            t_comum = asyncio.get_running_loop().create_task(sonda("controle"))
            await asyncio.gather(convergencia._EM_CURSO.get(987654321) or asyncio.sleep(0),
                                 t_comum)
        finally:
            convergencia._remover = orig
            convergencia._EM_CURSO.pop(987654321, None)
        return pedido
    pedido = asyncio.run(cenario())
    r.check(vistos.get("controle") is pedido, "T05.controle_positivo_task_comum_herda",
            str(vistos))
    r.check("convergencia" in vistos and vistos["convergencia"] is None,
            "T05.remocao_da_fusao_sem_o_pedido", str(vistos))


def test_t05b_independente_nao_herda_a_identidade_do_envio(r):
    """A identidade do envio (client.identidade_do_envio) aberta em quem cria:
    a remoção da fusão (tarefa independente) NÃO a vê; uma task comum vê."""
    import client as modulo_client
    vistos = {}

    async def sonda(nome):
        vistos[nome] = modulo_client._IDENTIDADE.get()

    async def remover_falso(msg_id_dest, motivo="FUSAO"):
        await sonda("convergencia")

    async def cenario():
        orig = convergencia._remover
        convergencia._remover = remover_falso
        try:
            with modulo_client.identidade_do_envio(424242):
                convergencia.agendar_remocao(987654322, "FUSAO")
                t_comum = asyncio.get_running_loop().create_task(sonda("controle"))
            await asyncio.gather(convergencia._EM_CURSO.get(987654322) or asyncio.sleep(0),
                                 t_comum)
        finally:
            convergencia._remover = orig
            convergencia._EM_CURSO.pop(987654322, None)
    asyncio.run(cenario())
    r.check(getattr(vistos.get("controle"), "random_id", None) == 424242,
            "T05b.controle_positivo_task_comum_herda", str(vistos))
    r.check("convergencia" in vistos and vistos["convergencia"] is None,
            "T05b.remocao_da_fusao_sem_a_identidade", str(vistos))


# ─────────────────────────────────────────────────────────────────
# T06 — ingestão: a mesma extração de sempre
# ─────────────────────────────────────────────────────────────────
TC = TelegramClient(StringSession(), 1, "0" * 32)
CANAL = 1825680721
_ENTIDADES = {}
_IDS = itertools.count(20000)


def _entidade(cid):
    ent = _ENTIDADES.get(cid)
    if ent is None:
        ent = types.Channel(id=cid, title=f"c{cid}", photo=types.ChatPhotoEmpty(),
                            date=dt.datetime.now(dt.timezone.utc), access_hash=77,
                            username=f"canal{cid}", broadcast=True)
        _ENTIDADES[cid] = ent
    return ent


def mensagem(mid, texto, **extra):
    """Message REAL do Telethon, ligada ao cliente (texto em markdown)."""
    m = types.Message(id=mid, peer_id=types.PeerChannel(CANAL),
                      date=dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=5),
                      message=texto, post=True, **extra)
    ent = _entidade(CANAL)
    m._finish_init(TC, {int(utils.get_peer_id(ent)): ent}, None)
    return m


# O padrão e as expressões de pipeline/ingestao.py em b4c0db2 (antes de
# virarem texto_de/links_de).
_RE_URL_ORIGINAL = re.compile(r'https?://[^\s\)\]>,"\'<' + "".join(
    chr(92) + "u" + h for h in ("200b", "200c", "200d", "2060")) + "]+")


def _texto_original(m):
    return m.text or getattr(m, "message", "") or ""


def _links_original(texto):
    return [u.strip().rstrip('.,;)>]}!?') for u in _RE_URL_ORIGINAL.findall(texto)]


def _corpus():
    zw = chr(0x200B)
    return [
        mensagem(next(_IDS), "Veja https://amzn.to/abc). Corre!"),
        mensagem(next(_IDS), "Clique aqui",
                 entities=[types.MessageEntityTextUrl(0, 11,
                                                      url="https://mercadolivre.com/sec/xyz")]),
        mensagem(next(_IDS), "a https://amzn.to/a" + zw + "b fim"),
        mensagem(next(_IDS), ""),
        mensagem(next(_IDS), "🔥 https://shope.ee/abc?x=1#frag, e "
                             "https://s.click.aliexpress.com/e/_abc!"),
        mensagem(next(_IDS), "(https://amzn.to/xyz)"),
        mensagem(next(_IDS), "https://a.com/xhttps://b.com/y"),
        mensagem(next(_IDS), "**Negrito** https://magazineluiza.com.br/p/123/ __fim__"),
    ]


def test_t06_ingestao_mesma_extracao(r):
    antes = dict(identidade._CHAT_USERNAME)       # ingerir aquece o cache id→@username
    try:
        r.check(ingestao._RE_URL.pattern == _RE_URL_ORIGINAL.pattern, "T06.regex_intacta")
        vazio = _pytypes.SimpleNamespace(text=None, message=None)
        r.check(ingestao.texto_de(vazio) == _texto_original(vazio) == "", "T06.texto_vazio")
        for i, m in enumerate(_corpus()):
            t = _texto_original(m)
            r.check(ingestao.texto_de(m) == t, f"T06.{i}.texto_de", repr(t))
            r.check(ingestao.links_de(t) == _links_original(t), f"T06.{i}.links_de",
                    f"{ingestao.links_de(t)} vs {_links_original(t)}")
            bruta = asyncio.run(ingestao.ingerir(EventoRecuperado(m)))
            r.check(bruta.texto == t and bruta.links == _links_original(t),
                    f"T06.{i}.ingerir_igual", f"{bruta.links}")
    finally:
        identidade._CHAT_USERNAME.clear()
        identidade._CHAT_USERNAME.update(antes)


# ─────────────────────────────────────────────────────────────────
# T07 — ordem do desligamento
# ─────────────────────────────────────────────────────────────────
def test_t07_encerramento_da_frente_m_antes_dos_recursos(r):
    """As tasks independentes da frente M (handler do destino e suspeitas,
    em post_apagado._TAREFAS) têm encerramento próprio: main._encerrar
    chama post_apagado.encerrar() depois do drain e da conferência
    cancelada e ANTES do HTTP, do Telegram e do banco
    — nenhuma task da frente M usa recurso depois do teardown. E o
    encerrar fecha a admissão, aguarda com prazo e cancela aguardando."""
    corpo = _funcao("main.py", "_encerrar").body

    def idx(pred):
        for i, stmt in enumerate(corpo):
            if any(pred(n) for n in ast.walk(stmt)):
                return i
        return -1

    def chama(txt):
        return lambda n: isinstance(n, ast.Call) and ast.unparse(n.func) == txt
    i_aborta = idx(lambda n: isinstance(n, ast.If) and ast.unparse(n.test) == "g._buf"
                   and any(isinstance(s, ast.Return) for s in n.body))
    i_conf = idx(lambda n: isinstance(n, ast.Call)
                 and ast.unparse(n) == "_TASKS_FUNDO.get('conferencia_destino')")
    i_m = idx(chama("post_apagado.encerrar"))
    i_esp = idx(chama("espelho_cupons.encerrar"))
    i_http = idx(chama("cliente_http._http_session.close"))
    i_tg = idx(chama("client.disconnect"))
    i_db = idx(chama("_fechar_db"))
    r.check(0 <= i_aborta < i_conf < i_m < i_http < i_tg < i_db,
            "T07.ordem_drain_conferencia_frente_m_http_telegram_banco",
            str((i_aborta, i_conf, i_m, i_http, i_tg, i_db)))
    r.check(i_esp == -1, "T07.sem_encerramento_do_espelho", str(i_esp))
    r.check(i_m >= 0 and isinstance(corpo[i_m], ast.Try), "T07.encerrar_frente_m_contido_em_try")
    enc = _funcao("pipeline/post_apagado.py", "encerrar")
    txt = ast.unparse(enc)
    r.check("_aberto = False" in txt and ".cancel()" in txt and "return_exceptions=True" in txt
            and "timeout=" in txt, "T07.admissao_prazo_cancela_aguarda", txt[:200])
    for fab in ("agendar", "suspeito"):
        r.check("_aberto" in ast.unparse(_funcao("pipeline/post_apagado.py", fab)),
                f"T07.{fab}_recusa_depois_do_encerramento")


# ─────────────────────────────────────────────────────────────────
# T08 — admissão da fila
# ─────────────────────────────────────────────────────────────────
class _Linhas(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.linhas = []

    def emit(self, rec):
        self.linhas.append((rec.levelname, rec.getMessage()))


def test_t08_admissao_recusa_sem_criar_task(r):
    evento = _pytypes.SimpleNamespace(chat_id=-1001825680721,
                                      message=_pytypes.SimpleNamespace(id=4242))
    chamadas = []

    async def pipeline_espiao(ev, is_edit=False):
        chamadas.append(ev.message.id)

    async def cenario(caso):
        buf_antes, enc_antes = set(g._buf), g._encerrando
        orig = orchestrator_fila._pipeline
        orchestrator_fila._pipeline = pipeline_espiao
        h = _Linhas()
        log = logging.getLogger("SISTEMA")
        log.addHandler(h)
        try:
            g._buf.clear()
            if caso == "FILA_CHEIA":
                g._buf.update(object() for _ in range(orchestrator_fila._FILA_MAX))
            else:
                g._encerrando = True
            n0 = len(g._buf)
            await orchestrator_fila._enfileirar(evento, False)
            await asyncio.sleep(0)
            n1 = len(g._buf)
        finally:
            log.removeHandler(h)
            orchestrator_fila._pipeline = orig
            g._buf.clear()
            g._buf.update(buf_antes)
            g._encerrando = enc_antes
        return n0, n1, h.linhas

    r.check(orchestrator_fila._FILA_MAX == 200, "T08.teto_de_admissao_200")
    for caso, esperado in (("FILA_CHEIA", [("WARNING", "⚠️ Fila cheia | id=4242")]),
                           ("ENCERRANDO", [])):
        chamadas.clear()
        n0, n1, linhas = asyncio.run(cenario(caso))
        r.check(n1 == n0, f"T08.{caso}.nenhuma_task_nasce", f"{n0} → {n1}")
        r.check(chamadas == [], f"T08.{caso}.nada_chega_ao_pipeline", str(chamadas))
        r.check(linhas == esperado, f"T08.{caso}.log_de_sempre", str(linhas))
    # controle positivo: com vaga e sem encerramento, a task nasce e roda
    chamadas.clear()

    async def admitida():
        orig = orchestrator_fila._pipeline
        orchestrator_fila._pipeline = pipeline_espiao
        try:
            await orchestrator_fila._enfileirar(evento, False)
            await asyncio.gather(*list(g._buf))
        finally:
            orchestrator_fila._pipeline = orig
    asyncio.run(admitida())
    r.check(chamadas == [4242] and not g._buf, "T08.controle_positivo_admitida_roda",
            str(chamadas))


# ─────────────────────────────────────────────────────────────────
# T09 — remoção da fusão: nada preso
# ─────────────────────────────────────────────────────────────────
def test_t09_remocao_nao_fica_presa(r):
    POST = 876543210
    portao, rodadas = {}, []

    async def remover_falso(msg_id_dest, motivo="FUSAO"):
        rodadas.append((msg_id_dest, motivo))
        await portao["aberto"].wait()

    async def cenario():
        portao["aberto"] = asyncio.Event()
        orig = convergencia._remover
        convergencia._remover = remover_falso
        try:
            convergencia.agendar_remocao(POST, "FUSAO")
            t1 = convergencia._EM_CURSO.get(POST)
            await asyncio.sleep(0)
            convergencia.agendar_remocao(POST, "FUSAO")      # em curso: não duplica
            mesma = convergencia._EM_CURSO.get(POST) is t1
            portao["aberto"].set()
            await t1
            await asyncio.sleep(0)                           # callbacks de término
            sobra = POST in convergencia._EM_CURSO
            # a guarda: o callback de uma remoção ANTIGA não tira a nova
            portao["aberto"] = asyncio.Event()
            convergencia.agendar_remocao(POST, "ORIGEM_APAGADA")
            t2 = convergencia._EM_CURSO.get(POST)
            cb_antigo = _callback_de_termino(t2)
            if cb_antigo is not None:
                cb_antigo(t1)                                # término "atrasado" da antiga
            fica_a_nova = convergencia._EM_CURSO.get(POST) is t2
            portao["aberto"].set()
            await t2
            await asyncio.sleep(0)
            return mesma, sobra, cb_antigo is not None, fica_a_nova, POST in convergencia._EM_CURSO
        finally:
            convergencia._remover = orig
            convergencia._EM_CURSO.pop(POST, None)
    mesma, sobra, achou_cb, fica_a_nova, sobra2 = asyncio.run(cenario())
    r.check(mesma and rodadas[:1] == [(POST, "FUSAO")] and len(rodadas) == 2,
            "T09.idempotente_enquanto_corre", str(rodadas))
    r.check(not sobra and not sobra2, "T09.ao_terminar_sai_de_EM_CURSO", f"{sobra} {sobra2}")
    r.check(achou_cb and fica_a_nova, "T09.callback_antigo_nao_tira_a_nova",
            f"achou_cb={achou_cb} fica_a_nova={fica_a_nova}")


def test_t10_conferencia_do_destino_nasce_no_boot(r):
    s = {}

    async def cenario():
        chamou = asyncio.Event()
        orig = (post_apagado._PRIMEIRA_S, post_apagado.conferir)

        async def conferir_espia():
            chamou.set()
        post_apagado._PRIMEIRA_S = 0.0
        post_apagado.conferir = conferir_espia
        g._encerrando = False
        t = None
        try:
            t = post_apagado.iniciar_conferencia()
            s["task"] = isinstance(t, asyncio.Task) and not t.done()
            try:
                await asyncio.wait_for(chamou.wait(), timeout=5.0)
                s["conferiu"] = True
            except asyncio.TimeoutError:
                s["conferiu"] = False
        finally:
            if t is not None:
                t.cancel()
                await asyncio.gather(t, return_exceptions=True)
            post_apagado._PRIMEIRA_S, post_apagado.conferir = orig
    asyncio.run(cenario())
    r.check(s.get("task"), "T10.devolve_a_task_viva")
    r.check(s.get("conferiu"), "T10.a_task_confere_o_destino")


def _callback_de_termino(tarefa):
    """O callback de término que agendar_remocao registrou na tarefa (o
    único, além do de wakeup do asyncio, que não é função Python nossa)."""
    for cb, _ctx in getattr(tarefa, "_callbacks", None) or ():
        if getattr(cb, "__name__", "") == "<lambda>":
            return cb
    return None


# ─────────────────────────────────────────────────────────────────
# T11 — isolamento por evento: a falha vira log, o cancelamento passa
# ─────────────────────────────────────────────────────────────────
class _Registros(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.registros = []

    def emit(self, rec):
        self.registros.append(rec)


class _Explodiu(Exception):
    pass


def test_t11_falha_do_evento_vira_log_do_worker(r):
    chat = -1001768101197
    vistos = []

    async def pipeline_espiao(ev, is_edit=False):
        vistos.append(ev.message.id)
        if ev.message.id == 5001:
            raise _Explodiu("pipeline quebrou no evento 5001")
        if ev.message.id == 5003:
            raise asyncio.CancelledError()

    def evento(mid):
        return _pytypes.SimpleNamespace(chat_id=chat, message=_pytypes.SimpleNamespace(id=mid))

    async def cenario():
        orig = orchestrator_fila._pipeline
        orchestrator_fila._pipeline = pipeline_espiao
        h = _Registros()
        log = logging.getLogger("SISTEMA")
        log.addHandler(h)
        s = {}
        try:
            # direto: a exceção NÃO sobe de _blindado
            try:
                await orchestrator_fila._blindado(evento(5001), False)
                s["nao_subiu"] = True
            except Exception as e:                          # noqa: BLE001
                s["nao_subiu"] = f"subiu {type(e).__name__}"
            s["log_falha"] = [(x.levelname, x.getMessage(), x.exc_info and x.exc_info[0])
                              for x in h.registros if "Worker" in x.getMessage()]
            h.registros.clear()
            # pelo caminho real (_enfileirar → lane → _blindado): a 5001 quebra,
            # a 5002 da MESMA origem roda depois; nenhuma task termina com erro
            vistos.clear()
            await orchestrator_fila._enfileirar(evento(5001), False)
            await orchestrator_fila._enfileirar(evento(5002), False)
            tarefas = list(g._buf)
            feitas, _ = await asyncio.wait(tarefas, timeout=10.0)
            s["fila"] = (len(feitas) == len(tarefas),
                         [t.exception() for t in feitas if not t.cancelled()], list(vistos))
            s["log_caminho"] = [x.getMessage() for x in h.registros if "Worker" in x.getMessage()]
            h.registros.clear()
            # cancelamento: atravessa _blindado, sem log
            try:
                await orchestrator_fila._blindado(evento(5003), False)
                s["cancelou"] = "não subiu"
            except asyncio.CancelledError:
                s["cancelou"] = True
            s["log_cancelado"] = [x.getMessage() for x in h.registros if x.levelno >= logging.ERROR]
        finally:
            log.removeHandler(h)
            orchestrator_fila._pipeline = orig
        return s

    s = asyncio.run(cenario())
    r.check(s.get("nao_subiu") is True, "T11.excecao_nao_sobe", str(s.get("nao_subiu")))
    r.check(s.get("log_falha") == [("ERROR", "❌ Worker: pipeline quebrou no evento 5001", _Explodiu)],
            "T11.falha_vira_log_do_worker_com_traceback", str(s.get("log_falha")))
    ok, excs, ordem = s.get("fila") or (False, None, None)
    r.check(ok and excs == [None, None] and ordem == [5001, 5002],
            "T11.falha_nao_contamina_o_evento_seguinte", str(s.get("fila")))
    r.check(s.get("log_caminho") == ["❌ Worker: pipeline quebrou no evento 5001"],
            "T11.log_tambem_pelo_caminho_real", str(s.get("log_caminho")))
    r.check(s.get("cancelou") is True and s.get("log_cancelado") == [],
            "T11.cancelamento_atravessa_sem_log", f"{s.get('cancelou')} {s.get('log_cancelado')}")
    r.check(not g._buf, "T11.nada_preso_na_fila", str(len(g._buf)))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "TAREFAS DE FUNDO · contexto, inventário, desligamento, ingestão"))
