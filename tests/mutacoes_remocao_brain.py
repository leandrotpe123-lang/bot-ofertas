"""
Mutações da REMOÇÃO DO BRAIN — relatório reproduzível.

A proveniência (pacote `eventos/` e os testes test_eventos_*) saiu do
worker. Algumas garantias de NEGÓCIO só eram conferidas por aqueles
testes, pelos eventos; elas foram migradas para o log e para
tests/test_tarefas_de_fundo.py. Cada mutação abaixo SABOTA uma dessas
garantias e roda o teste que a herdou: a mutação tem de MORRER, e a
checagem que morre tem de ser a MIGRADA (o nome dela aparece na falha).

MR-A: entram também as 6 mutações que, na medição da !28, só um TIMEOUT
de 600 s detectava (fila132, pa515, suc90, suc92a/b/c) e a lacuna nova do
log do Worker (orchestrator_fila._blindado). Com os prazos explícitos dos
testes, elas têm de morrer por falha EXPLÍCITA, em segundos.

Frente C1: o ponto novo de agendamento escrito por outro nome — alias de
módulo, nome renomeado, submódulo do asyncio, atribuição, __import__ — e a
varredura do health levada para uma thread por um alias local. Até a main
3bc8ff50 essas formas passavam pelo T02 sem quebrá-lo.

Critério (tests/_desfecho.py, julgar): cada sabotagem declara a checagem
esperada — ":: <nome> ::" (runner do harness) ou "-> <descrição> (" (runner
main()). GARANTIA = falha explícita com evidência completa E a checagem
esperada na lista de falhas; falha só em outra checagem é OUTRA_CHECAGEM
(não prova a garantia); TIMEOUT e ERRO à parte; VIVA = passou. A linha de
baixo de cada sabotagem mostra a prova. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh (leva alguns minutos). Uso:

    python tests/mutacoes_remocao_brain.py

Saída 0 = âncoras únicas, base verde e todas em GARANTIA; 1 = alguma
OUTRA_CHECAGEM, VIVA, TIMEOUT ou ERRO, ou âncora que não existe mais (ou
repete); 2 = base vermelha.
"""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _desfecho import GARANTIA, PASSA, executar, julgar, linha_resumo  # noqa: E402

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TC = "tests/test_completude_reinicio.py"
TCU = "tests/test_curadoria.py"
TT = "tests/test_tarefas_de_fundo.py"
TP = "tests/test_pipeline_caminhos.py"
TO = "tests/test_origem_apagada.py"
TS = "tests/test_sucessao_esquecimento.py"
TE = "tests/test_espelho_cupons.py"
TPA = "tests/test_post_apagado.py"
TMD = "tests/test_medicao_desempenho.py"
_DESCARTAR = ("async def _descartar(tarefa: asyncio.Task) -> None:\n    await _aguardar(tarefa)\n"
              "    copia = _resultado(tarefa)\n    if copia is not None:\n"
              "        await _apagar_mensagem(copia.id)")
_AUSENTE = 'log_ing.info(f"🧩 [AUSENTE_NO_CANAL] {nome} id={mid} — apagada ou inexistente")'

# (arquivo, trecho original, sabotagem, teste, marca da checagem migrada, garantia)
MUTACOES = [
    ("pipeline/completude.py",
     "' (anterior ao início da observação)' if anterior else ''",
     "' (anterior ao início da observação)' if not anterior else ''",
     TC, "-> log: observação contínua, posterior ao início da observação (", "recuperada: anterior à observação (era evento)"),
    ("pipeline/completude.py",
     "'' if restaurada else ' (contagem só deste processo)'",
     "'' if not restaurada else ' (contagem só deste processo)'",
     TC, "-> base criada neste processo (", "recuperada: base restaurada (era evento)"),
    ("pipeline/completude.py", _AUSENTE, "pass",
     TC, "-> AUSENTE uma vez (", "ausente: registrado (era evento)"),
    ("pipeline/completude.py", _AUSENTE, _AUSENTE + "; " + _AUSENTE,
     TC, "-> AUSENTE uma vez (", "ausente: UMA vez (era evento)"),
    ("pipeline/curadoria.py",
     "EventoRecuperado(m, via=VIA), is_edit=edicao)",
     "EventoRecuperado(m, via='RECUPERACAO'), is_edit=edicao)",
     TCU, ":: 18.reinjecao_com_via_curadoria ::", "aval reinjeta com via CURADORIA (era evento)"),
    ("pipeline/curadoria.py",
     'log_ded.info(f"✅ [CURADORIA_AVAL] {_nome(chat)} id={msg_id} cat={cat} "',
     'log_ded.info(f"✅ [CURADORIA_AVAL] {_nome(chat)} id={msg_id} cat=? "',
     TCU, ":: 18.aval ::", "aval: categoria registrada (era evento)"),
    ("pipeline/convergencia.py",
     "_remover(msg_id_dest, motivo),\n                                               context=contextvars.Context())",
     "_remover(msg_id_dest, motivo))",
     TT, ":: T05.remocao_da_fusao_sem_o_pedido ::", "remoção da fusão: contexto vazio"),
    ("pipeline/espelho_cupons.py",
     "_protegido(coro),\n                                               context=contextvars.Context())",
     "_protegido(coro))",
     TT, ":: T05.canal_de_cupons_sem_o_pedido ::", "canal de cupons: contexto vazio"),
    ("utils/marcacao.py",
     "_PONTUACAO_FIM_URL = '.,;)>]}!?'", "_PONTUACAO_FIM_URL = '.,;)>]}?'",
     TT, ":: T06.4.links_de ::", "ingestão: '!' final sai da URL"),
    ("main.py",
     "        await post_apagado.encerrar()\n", "        pass\n",
     TT, ":: T07.ordem_drain_conferencia_frente_m_espelho_http_telegram_banco ::", "desligamento: frente M antes dos recursos"),
    ("pipeline/reinjecao.py",
     "import contextvars\n", "import contextvars\n_X = contextvars.ContextVar('x')\n",
     TT, ":: T03.so_o_pedido_transitorio ::", "ContextVar nova obriga a reavaliar"),
    ("pipeline/orchestrator_fila.py",
     'log_sys.warning(f"⚠️ Fila cheia | id={event.message.id}")', "pass",
     TT, ":: T08.FILA_CHEIA.log_de_sempre ::", "fila cheia: o aviso de sempre (era evento)"),
    ("pipeline/orchestrator_fila.py",
     "    if g._encerrando:\n        return\n\n    if len(g._buf) >= _FILA_MAX:",
     "    if len(g._buf) >= _FILA_MAX:",
     TT, ":: T08.ENCERRANDO.nenhuma_task_nasce ::", "encerrando: nenhuma task nasce (era evento)"),
    ("pipeline/completude.py",
     "log_ing.debug(f\"🧩 [BURACO_FECHADO] {_nome(chat_id)} — chegou sozinho\")", "pass",
     TC, "-> [BURACO_FECHADO] uma vez, em debug (", "buraco que fecha sozinho: o log de sempre (era evento)"),
    ("pipeline/completude.py",
     "log_ing.error(f\"🧩 completude: recuperação abortada ({type(e).__name__})\",",
     "log_ing.warning(f\"🧩 completude: recuperação abortada ({type(e).__name__})\",",
     TC, "-> o log de erro de sempre, uma vez (", "rodada abortada: o erro de sempre (era evento)"),
    ("pipeline/convergencia.py",
     "if _EM_CURSO.get(m) is _t else None)", "if _EM_CURSO.get(m) is not _t else None)",
     TT, ":: T09.ao_terminar_sai_de_EM_CURSO ::", "remoção: a guarda do término (era evento)"),
    ("pipeline/convergencia.py",
     "    t.add_done_callback(lambda _t, m=msg_id_dest: _EM_CURSO.pop(m, None)\n"
     "                        if _EM_CURSO.get(m) is _t else None)\n",
     "    pass\n",
     TT, ":: T09.ao_terminar_sai_de_EM_CURSO ::", "remoção: nada preso no _EM_CURSO (era evento)"),
    ("pipeline/orchestrator_pipeline.py",
     "    if not is_edit:\n        try:\n            if not await deve_enviar_async(enr):",
     "    if is_edit:\n        try:\n            if not await deve_enviar_async(enr):",
     TP, ":: 01.DEDUP.para_no_ponto ::", "deduplicação só na mensagem nova (era evento)"),
    ("pipeline/origem_apagada.py",
     'log_out.error(f"❌ origem apagada {_nome(chat)} id={msg_id}: {e}",',
     'log_out.warning(f"❌ origem apagada {_nome(chat)} id={msg_id}: {e}",',
     TO, ":: 29.excecao_o_erro_de_sempre_uma_vez ::", "origem apagada: exceção com o erro de sempre (era evento)"),
    # return None quebra o desempacotamento no chamador: o id vira um ERRO a
    # mais no log. A garantia ("sem vínculo: nada logado como erro"; "vínculo
    # que muda: nada removido, nenhum erro") é a checagem da lista EXATA de
    # erros do laço — 29.excecao_o_erro_de_sempre_uma_vez.
    ("pipeline/origem_apagada.py",
     'return "sem_vinculo", None, None', "return None",
     TO, ":: 29.excecao_o_erro_de_sempre_uma_vez ::", "origem apagada: sem vínculo calado (era evento)"),
    ("pipeline/origem_apagada.py",
     '            log_out.warning(\n                f"⚠️ [ORIGEM_APAGADA] {_nome(chat)} id={msg_id} — vínculo "',
     '            log_out.info(\n                f"⚠️ [ORIGEM_APAGADA] {_nome(chat)} id={msg_id} — vínculo "',
     TO, ":: 29.mudou_o_aviso_de_sempre ::", "origem apagada: vínculo que não para, o aviso (era evento)"),
    ("pipeline/origem_apagada.py",
     'return "mudou", None, None', "return None",
     TO, ":: 29.excecao_o_erro_de_sempre_uma_vez ::", "origem apagada: vínculo que não para, nada removido (era evento)"),
    ("pipeline/sucessao.py",
     "if _EM_CURSO.get(d) is _t else None)", "if _EM_CURSO.get(d) is not _t else None)",
     TS, ":: 18.nada_preso ::", "sucessão: a guarda do término (era evento)"),
    ("pipeline/sucessao.py",
     'log_out.error(f"❌ sucessão post:{dest}: {e}", exc_info=True)',
     'log_out.warning(f"❌ sucessão post:{dest}: {e}", exc_info=True)',
     TS, ":: 18.o_erro_de_sempre_uma_vez ::", "sucessão: rodada que quebra, o erro de sempre (era evento)"),
    ("pipeline/sucessao.py",
     '        log_out.info(\n            f"👑 [SUCESSAO] post:{dest} — a chefe apagou, mas o ciclo do "',
     '        log_out.debug(\n            f"👑 [SUCESSAO] post:{dest} — a chefe apagou, mas o ciclo do "',
     TS, ":: 17.ciclo_fechado ::", "sucessão: ciclo fechado, o log de sempre (era evento)"),
    ("pipeline/sucessao.py",
     '            log_out.warning(\n                f"⚠️ [SUCESSAO] post:{dest} — busca de {_nome(chat)} "',
     '            log_out.info(\n                f"⚠️ [SUCESSAO] post:{dest} — busca de {_nome(chat)} "',
     TS, ":: 17.busca_falhou ::", "sucessão: busca que falhou, o aviso de sempre (era evento)"),
    ("pipeline/sucessao.py",
     '        log_out.info(\n            f"👑 [SUCESSAO] post:{dest} — a chefe apagou; {_nome(chat)} "',
     '        log_out.debug(\n            f"👑 [SUCESSAO] post:{dest} — a chefe apagou; {_nome(chat)} "',
     TS, ":: 17.assume ::", "sucessão: a sucessora assume, o log de sempre (era evento)"),
    ("pipeline/sucessao.py",
     "        _DE_NOVO.add(dest)\n", "        pass\n",
     TS, ":: 19.pedido_no_meio_uma_rodada_a_mais ::", "sucessão: pedido no meio pede outra rodada (era evento)"),
    ("pipeline/sucessao.py",
     "    t.add_done_callback(lambda _t, d=dest: _EM_CURSO.pop(d, None)\n"
     "                        if _EM_CURSO.get(d) is _t else None)\n",
     "    pass\n",
     TS, ":: 18.nada_preso ::", "sucessão: nada preso no _EM_CURSO (era evento)"),
    ("pipeline/post_apagado.py",
     "    return asyncio.get_running_loop().create_task(_laco(),\n"
     "                                                  context=contextvars.Context())\n",
     "    return None\n",
     TT, ":: T10.devolve_a_task_viva ::", "frente M: a conferência do destino nasce no boot (era evento)"),
    ("pipeline/completude.py", "    canal.vistos.update(faltam)\n", "    pass\n",
     TC, "-> o id foi marcado como visto antes da busca (", "completude: visto ANTES da busca (era evento)"),
    ("pipeline/completude.py", "while canal is not None and canal.pendentes:",
     "while canal is not None or canal.pendentes:",
     TC, "-> [BURACO_FECHADO] uma vez, em debug (", "completude: a rodada termina (era evento)"),
    ("pipeline/completude.py",
     'log_ing.debug(f"🧩 [SERVICO] {nome} id={mid} — mensagem de serviço, ignorada")', "pass",
     TC, "-> o [SERVICO] de sempre, uma vez (", "completude: mensagem de serviço, o log de sempre (era evento)"),
    ("pipeline/completude.py",
     "            log_ing.error(\n                f\"🧩 entrega da recuperada falhou",
     "            log_ing.warning(\n                f\"🧩 entrega da recuperada falhou",
     TC, "-> o erro de sempre, uma vez (", "completude: entrega que falha, o erro de sempre (era evento)"),
    ("pipeline/espelho_cupons.py",
     "    if tarefa is None:\n        return\n    _tarefa(_descartar(tarefa))",
     "    if tarefa is not None:\n        return\n    _tarefa(_descartar(tarefa))",
     TE, ":: 25.copia_saiu_e_foi_apagada ::", "cupons: principal falhou, abortar age (era evento)"),
    ("pipeline/espelho_cupons.py",
     "    if tarefa is None:\n        return\n    _tarefa(_descartar(tarefa))",
     "    if tarefa is None:\n        return\n    pass",
     TE, ":: 25.copia_saiu_e_foi_apagada ::", "cupons: abortar descarta a cópia (era evento)"),
    ("pipeline/espelho_cupons.py", _DESCARTAR, _DESCARTAR.replace("    await _aguardar(tarefa)\n", "    pass\n"),
     TE, ":: 25.pendente_espera_a_copia_e_apaga ::", "cupons: descartar espera a cópia sair (era evento)"),
    ("pipeline/espelho_cupons.py", _DESCARTAR, _DESCARTAR.replace("if copia is not None:", "if copia is None:"),
     TE, ":: 25.copia_saiu_e_foi_apagada ::", "cupons: descartar apaga a cópia que saiu (era evento)"),
    ("pipeline/espelho_cupons.py", _DESCARTAR,
     _DESCARTAR.replace("        await _apagar_mensagem(copia.id)", "        pass"),
     TE, ":: 25.copia_saiu_e_foi_apagada ::", "cupons: descartar chama o apagar (era evento)"),
    ("pipeline/espelho_cupons.py", "        await _io(lambda c: c.delete_messages(_canal, msg_id))",
     "        pass",
     TE, ":: 25.copia_saiu_e_foi_apagada ::", "cupons: apagar a mensagem apaga de fato (era evento)"),
    ("pipeline/espelho_cupons.py", "_cadeia.pop(m, None) if _cadeia.get(m) is t else None)",
     "_cadeia.pop(m, None) if _cadeia.get(m) is not t else None)",
     TE, ":: 25.fila_por_post_vazia_no_fim ::", "cupons: a fila por post não prende (era evento)"),
    ("pipeline/sucessao.py",
     "import asyncio\n",
     "import asyncio\ndef _novo():\n    asyncio.ensure_future(asyncio.sleep(0))\n",
     TT, ":: T02.inventario_exato ::", "ponto novo de agendamento quebra o inventário"),
    # ── C1: o mesmo ponto novo, por outro nome (escapava até 3bc8ff50)
    ("pipeline/sucessao.py", "import asyncio\n",
     "import asyncio\nimport asyncio as _aio\ndef _novo():\n    _aio.ensure_future(asyncio.sleep(0))\n",
     TT, ":: T02.inventario_exato ::", "ponto novo por alias de módulo (import asyncio as)"),
    ("pipeline/sucessao.py", "import asyncio\n",
     "import asyncio\nfrom asyncio import ensure_future as _ef\ndef _novo():\n    _ef(asyncio.sleep(0))\n",
     TT, ":: T02.inventario_exato ::", "ponto novo por nome renomeado (from asyncio import as)"),
    ("pipeline/sucessao.py", "import asyncio\n",
     "import asyncio\nimport asyncio.tasks as _tk\ndef _novo():\n    _tk.ensure_future(asyncio.sleep(0))\n",
     TT, ":: T02.inventario_exato ::", "ponto novo por submódulo do asyncio"),
    ("pipeline/sucessao.py", "import asyncio\n",
     "import asyncio\nimport threading as _th\ndef _novo():\n    _th.Thread(target=print)\n",
     TT, ":: T02.inventario_exato ::", "thread nova por alias do threading"),
    ("pipeline/sucessao.py", "import asyncio\n",
     "import asyncio\nfrom threading import Thread as _T\ndef _novo():\n    _T(target=print)\n",
     TT, ":: T02.inventario_exato ::", "thread nova por nome renomeado (from threading import as)"),
    ("pipeline/sucessao.py", "import asyncio\n",
     "import asyncio\ndef _novo():\n    _ef = asyncio.ensure_future\n    _ef(asyncio.sleep(0))\n",
     TT, ":: T02.inventario_exato ::", "ponto novo por atribuição (_ef = asyncio.ensure_future)"),
    ("pipeline/sucessao.py", "import asyncio\n",
     "import asyncio\ndef _novo():\n    __import__(\"asyncio\").ensure_future(asyncio.sleep(0))\n",
     TT, ":: T02.inventario_exato ::", "ponto novo por __import__"),
    ("main.py", "            db_limpar()\n",
     "            import asyncio as _aio\n            await _aio.to_thread(db_limpar)\n",
     TT, ":: T02.inventario_exato ::", "a varredura do health numa thread, por alias local"),
    # ── MR-A: o que só um TIMEOUT detectava vira falha explícita em segundos.
    # As 6 da medição da !28 (reproduzidas pela regra 11: 3/3 timeout de
    # 600 s, controle 3/3 verde) e a lacuna nova do log do Worker.
    ("pipeline/orchestrator_fila.py", "    tarefa.add_done_callback(g._buf.discard)\n", "",
     TMD, ":: 12.fila_esvazia ::", "fila132: a task terminada sai de g._buf"),
    ("pipeline/post_apagado.py",
     "    for t in pendentes:\n        t.cancel()\n",
     "    for t in pendentes:\n        pass\n",
     TPA, ":: 15.encerrar_termina_no_prazo ::", "pa515: encerrar cancela o que sobrou"),
    ("pipeline/sucessao.py", "            _DE_NOVO.discard(dest)\n", "",
     TS, "AssertionError: rodadas_sem_fim:", "suc90: a rodada consome o pedido"),
    ("pipeline/sucessao.py", "if dest not in _DE_NOVO or g._encerrando:",
     "if dest in _DE_NOVO or g._encerrando:",
     TS, "AssertionError: rodadas_sem_fim:", "suc92a: sem pedido novo a rodada sai"),
    ("pipeline/sucessao.py", "if dest not in _DE_NOVO or g._encerrando:",
     "if dest not in _DE_NOVO and g._encerrando:",
     TS, "AssertionError: rodadas_sem_fim:", "suc92b: or (não and) no fim da rodada"),
    ("pipeline/sucessao.py", "if dest not in _DE_NOVO or g._encerrando:",
     "if not (dest not in _DE_NOVO or g._encerrando):",
     TS, "AssertionError: rodadas_sem_fim:", "suc92c: if negado no fim da rodada"),
    ("pipeline/orchestrator_fila.py", 'log_sys.error(f"❌ Worker: {e}", exc_info=True)', "pass",
     TT, ":: T11.falha_vira_log_do_worker_com_traceback ::", "Worker: a falha do evento vira log"),
    ("pipeline/orchestrator_fila.py", 'log_sys.error(f"❌ Worker: {e}", exc_info=True)',
     'log_sys.error(f"❌ Worker: {e}", exc_info=False)',
     TT, ":: T11.falha_vira_log_do_worker_com_traceback ::", "Worker: o log leva o traceback"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def _roda(tmp: str, teste: str, env: dict):
    return executar(teste, tmp, env, 900)


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_brain_") as tmp:
        _copiar(tmp)
        for arquivo, original, _, _, _, garantia in MUTACOES:
            n = open(os.path.join(tmp, arquivo), encoding="utf-8").read().count(original)
            if n != 1:
                print(f"ÂNCORA?  {garantia} — o trecho aparece {n}x em {arquivo}")
                return 1
        print(f"ÂNCORAS  {len(MUTACOES)}/{len(MUTACOES)} únicas")
        for teste in sorted({m[3] for m in MUTACOES}):
            e = _roda(tmp, teste, env)
            if e.desfecho != PASSA:
                print(f"BASE VERMELHA ({e.desfecho}) em {teste} — mutações não rodam: {e.resumo}")
                return 2
            print(f"BASE VERDE  {teste}  {e.resumo}")
        print()
        for arquivo, original, sabotagem, teste, marca, garantia in MUTACOES:
            caminho = os.path.join(tmp, arquivo)
            fonte = open(caminho, encoding="utf-8").read()
            open(caminho, "w", encoding="utf-8").write(fonte.replace(original, sabotagem))
            try:
                e = _roda(tmp, teste, env)
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
            rotulo, prova = julgar([e], [marca])
            contagem[rotulo] = contagem.get(rotulo, 0) + 1
            print(f"{rotulo:14s}  {garantia:48s} rc={e.rc} {e.duracao_s:.1f}s")
            print(f"                {(prova or [e.motivo or e.resumo])[0][:120]}")
    print("\n" + linha_resumo(contagem, len(MUTACOES)))
    return 0 if contagem.get(GARANTIA, 0) == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
