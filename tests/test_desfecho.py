"""
O CRITÉRIO DOS EXECUTORES DE MUTAÇÃO (tests/_desfecho.py).

Toda medição de mutação da casa decide "morreu?" por este critério; se ele
estiver errado, o relatório mente. A primeira versão do executor da
medição da !28 contava TIMEOUT como morte — e 4 garantias da sucessão só
"morriam" por travamento de 600 s.

  D01  classificar: só código 1 COM o resumo do runner e FALHAS > 0 é
       FALHA (detecção); rc None é TIMEOUT; 0 é PASSA; o resto é ERRO
       (inclusive código 1 sem resumo, ou com FALHAS: 0)
  D02  executar, de verdade: falha explícita → FALHA; import quebrado →
       ERRO; travamento → TIMEOUT no prazo, com o GRUPO de processos morto
       (o neto também — nada fica rodando depois)
  D03  agregar: FALHA em qualquer arquivo vence; senão TIMEOUT; senão ERRO
"""
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _desfecho import ERRO, FALHA, PASSA, TIMEOUT, Execucao, agregar, classificar, executar  # noqa: E402
from _harness_e5 import rodar  # noqa: E402

_RES = "TESTES: {v}/{n} verdes | ASSERCOES: 9 | FALHAS: {f}"


def test_d01_classificar(r):
    casos = [
        (None, "", TIMEOUT),
        (0, _RES.format(v=3, n=3, f=0), PASSA),
        (0, "", PASSA),
        (1, "x\n" + _RES.format(v=2, n=3, f=1) + "\n", FALHA),
        (1, _RES.format(v=3, n=3, f=0), ERRO),
        (1, "Traceback (most recent call last):\nImportError: x", ERRO),
        (2, _RES.format(v=2, n=3, f=1), ERRO),
        (-9, "", ERRO),
        (1, "  " + _RES.format(v=2, n=3, f=1) + " e mais", ERRO),
    ]
    for rc, saida, esperado in casos:
        r.check(classificar(rc, saida) == esperado, f"D01.rc={rc}:{saida[:24]!r}",
                f"{classificar(rc, saida)} x {esperado}")


def test_d02_executar_de_verdade(r):
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    with tempfile.TemporaryDirectory(prefix="desfecho_") as tmp:
        marca = os.path.join(tmp, "neto_vivo")
        scripts = {
            "falha.py": f"print({_RES.format(v=0, n=1, f=1)!r}); raise SystemExit(1)",
            "passa.py": f"print({_RES.format(v=1, n=1, f=0)!r})",
            "quebra.py": "import modulo_que_nao_existe_x",
            "neto.py": f"import time\ntime.sleep(4)\nopen({marca!r}, 'w').write('x')",
            "trava.py": (
                "import subprocess, sys, time\n"
                "subprocess.Popen([sys.executable, 'neto.py'])\n"
                "time.sleep(60)"),
        }
        for nome, corpo in scripts.items():
            with open(os.path.join(tmp, nome), "w", encoding="utf-8") as f:
                f.write(corpo + "\n")
        for nome, esperado in (("falha.py", FALHA), ("passa.py", PASSA), ("quebra.py", ERRO)):
            e = executar(nome, tmp, env, 60)
            r.check(e.desfecho == esperado, f"D02.{nome}", repr(e))
        t0 = time.monotonic()
        e = executar("trava.py", tmp, env, 1.5)
        dur = time.monotonic() - t0
        r.check(e.desfecho == TIMEOUT and e.rc is None, "D02.trava_vira_timeout", repr(e))
        r.check(dur < 10, "D02.timeout_no_prazo", f"{dur:.1f}s")
        time.sleep(4.5)                     # o neto escreveria a marca aos 4 s
        r.check(not os.path.exists(marca), "D02.grupo_de_processos_morto")


def test_d03_agregar(r):
    def ex(d):
        return Execucao("t", d, 0, "", 0.0)
    r.check(agregar([]) == PASSA, "D03.vazio_passa")
    r.check(agregar([ex(PASSA), ex(PASSA)]) == PASSA, "D03.todos_passam")
    r.check(agregar([ex(TIMEOUT), ex(FALHA)]) == FALHA, "D03.falha_vence_timeout")
    r.check(agregar([ex(ERRO), ex(TIMEOUT)]) == TIMEOUT, "D03.timeout_vence_erro")
    r.check(agregar([ex(PASSA), ex(ERRO)]) == ERRO, "D03.erro_nao_e_passa")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CRITÉRIO DOS EXECUTORES DE MUTAÇÃO"))
