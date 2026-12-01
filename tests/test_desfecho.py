"""
O CRITÉRIO DOS EXECUTORES DE MUTAÇÃO (tests/_desfecho.py).

Toda medição de mutação da casa decide "morreu?" por este critério; se ele
estiver errado, o relatório mente. A primeira versão do executor da
medição da !28 contava TIMEOUT como morte — e 4 garantias da sucessão só
"morriam" por travamento de 600 s. A segunda aceitava código 0 SEM resumo
como PASSA e um conjunto vazio de execuções como PASSA (revisão
independente da MR-A).

  D01  diagnosticar: só há PASSA e FALHA com evidência completa (UM resumo
       do runner, no começo da linha, com teste rodado e coerente com o
       código de saída; FALHA ainda com a lista de falhas). Estouro é
       TIMEOUT; o resto é ERRO
  D02  executar, de verdade: falha explícita → FALHA; import quebrado,
       arquivo sem runner, arquivo ou interpretador ausente → ERRO (sem
       exceção); travamento → TIMEOUT no prazo, com o GRUPO de processos
       morto (o neto também — nada fica rodando depois)
  D03  agregar: FALHA em qualquer arquivo vence; senão TIMEOUT; senão ERRO;
       nenhuma execução é ERRO
"""
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _desfecho import (ERRO, FALHA, PASSA, TIMEOUT, Execucao, agregar,  # noqa: E402
                       diagnosticar, executar)
from _harness_e5 import rodar  # noqa: E402

_RES = "TESTES: {v}/{n} verdes | ASSERCOES: 9 | FALHAS: {f}"
_LISTA = "\n" + "-" * 66 + "\n   > test_x :: x.y — z\n"


def _falhou(v, n, f):
    return "  FALHOU  test_x\n" + _RES.format(v=v, n=n, f=f) + _LISTA


# (nome, rc, saída, estourou, esperado)
CASOS = [
    ("passa_com_resumo", 0, _RES.format(v=3, n=3, f=0) + "\n", False, PASSA),
    ("falha_com_resumo_e_lista", 1, "x\n" + _falhou(2, 3, 1), False, FALHA),
    ("estouro_e_timeout", None, _RES.format(v=3, n=3, f=0), True, TIMEOUT),
    ("estouro_com_falha_impressa_e_timeout", None, _falhou(2, 3, 1), True, TIMEOUT),
    ("nao_executou", None, "", False, ERRO),
    ("codigo0_sem_resumo", 0, "tudo certo\n", False, ERRO),
    ("codigo0_saida_vazia", 0, "", False, ERRO),
    ("nenhum_teste_rodou", 0, _RES.format(v=0, n=0, f=0), False, ERRO),
    ("codigo0_nem_todos_verdes", 0, _RES.format(v=2, n=3, f=0), False, ERRO),
    ("codigo0_com_falhas", 0, _RES.format(v=3, n=3, f=1), False, ERRO),
    ("resumo_incoerente", 0, _RES.format(v=4, n=3, f=0), False, ERRO),
    ("dois_resumos_verdes", 0, _RES.format(v=1, n=1, f=0) + "\n" + _RES.format(v=1, n=1, f=0), False, ERRO),
    ("dois_resumos_falha_e_passa", 1, _falhou(0, 1, 1) + _RES.format(v=1, n=1, f=0), False, ERRO),
    ("resumo_no_meio_da_linha", 0, "log: " + _RES.format(v=1, n=1, f=0), False, ERRO),
    ("codigo1_sem_resumo", 1, "Traceback (most recent call last):\nImportError: x", False, ERRO),
    ("codigo1_resumo_sem_falhas", 1, _RES.format(v=2, n=3, f=0) + _LISTA, False, ERRO),
    ("codigo1_todos_verdes", 1, _RES.format(v=3, n=3, f=2) + _LISTA, False, ERRO),
    ("codigo1_sem_lista_de_falhas", 1, _RES.format(v=2, n=3, f=1), False, ERRO),
    ("codigo1_nenhum_teste", 1, _RES.format(v=0, n=0, f=1) + _LISTA, False, ERRO),
    ("codigo2_com_falha", 2, _falhou(2, 3, 1), False, ERRO),
    ("sinal", -9, "", False, ERRO),
]


def test_d01_diagnosticar(r):
    for nome, rc, saida, estourou, esperado in CASOS:
        d, motivo = diagnosticar(rc, saida, estourou)
        r.check(d == esperado, f"D01.{nome}", f"{d} ({motivo}) x {esperado}")
        r.check(d in (PASSA, FALHA, TIMEOUT) or motivo, f"D01m.{nome}")


def test_d02_executar_de_verdade(r):
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    with tempfile.TemporaryDirectory(prefix="desfecho_") as tmp:
        marca = os.path.join(tmp, "neto_vivo")
        scripts = {
            "falha.py": f"print({_falhou(0, 1, 1)!r}); raise SystemExit(1)",
            "passa.py": f"print({_RES.format(v=1, n=1, f=0)!r})",
            "quebra.py": "import modulo_que_nao_existe_x",
            "sem_runner.py": "print('3 testes passaram.')",
            "neto.py": f"import time\ntime.sleep(4)\nopen({marca!r}, 'w').write('x')",
            "trava.py": (
                "import subprocess, sys, time\n"
                "subprocess.Popen([sys.executable, 'neto.py'])\n"
                "time.sleep(60)"),
        }
        for nome, corpo in scripts.items():
            with open(os.path.join(tmp, nome), "w", encoding="utf-8") as f:
                f.write(corpo + "\n")
        for nome, esperado in (("falha.py", FALHA), ("passa.py", PASSA), ("quebra.py", ERRO),
                               ("sem_runner.py", ERRO), ("nao_existe.py", ERRO)):
            e = executar(nome, tmp, env, 60)
            r.check(e.desfecho == esperado, f"D02.{nome}", repr(e))
        try:
            e = executar("passa.py", tmp, env, 60, python=os.path.join(tmp, "sem_python"))
            desfecho = e.desfecho
        except Exception as ex:             # noqa: BLE001
            desfecho = f"exceção {type(ex).__name__}"
        r.check(desfecho == ERRO, "D02.interpretador_ausente_e_erro", str(desfecho))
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
    r.check(agregar([]) == ERRO, "D03.vazio_e_erro", agregar([]))
    r.check(agregar([ex(PASSA), ex(PASSA)]) == PASSA, "D03.todos_passam")
    r.check(agregar([ex(TIMEOUT), ex(FALHA)]) == FALHA, "D03.falha_vence_timeout")
    r.check(agregar([ex(ERRO), ex(TIMEOUT)]) == TIMEOUT, "D03.timeout_vence_erro")
    r.check(agregar([ex(PASSA), ex(ERRO)]) == ERRO, "D03.erro_nao_e_passa")
    r.check(agregar([ex(PASSA), ex("?")]) == ERRO, "D03.desconhecido_nao_e_passa")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CRITÉRIO DOS EXECUTORES DE MUTAÇÃO"))
