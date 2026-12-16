"""
A RETOMADA DA MEDIÇÃO DIFERENCIAL (tests/diferencial_remocao_brain.py) não
mistura medições.

O checkpoint (o JSON de saída) só é retomado se a assinatura for a mesma: o
commit exato da árvore medida, a árvore limpa, o conteúdo de tudo que a
medição copia (inclusive arquivos ignorados pelo git), o executor, o
critério e os parâmetros. Revisão independente da MR-A: a primeira versão
assinava o CAMINHO da árvore, não o conteúdo — mudar um arquivo na mesma
pasta e retomar misturava duas árvores numa medição só.

Cenário: um repositório git mínimo (um módulo, um teste de eventos, um
importador), o executor REAL (cópia, para poder mexer no critério):

  R01  a medição roda do zero e termina: um início, nenhuma retomada,
       `terminou`, commit e componentes em claro
  R02  rodar de novo, a mesma árvore: aceita, nada é medido de novo e a
       saída fica byte a byte intacta
  R03  checkpoint interrompido (um ponto a menos, não concluído), mesma
       árvore: retoma, mede SÓ o ponto que falta, preserva o já medido
  R04  arquivo modificado na mesma pasta (árvore suja): recusa, inclusive
       do zero
  R05  modificação commitada (outro commit, outro conteúdo): recusa
  R06  commit vazio (outro commit, mesmo conteúdo): recusa
  R07  arquivo ignorado pelo git modificado (árvore "limpa"): recusa
  R08  outro parâmetro: recusa
  R09  outro critério (_desfecho.py): recusa
  Em toda recusa: código 3 ou 4, a mensagem diz por quê, e o checkpoint
  fica byte a byte intacto. No fim, a árvore restaurada volta a ser aceita.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import rodar  # noqa: E402

TESTS = os.path.dirname(os.path.abspath(__file__))
MOD = "pipeline/esquecimento.py"
FONTE = '''def dobro(x):
    if x > 0:
        return x * 2
    return 0
'''
TESTE = '''import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from _harness_e5 import rodar
from pipeline import esquecimento
def test_dobro(r):
    r.check(esquecimento.dobro(3) == 6, "dobro.positivo")
    r.check(esquecimento.dobro(-1) == 0, "dobro.negativo")
if __name__ == "__main__":
    sys.exit(rodar(globals(), "t"))
'''


def _git(repo, *a):
    return subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@t",
                           "-c", "commit.gpgsign=false", *a],
                          capture_output=True, text=True, check=True).stdout.strip()


def _escrever(caminho, texto):
    os.makedirs(os.path.dirname(caminho), exist_ok=True)
    with open(caminho, "w", encoding="utf-8") as f:
        f.write(texto)


def _montar(base):
    repo, exe = os.path.join(base, "repo"), os.path.join(base, "exec")
    _escrever(os.path.join(repo, MOD), FONTE)
    _escrever(os.path.join(repo, "pipeline", "__init__.py"), "")
    _escrever(os.path.join(repo, "tests", "test_eventos_exclusao.py"), TESTE)
    _escrever(os.path.join(repo, "tests", "test_cobre_esquecimento.py"), TESTE)
    shutil.copy(os.path.join(TESTS, "_harness_e5.py"), os.path.join(repo, "tests", "_harness_e5.py"))
    _escrever(os.path.join(repo, ".gitignore"), "*.log\n__pycache__/\n")
    _escrever(os.path.join(repo, "notas.log"), "ignorado\n")
    _git(repo, "init", "-q")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "base")
    os.makedirs(exe)
    for f in ("diferencial_remocao_brain.py", "_desfecho.py"):
        shutil.copy(os.path.join(TESTS, f), os.path.join(exe, f))
    return repo, exe


def _medir(repo, exe, saida, **extra):
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", MODULOS=MOD, MAX_POR_MODULO="2",
               TEMPO_MAX="60", PARTE="", RESTANTES="")
    env.update(extra)
    p = subprocess.run([sys.executable, os.path.join(exe, "diferencial_remocao_brain.py"), repo, saida],
                       capture_output=True, text=True, env=env, timeout=300)
    return p.returncode, p.stdout + p.stderr


def _ler(saida):
    with open(saida, "rb") as f:
        return f.read()


def test_r_retomada(r):
    base = tempfile.mkdtemp(prefix="retomada_")
    try:
        repo, exe = _montar(base)
        saida = os.path.join(base, "medicao.json")
        # R01 — do zero, até o fim
        rc, log = _medir(repo, exe, saida)
        d = json.loads(_ler(saida))
        reg = d["modulos"][MOD]["registros"]
        r.check(rc == 0 and d.get("terminou") and len(d["inicios"]) == 1 and d["retomadas"] == 0
                and d["modulos"][MOD]["concluido"] and len(reg) == 2,
                "R.do_zero_ate_o_fim", f"rc={rc} {log[-300:]}")
        r.check(d["componentes"]["arvore_sha"] == _git(repo, "rev-parse", "HEAD")
                and d["componentes"]["arvore_limpa"] is True, "R.commit_e_limpeza_em_claro")
        # R02 — mesma árvore, de novo: aceita, nada medido, saída intacta
        antes = _ler(saida)
        rc, log = _medir(repo, exe, saida)
        r.check(rc == 0 and "alvo=" not in log, "R.mesma_arvore_aceita", f"rc={rc} {log[-300:]}")
        r.check(_ler(saida) == antes, "R.nada_a_medir_saida_intacta")
        # R03 — checkpoint interrompido: retoma só o que falta, preserva o medido
        d = json.loads(_ler(saida))
        alvos = sorted(d["modulos"][MOD]["registros"], key=int)
        del d["modulos"][MOD]["registros"][alvos[1]]
        d["modulos"][MOD]["registros"][alvos[0]]["marca_do_teste"] = "já medido"
        d["modulos"][MOD]["concluido"] = False
        d.pop("terminou")
        with open(saida, "w", encoding="utf-8") as f:
            json.dump(d, f)
        rc, log = _medir(repo, exe, saida)
        d = json.loads(_ler(saida))
        reg = d["modulos"][MOD]["registros"]
        r.check(rc == 0 and log.count("alvo=") == 1 and f"alvo={alvos[1]} " in log,
                "R.retomada_mede_so_o_que_falta", f"rc={rc} {log[-300:]}")
        r.check(reg.get(alvos[0], {}).get("marca_do_teste") == "já medido" and alvos[1] in reg
                and d["modulos"][MOD]["concluido"] and d.get("terminou") and d["retomadas"] == 1
                and len(d["inicios"]) == 2, "R.retomada_preserva_o_medido",
                f"{sorted(reg)} retomadas={d['retomadas']} inicios={d['inicios']}")
        guardado = _ler(saida)

        def recusa(nome, codigos, **extra):
            rc, log = _medir(repo, exe, saida, **extra)
            r.check(rc in codigos and "ABORTA" in log, f"R.{nome}", f"rc={rc} {log[-300:]}")
            r.check(_ler(saida) == guardado, f"R.{nome}.checkpoint_intacto")

        # R04 — arquivo modificado na mesma pasta (suja): recusa; do zero também
        caminho = os.path.join(repo, MOD)
        _escrever(caminho, FONTE.replace("x * 2", "x + x"))
        recusa("sujo_rejeitado", (4,))
        rc, log = _medir(repo, exe, os.path.join(base, "nova.json"))
        r.check(rc == 4 and not os.path.exists(os.path.join(base, "nova.json")),
                "R.sujo_nem_comeca", f"rc={rc}")
        # R05 — a mudança commitada: outro commit, outro conteúdo
        _git(repo, "commit", "-q", "-am", "muda")
        recusa("commit_novo_rejeitado", (3,))
        _git(repo, "reset", "-q", "--hard", "HEAD~1")
        # R06 — commit vazio: outro commit, mesmo conteúdo
        _git(repo, "commit", "-q", "--allow-empty", "-m", "vazio")
        recusa("commit_vazio_rejeitado", (3,))
        _git(repo, "reset", "-q", "--hard", "HEAD~1")
        # R07 — arquivo ignorado pelo git: status limpo, conteúdo outro
        _escrever(os.path.join(repo, "notas.log"), "mudou\n")
        recusa("arquivo_ignorado_mudou_rejeitado", (3,))
        _escrever(os.path.join(repo, "notas.log"), "ignorado\n")
        # R08 — outro parâmetro
        recusa("parametro_mudou_rejeitado", (3,), TEMPO_MAX="61")
        # R09 — outro critério
        crit = os.path.join(exe, "_desfecho.py")
        original = _ler(crit)
        with open(crit, "ab") as f:
            f.write(b"\n# outro\n")
        recusa("criterio_mudou_rejeitado", (3,))
        with open(crit, "wb") as f:
            f.write(original)
        # restaurado: aceito de novo
        rc, log = _medir(repo, exe, saida)
        r.check(rc == 0 and "alvo=" not in log, "R.restaurado_volta_a_ser_aceito", f"rc={rc} {log[-300:]}")
    finally:
        shutil.rmtree(base, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(rodar(globals(), "RETOMADA DA MEDIÇÃO DIFERENCIAL"))
