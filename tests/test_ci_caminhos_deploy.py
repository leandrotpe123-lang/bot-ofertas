"""
CI — O QUE VAI PARA A PRODUÇÃO (deploy só quando a produção muda).

O job `deploy` do .gitlab-ci.yml só nasce quando o push na main muda algum
caminho da lista `.caminhos.producao` (rules:changes). O resto — testes,
documentação, governança — está em `.caminhos.fora_da_producao` e não
reinicia o worker. O risco desse corte é um arquivo de produção ficar fora
da lista: o commit iria para a main e não para a Railway. Este arquivo
fecha esse risco:

  C01  as duas listas são lidas do próprio .gitlab-ci.yml (formato estrito:
       se o bloco mudar de forma, o teste quebra em vez de passar em branco);
       sem repetição; só os curingas "*" e "/**/"
  C02  o deploy tem UMA regra: push na main + changes: *producao +
       on_success — nada de deploy sem a lista, nada de regra extra
  C03  todo arquivo rastreado pelo git cai em EXATAMENTE uma lista: arquivo
       novo sem classificação quebra o CI do MR (a dúvida vira vermelho,
       nunca deploy esquecido)
  C04  o sentido da classificação: todo .py fora de tests/ e testes_ml/ é
       produção (são os módulos que o worker importa), e também as
       dependências, o Procfile, a configuração da Railway e os arquivos de
       versão do Python, mesmo os que ainda não existem; tests/, docs/ e a
       governança ficam fora; diretório novo na raiz não tem classe
  C05  o casamento de padrões é o do GitLab: File.fnmatch do Ruby com
       FNM_PATHNAME | FNM_DOTMATCH | FNM_EXTGLOB
       (lib/gitlab/ci/build/rules/rule/clause/changes.rb). Os casos abaixo
       foram conferidos contra o próprio Ruby.

Precisa do git (como tests/test_heartbeat_sessao.py): sem `git ls-files`
não há como provar a cobertura, e o teste falha dizendo isso.
"""
import os
import re
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, rodar  # noqa: E402

CI = os.path.join(RAIZ, ".gitlab-ci.yml")
_SE_PUSH_MAIN = 'if: $CI_PIPELINE_SOURCE == "push" && $CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH'


# ─────────────────────────────────────────────────────────────────
# Leitura estrita do .gitlab-ci.yml (sem PyYAML: a suíte é stdlib)
# ─────────────────────────────────────────────────────────────────
def _linhas():
    with open(CI, encoding="utf-8") as f:
        return f.read().splitlines()


def _bloco(nome):
    """As linhas do bloco de topo `nome:` até a próxima chave de topo."""
    linhas = _linhas()
    try:
        ini = linhas.index(f"{nome}:")
    except ValueError:
        raise AssertionError(f"bloco de topo {nome!r} ausente no .gitlab-ci.yml")
    fim = len(linhas)
    for i in range(ini + 1, len(linhas)):
        l = linhas[i]
        if l and not l[0].isspace() and not l.startswith("#"):
            fim = i
            break
    return linhas[ini + 1:fim]


def listas():
    """{"producao": [...], "fora_da_producao": [...]} lidas do bloco
    `.caminhos`. Qualquer linha fora do formato esperado é erro."""
    atual, saida = None, {}
    cabecalhos = {"  producao: &producao": "producao",
                  "  fora_da_producao:": "fora_da_producao"}
    for l in _bloco(".caminhos"):
        if not l.strip() or l.lstrip().startswith("#"):
            continue
        if l in cabecalhos:
            atual = cabecalhos[l]
            if atual in saida:
                raise AssertionError(f"lista {atual} aparece duas vezes")
            saida[atual] = []
            continue
        m = re.fullmatch(r'    - "([^"]+)"', l)
        if not m or atual is None:
            raise AssertionError(f"linha fora do formato em .caminhos: {l!r}")
        saida[atual].append(m.group(1))
    if set(saida) != {"producao", "fora_da_producao"}:
        raise AssertionError(f"listas encontradas: {sorted(saida)}")
    return saida


def regras_do_deploy():
    """As regras do job deploy, cada uma como lista de linhas (sem o '- ')."""
    bloco = _bloco("deploy")
    try:
        ini = bloco.index("  rules:")
    except ValueError:
        raise AssertionError("deploy sem rules:")
    regras = []
    for l in bloco[ini + 1:]:
        if not l.strip() or l.lstrip().startswith("#"):
            continue
        if not l.startswith("    "):
            break                                   # fim do rules:
        if l.startswith("    - "):
            regras.append([l[6:].strip()])
        elif l.startswith("      ") and regras:
            regras[-1].append(l.strip())
        else:
            raise AssertionError(f"linha fora do formato em deploy.rules: {l!r}")
    return regras


# ─────────────────────────────────────────────────────────────────
# Casamento igual ao do GitLab (File.fnmatch, FNM_PATHNAME|FNM_DOTMATCH)
# ─────────────────────────────────────────────────────────────────
_PROIBIDOS = set("?[]{}\\!")


def padrao_valido(p):
    """Só "*" dentro de um nome e "**" como diretório inteiro no meio do
    caminho ("dir/**/x"). Outros curingas teriam semântica do Ruby que este
    teste não reproduz — por isso ficam proibidos na lista."""
    if not p or p.startswith("/") or p.endswith("/") or _PROIBIDOS & set(p):
        return False
    partes = p.split("/")
    for i, s in enumerate(partes):
        if "**" in s and (s != "**" or i == len(partes) - 1):
            return False
    return True


def _regex(p):
    partes = p.split("/")
    rx = ""
    for i, s in enumerate(partes):
        if s == "**":
            rx += "(?:[^/]+/)*"                    # zero ou mais diretórios
            continue
        rx += "[^/]*".join(re.escape(t) for t in s.split("*"))
        if i < len(partes) - 1:
            rx += "/"
    return re.compile(rx + r"\Z")


def casa(padrao, caminho):
    if not padrao_valido(padrao):
        raise AssertionError(f"padrão fora do subconjunto suportado: {padrao!r}")
    return _regex(padrao).match(caminho) is not None


def classe(caminho, lst):
    em_p = any(casa(p, caminho) for p in lst["producao"])
    em_f = any(casa(p, caminho) for p in lst["fora_da_producao"])
    if em_p and em_f:
        return "as_duas"
    return "producao" if em_p else "fora_da_producao" if em_f else "sem_classe"


def rastreados():
    try:
        saida = subprocess.run(["git", "ls-files", "-z"], cwd=RAIZ, capture_output=True,
                               check=True, timeout=60).stdout
    except (OSError, subprocess.SubprocessError) as e:
        raise AssertionError(f"sem `git ls-files` não há como provar a cobertura: {e}")
    arquivos = [a for a in saida.decode("utf-8").split("\0") if a]
    if len(arquivos) < 100:
        raise AssertionError(f"git ls-files devolveu só {len(arquivos)} arquivos")
    return arquivos


# ─────────────────────────────────────────────────────────────────
# Testes
# ─────────────────────────────────────────────────────────────────
def test_c01_listas_lidas_do_ci(r):
    lst = listas()
    for nome, itens in lst.items():
        r.check(len(itens) > 0, f"C01.{nome}_nao_vazia")
        r.check(len(itens) == len(set(itens)), f"C01.{nome}_sem_repeticao", str(itens))
        ruins = [p for p in itens if not padrao_valido(p)]
        r.check(ruins == [], f"C01.{nome}_so_curingas_suportados", str(ruins))
    comuns = set(lst["producao"]) & set(lst["fora_da_producao"])
    r.check(not comuns, "C01.nenhum_padrao_nas_duas", str(comuns))


def test_c02_deploy_tem_uma_regra_com_a_lista(r):
    regras = regras_do_deploy()
    r.check(len(regras) == 1, "C02.uma_regra_so", str(regras))
    r.check(bool(regras) and regras[0] == [_SE_PUSH_MAIN, "changes: *producao",
                                           "when: on_success"],
            "C02.push_main_changes_producao_on_success", str(regras[:1]))
    texto = "\n".join(_linhas())
    r.check(texto.count("&producao") == 1 and texto.count("*producao") == 1,
            "C02.ancora_definida_e_usada_uma_vez")
    r.check("needs: [testes]" in "\n".join(_bloco("deploy")), "C02.deploy_depois_do_testes")


def test_c03_todo_arquivo_rastreado_em_uma_lista(r):
    lst = listas()
    sem, duas = [], []
    for a in rastreados():
        c = classe(a, lst)
        if c == "sem_classe":
            sem.append(a)
        elif c == "as_duas":
            duas.append(a)
    r.check(sem == [], "C03.nenhum_arquivo_sem_classe",
            f"classifique em .caminhos do .gitlab-ci.yml: {sem[:20]}")
    r.check(duas == [], "C03.nenhum_arquivo_nas_duas", str(duas[:20]))


def test_c04_sentido_da_classificacao(r):
    lst = listas()
    arquivos = rastreados()
    py_prod = [a for a in arquivos if a.endswith(".py")
               and not a.startswith(("tests/", "testes_ml/"))]
    r.check(len(py_prod) >= 100, "C04.modulos_de_producao_contados", str(len(py_prod)))
    fora = [a for a in py_prod if classe(a, lst) != "producao"]
    r.check(fora == [], "C04.todo_py_fora_dos_testes_e_producao", str(fora[:20]))
    for nome in ("main.py", "config.py", "requirements.txt", "Procfile", "railway.toml",
                 ".gitignore", "pipeline/publicacao.py", "plataformas/mercadolivre/lista_propria.py",
                 "diagnostico/sonda_entrega.py", "web/redirect.py",
                 # ainda não existem, mas decidem a build da Railway se aparecerem
                 ".python-version", "runtime.txt", ".tool-versions", "mise.toml",
                 "pyproject.toml", "Pipfile", "railpack.json", "Dockerfile", ".railwayignore",
                 "pipeline/novo/sub/x.py", "plataformas/nova/__init__.py", "web/estatico/a.css"):
        r.check(classe(nome, lst) == "producao", f"C04.producao:{nome}", classe(nome, lst))
    testes = [a for a in arquivos if a.startswith(("tests/", "docs/", "testes_ml/"))]
    r.check(len(testes) > 50 and all(classe(a, lst) == "fora_da_producao" for a in testes),
            "C04.tests_docs_testes_ml_fora", str(len(testes)))
    for nome in ("tests/test_x.py", "tests/sub/y.py", "docs/a/b.md", "CLAUDE.md", "README.md",
                 ".gitlab-ci.yml", "scripts/testes.sh", ".claude/settings.json", "pytest.ini",
                 "requirements-dev.txt", ".github/workflows/ci.yml"):
        r.check(classe(nome, lst) == "fora_da_producao", f"C04.fora:{nome}", classe(nome, lst))
    for nome in ("novo_dir/x.py", "scripts/outro.sh", "dados.json", "pipeline"):
        r.check(classe(nome, lst) == "sem_classe", f"C04.sem_classe:{nome}", classe(nome, lst))


def test_c05_casamento_igual_ao_do_gitlab(r):
    # (padrão, caminho, File.fnmatch?(p, c, FNM_PATHNAME|FNM_DOTMATCH|FNM_EXTGLOB))
    casos = [
        ("*.py", "main.py", True), ("*.py", "pipeline/a.py", False),
        ("*.py", ".oculto.py", True), ("*.py", "a.pyc", False),
        ("pipeline/**/*", "pipeline/a.py", True), ("pipeline/**/*", "pipeline/x/y/z.py", True),
        ("pipeline/**/*", "pipeline/.x", True), ("pipeline/**/*", "pipeline/.d/x.py", True),
        ("pipeline/**/*", "pipeline_notas.md", False), ("pipeline/**/*", "pipeline", False),
        ("pipeline/**/*", "outro/pipeline/a.py", False),
        ("tests/**/*", "tests/test_a.py", True), ("tests/**/*", "testes_ml/a.py", False),
        (".python-version", ".python-version", True), (".gitignore", "x/.gitignore", False),
        ("scripts/testes.sh", "scripts/testes.sh", True), ("Procfile", "Procfile.bak", False),
    ]
    for p, c, esperado in casos:
        r.check(casa(p, c) is esperado, f"C05.{p}~{c}", f"esperado {esperado}")
    for ruim in ("dir/**", "**", "a/**b/c", "{a,b}.py", "a?.py", "[ab].py", "/abs", "dir/"):
        r.check(not padrao_valido(ruim), f"C05.recusa:{ruim}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CI · DEPLOY SÓ QUANDO A PRODUÇÃO MUDA"))
