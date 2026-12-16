"""
VERSÃO DO PYTHON — a mesma no CI e na produção.

A Railway constrói o worker com o Railpack, que escolhe o Python nesta
ordem (railpack v0.44.0, core/providers/python/python.go e a doc
languages/python): a variável RAILPACK_PYTHON_VERSION do serviço; os
arquivos de versão do mise (.python-version, .tool-versions, mise.toml);
runtime.txt; Pipfile; e, sem nenhum deles, o padrão "3.13" — que o build de
01/12/2026 resolveu para 3.13.18, enquanto o CI testava 3.13.13. O
[variables] PYTHON_VERSION do railway.toml não entra nessa escolha.

A versão fica num lugar só, o .python-version, e o CI usa a mesma versão
(a imagem do GitLab e o setup-python do GitHub Actions):

  V01  .python-version existe, uma linha, X.Y.Z exato
  V02  o job testes do .gitlab-ci.yml usa a imagem python:<a mesma versão>
  V03  nenhuma outra fonte de versão do Railpack existe (.tool-versions,
       mise.toml, runtime.txt, Pipfile): uma fonte, sem precedência a
       decifrar
  V04  o railway.toml não declara PYTHON_VERSION (o mecanismo que não
       funciona não volta para enganar)
  V05  o CLAUDE.md cita a mesma versão
  V06  NO CI (GITLAB_CI=true ou GITHUB_ACTIONS=true), o interpretador que
       roda a suíte é a versão do .python-version — fora do CI, só informa
  V07  o .github/workflows/ci.yml lê a versão do .python-version
       (python-version-file) e não fixa outra (python-version)

A RAILPACK_PYTHON_VERSION é variável do serviço na Railway, fora do
repositório: em 01/12/2026 o serviço não a tinha (e não deve ter, ou ela
passa por cima do .python-version).
"""
import os
import platform
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, rodar  # noqa: E402


def _ler(rel):
    with open(os.path.join(RAIZ, rel), encoding="utf-8") as f:
        return f.read()


def versao():
    texto = _ler(".python-version")
    linhas = texto.splitlines()
    if len(linhas) != 1 or not re.fullmatch(r"3\.\d+\.\d+", linhas[0]):
        raise AssertionError(f".python-version fora do formato X.Y.Z: {texto!r}")
    return linhas[0]


def imagem_do_testes():
    """O `image:` do job testes (bloco de topo `testes:`)."""
    linhas = _ler(".gitlab-ci.yml").splitlines()
    ini = linhas.index("testes:")
    imagens = []
    for l in linhas[ini + 1:]:
        if l and not l[0].isspace() and not l.startswith("#"):
            break
        m = re.fullmatch(r"  image: (\S+)", l)
        if m:
            imagens.append(m.group(1))
    if len(imagens) != 1:
        raise AssertionError(f"job testes com {len(imagens)} linhas image:")
    return imagens[0]


def test_v01_python_version_exato(r):
    try:
        v = versao()
        ok, det = True, v
    except (OSError, AssertionError) as e:
        ok, det = False, str(e)
    r.check(ok, "V01.python_version_x_y_z", det)


def test_v02_ci_usa_a_mesma_versao(r):
    r.check(imagem_do_testes() == f"python:{versao()}", "V02.imagem_do_testes",
            f"{imagem_do_testes()} x python:{versao()}")


def test_v03_uma_fonte_de_versao(r):
    for rel in (".tool-versions", "mise.toml", ".mise.toml", "runtime.txt", "Pipfile"):
        r.check(not os.path.exists(os.path.join(RAIZ, rel)), f"V03.sem:{rel}")


def test_v04_railway_toml_sem_python_version(r):
    texto = _ler("railway.toml")
    sem_comentario = "\n".join(l.split("#", 1)[0] for l in texto.splitlines())
    r.check("PYTHON_VERSION" not in sem_comentario, "V04.railway_toml_sem_python_version")
    try:
        import tomllib
        tomllib.loads(texto)
        valido = True
    except Exception:                                   # noqa: BLE001
        valido = False
    r.check(valido, "V04.railway_toml_valido")


def test_v05_claude_md_cita_a_versao(r):
    texto = " ".join(_ler("CLAUDE.md").split())          # quebras de linha viram espaço
    citadas = set(re.findall(r"Python (3\.\d+\.\d+)", texto))
    r.check(citadas == {versao()}, "V05.claude_md_mesma_versao", f"{citadas} x {versao()}")


def test_v06_no_ci_o_interpretador_e_o_fixado(r):
    atual = platform.python_version()
    if os.environ.get("GITLAB_CI") == "true" or os.environ.get("GITHUB_ACTIONS") == "true":
        r.check(atual == versao(), "V06.interpretador_do_ci", f"{atual} x {versao()}")
    else:
        print(f"   (fora do CI: interpretador local {atual}; fixado {versao()})")


def test_v07_github_actions_le_o_python_version(r):
    linhas = [l.split("#", 1)[0].rstrip() for l in _ler(".github/workflows/ci.yml").splitlines()]
    arquivo = [l for l in linhas if re.fullmatch(r"\s+python-version-file:.*", l)]
    fixa = [l for l in linhas if re.fullmatch(r"\s+python-version:.*", l)]
    r.check(len(arquivo) == 1
            and re.fullmatch(r"""\s+python-version-file:\s*["']?\.python-version["']?""", arquivo[0])
            is not None,
            "V07.ci_github_python_version_file", f"{arquivo}")
    r.check(not fixa, "V07.ci_github_sem_python_version", f"{fixa}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "VERSÃO DO PYTHON · CI = PRODUÇÃO"))
