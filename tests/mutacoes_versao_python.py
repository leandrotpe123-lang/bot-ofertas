"""
Mutações da VERSÃO DO PYTHON (CI = produção) — relatório reproduzível.

Cada sabotagem desalinha o Python do CI e o da produção (ou reabre uma
segunda fonte de versão). tests/test_versao_python.py tem de FALHAR,
explicitamente, na checagem esperada.

Desfechos, separados — só o primeiro conta como detecção:
  MORTA    o teste saiu com código 1 e a checagem esperada está nas falhas
  VIVA!    o teste passou (ou falhou em outra checagem)
  TIMEOUT  passou do prazo: NÃO é detecção
  ERRO     código de saída inesperado (infraestrutura, exceção do runner)

Roda numa CÓPIA temporária do repositório; a árvore de trabalho nunca é
alterada. Fora de scripts/testes.sh. Uso:

    python tests/mutacoes_versao_python.py

Saída 0 = âncoras únicas, base verde e todas MORTAS; 1 = alguma VIVA,
TIMEOUT ou ERRO, ou âncora ausente/repetida; 2 = base vermelha.
"""
import os
import platform
import shutil
import subprocess
import sys
import tempfile

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
T = "tests/test_versao_python.py"
PRAZO_S = 120
V = open(os.path.join(RAIZ, ".python-version"), encoding="utf-8").read().strip()
OUTRA = "3.13.13" if V != "3.13.13" else "3.13.12"
IMG = f"  image: python:{V}\n"
GHA = "          python-version-file: .python-version\n"
CLAUDE = f"(Python\n  {V}, o mesmo da produção"

# (trocas [(arquivo, original, sabotagem)], arquivos novos {rel: conteúdo},
#  env extra, marca da checagem que tem de falhar, o que quebra)
MUTACOES = [
    ([(".python-version", f"{V}\n", f"{OUTRA}\n")], {}, {},
     "V02.imagem_do_testes", ".python-version diferente da imagem do CI"),
    ([(".python-version", f"{V}\n", "3.13\n")], {}, {},
     "V01.python_version_x_y_z", "versão sem o patch (resolve para a mais nova)"),
    ([(".gitlab-ci.yml", IMG, f"  image: python:{OUTRA}\n")], {}, {},
     "V02.imagem_do_testes", "CI testando outra versão"),
    ([], {"runtime.txt": f"python-{OUTRA}\n"}, {},
     "V03.sem:runtime.txt", "segunda fonte de versão (runtime.txt)"),
    ([], {".tool-versions": f"python {OUTRA}\n"}, {},
     "V03.sem:.tool-versions", "segunda fonte de versão (.tool-versions)"),
    ([], {"mise.toml": f'[tools]\npython = "{OUTRA}"\n'}, {},
     "V03.sem:mise.toml", "segunda fonte de versão (mise.toml)"),
    ([("railway.toml", "Config as Code).\n",
       f'Config as Code).\n[variables]\nPYTHON_VERSION = "{V}"\n')], {}, {},
     "V04.railway_toml_sem_python_version", "PYTHON_VERSION de volta no railway.toml"),
    ([("railway.toml", "Config as Code).\n", "Config as Code).\n[variables\n")], {}, {},
     "V04.railway_toml_valido", "railway.toml inválido"),
    ([("CLAUDE.md", CLAUDE, f"(Python\n  {OUTRA}, o mesmo da produção")], {}, {},
     "V05.claude_md_mesma_versao", "CLAUDE.md com outra versão"),
    # repositório coerente em OUTRA versão, mas o interpretador que roda é outro:
    # só o V06 (no CI) vê
    ([(".python-version", f"{V}\n", f"{OUTRA}\n"),
      (".gitlab-ci.yml", IMG, f"  image: python:{OUTRA}\n"),
      ("CLAUDE.md", CLAUDE, f"(Python\n  {OUTRA}, o mesmo da produção")], {},
     {"GITLAB_CI": "true"},
     "V06.interpretador_do_ci", "imagem do CI com outro interpretador"),
    # o mesmo, no GitHub Actions
    ([(".python-version", f"{V}\n", f"{OUTRA}\n"),
      (".gitlab-ci.yml", IMG, f"  image: python:{OUTRA}\n"),
      ("CLAUDE.md", CLAUDE, f"(Python\n  {OUTRA}, o mesmo da produção")], {},
     {"GITHUB_ACTIONS": "true"},
     "V06.interpretador_do_ci", "GitHub Actions com outro interpretador"),
    ([(".github/workflows/ci.yml", GHA, '          python-version: "3.13"\n')], {}, {},
     "V07.ci_github_python_version_file", "GitHub Actions na 3.13.x mais nova"),
    ([(".github/workflows/ci.yml", GHA, f"{GHA}          python-version: \"{OUTRA}\"\n")], {}, {},
     "V07.ci_github_sem_python_version", "GitHub Actions com duas fontes de versão"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def _roda(tmp: str, env: dict):
    try:
        p = subprocess.run([sys.executable, T], cwd=tmp, capture_output=True,
                           text=True, timeout=PRAZO_S, env=env)
    except subprocess.TimeoutExpired:
        return None, ""
    return p.returncode, p.stdout + p.stderr


def _desfecho(rc, saida, marca) -> str:
    if rc is None:
        return "TIMEOUT"
    if rc == 0:
        return "VIVA!"
    if rc != 1:
        return "ERRO"
    falhas = [l.strip() for l in saida.splitlines() if l.strip().startswith(">")]
    return "MORTA" if any(marca in l for l in falhas) else "VIVA!"


def main() -> int:
    if platform.python_version() != V:
        print(f"AVISO: o interpretador ({platform.python_version()}) não é o fixado ({V}); "
              f"o caso V06 depende disso")
    base_env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    base_env.pop("GITLAB_CI", None)
    base_env.pop("GITHUB_ACTIONS", None)
    contagem = {"MORTA": 0, "VIVA!": 0, "TIMEOUT": 0, "ERRO": 0}
    with tempfile.TemporaryDirectory(prefix="mutacoes_py_") as tmp:
        _copiar(tmp)
        for trocas, novos, _, _, quebra in MUTACOES:
            for arquivo, original, _ in trocas:
                n = open(os.path.join(tmp, arquivo), encoding="utf-8").read().count(original)
                if n != 1:
                    print(f"ÂNCORA?  {quebra} — o trecho aparece {n}x em {arquivo}")
                    return 1
            for rel in novos:
                if os.path.exists(os.path.join(tmp, rel)):
                    print(f"ÂNCORA?  {quebra} — {rel} já existe")
                    return 1
        print(f"ÂNCORAS  {len(MUTACOES)}/{len(MUTACOES)} válidas (versão fixada {V})")
        for env_extra in ({}, {"GITLAB_CI": "true"}, {"GITHUB_ACTIONS": "true"}):
            rc, saida = _roda(tmp, dict(base_env, **env_extra))
            linha = next((l.strip() for l in saida.splitlines() if "TESTES:" in l), "")
            if rc != 0:
                print(f"BASE VERMELHA {env_extra or ''} (rc={rc}) — mutações não rodam: {linha}")
                return 2
            print(f"BASE VERDE {env_extra or '(local)'}  {linha}")
        print()
        for trocas, novos, env_extra, marca, quebra in MUTACOES:
            guardados = {}
            try:
                for arquivo, original, sabotagem in trocas:
                    caminho = os.path.join(tmp, arquivo)
                    fonte = guardados.setdefault(caminho, open(caminho, encoding="utf-8").read())
                    atual = open(caminho, encoding="utf-8").read()
                    open(caminho, "w", encoding="utf-8").write(atual.replace(original, sabotagem))
                for rel, conteudo in novos.items():
                    open(os.path.join(tmp, rel), "w", encoding="utf-8").write(conteudo)
                rc, saida = _roda(tmp, dict(base_env, **env_extra))
            finally:
                for caminho, fonte in guardados.items():
                    open(caminho, "w", encoding="utf-8").write(fonte)
                for rel in novos:
                    if os.path.exists(os.path.join(tmp, rel)):
                        os.remove(os.path.join(tmp, rel))
            d = _desfecho(rc, saida, marca)
            contagem[d] += 1
            print(f"{d:8s} {quebra:50s} rc={rc}")
    total = sum(contagem.values())
    print(f"\nMUTAÇÕES: {contagem['MORTA']}/{total} mortas por falha explícita | "
          f"vivas {contagem['VIVA!']} | timeout {contagem['TIMEOUT']} | erro {contagem['ERRO']}")
    return 0 if contagem["MORTA"] == total else 1


if __name__ == "__main__":
    sys.exit(main())
