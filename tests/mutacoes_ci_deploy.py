"""
Mutações do CORTE DO DEPLOY (deploy só quando a produção muda) —
relatório reproduzível.

Cada sabotagem abaixo estraga o .gitlab-ci.yml (ou o próprio casamento
de padrões do teste) de um jeito que deixaria código de produção fora do
deploy, ou faria deploy sem a lista. tests/test_ci_caminhos_deploy.py tem
de FALHAR, explicitamente, na checagem esperada (o nome dela aparece na
linha de falha).

Desfechos, separados — só o primeiro conta como detecção:
  MORTA    o teste saiu com código 1 e a checagem esperada está nas falhas
  VIVA!    o teste passou (ou falhou em outra checagem)
  TIMEOUT  passou do prazo: NÃO é detecção (reproduzir à parte)
  ERRO     código de saída inesperado (infraestrutura, exceção do runner)

Roda numa CÓPIA temporária do repositório, COM o .git (o teste precisa do
`git ls-files`): a árvore de trabalho nunca é alterada. Sem cache de
bytecode. Fora de scripts/testes.sh. Uso:

    python tests/mutacoes_ci_deploy.py

Saída 0 = âncoras únicas, base verde e todas MORTAS; 1 = alguma VIVA,
TIMEOUT ou ERRO, ou âncora que não existe mais (ou repete); 2 = base
vermelha.
"""
import os
import shutil
import subprocess
import sys
import tempfile

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CI = ".gitlab-ci.yml"
T = "tests/test_ci_caminhos_deploy.py"
PRAZO_S = 120
_REGRA = ('      changes: *producao\n'
          '      when: on_success\n')

# (arquivo, trecho original, sabotagem, marca da checagem que tem de falhar, o que quebra)
MUTACOES = [
    (CI, '    - "pipeline/**/*"\n', '',
     "C03.nenhum_arquivo_sem_classe", "pipeline/ fora da lista de produção"),
    (CI, '    - "*.py"\n', '',
     "C04.todo_py_fora_dos_testes_e_producao", "módulos da raiz fora da produção"),
    (CI, '    - "pipeline/**/*"\n', '    - "pipeline/*"\n',
     "C04.producao:pipeline/novo/sub/x.py", "subpasta nova de pipeline/ sem deploy"),
    (CI, '    - "requirements.txt"\n', '',
     "C04.producao:requirements.txt", "dependências sem deploy"),
    (CI, '    - ".python-version"\n', '',
     "C04.producao:.python-version", "versão do Python sem deploy"),
    (CI, '    - ".gitignore"\n', '',
     "C04.producao:.gitignore", ".gitignore (decide o que sobe) sem deploy"),
    (CI, '    - "tests/**/*"\n', '',
     "C04.tests_docs_testes_ml_fora", "tests/ sem classificação"),
    (CI, '    - "diagnostico/**/*"\n', '    - "diagnostico/**/*"\n    - "tests/**/*"\n',
     "C01.nenhum_padrao_nas_duas", "tests/ também na produção (deploy à toa)"),
    (CI, '    - "docs/**/*"\n', '    - "docs/**/*"\n    - "pipeline/**/*"\n',
     "C03.nenhum_arquivo_nas_duas", "pipeline/ também fora da produção"),
    (CI, '    - "web/**/*"\n', '    - "web/**/*"\n    - "{a,b}.py"\n',
     "C01.producao_so_curingas_suportados", "curinga que o teste não reproduz"),
    (CI, _REGRA, '      when: on_success\n',
     "C02.push_main_changes_producao_on_success", "deploy sem a lista (todo push)"),
    (CI, _REGRA, '      changes: ["main.py"]\n      when: on_success\n',
     "C02.ancora_definida_e_usada_uma_vez", "deploy com outra lista"),
    (CI, _REGRA, _REGRA + '    - if: $CI_PIPELINE_SOURCE == "web"\n      when: manual\n',
     "C02.uma_regra_so", "regra extra de deploy"),
    (CI, _REGRA, '      changes: *producao\n      when: always\n',
     "C02.push_main_changes_producao_on_success", "deploy mesmo com testes vermelhos"),
    (CI, '  needs: [testes]\n', '',
     "C02.deploy_depois_do_testes", "deploy sem esperar o testes"),
    (T, '        rx += "[^/]*".join(re.escape(t) for t in s.split("*"))',
        '        rx += ".*".join(re.escape(t) for t in s.split("*"))',
     "C05.*.py~pipeline/a.py", "casamento em que * atravessa /"),
    (T, '            rx += "(?:[^/]+/)*"                    # zero ou mais diretórios',
        '            rx += "(?:[^/]+/)+"                    # zero ou mais diretórios',
     "C05.pipeline/**/*~pipeline/a.py", "**/ exigindo ao menos um diretório"),
    (T, '    arquivos = [a for a in saida.decode("utf-8").split("\\0") if a]',
        '    arquivos = [a for a in saida.decode("utf-8").split("\\0") if a][:5]',
     "git ls-files devolveu só", "cobertura sobre lista truncada"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))


def _roda(tmp: str, env: dict):
    try:
        p = subprocess.run([sys.executable, T], cwd=tmp, capture_output=True,
                           text=True, timeout=PRAZO_S, env=env)
    except subprocess.TimeoutExpired:
        return None, ""
    return p.returncode, p.stdout + p.stderr


def _falhas(saida: str) -> list:
    return [l.strip() for l in saida.splitlines() if l.strip().startswith(">")]


def _desfecho(rc, saida, marca) -> str:
    if rc is None:
        return "TIMEOUT"
    if rc == 0:
        return "VIVA!"
    if rc != 1:
        return "ERRO"
    return "MORTA" if any(marca in l for l in _falhas(saida)) else "VIVA!"


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {"MORTA": 0, "VIVA!": 0, "TIMEOUT": 0, "ERRO": 0}
    with tempfile.TemporaryDirectory(prefix="mutacoes_ci_") as tmp:
        _copiar(tmp)
        for arquivo, original, _, _, quebra in MUTACOES:
            n = open(os.path.join(tmp, arquivo), encoding="utf-8").read().count(original)
            if n != 1:
                print(f"ÂNCORA?  {quebra} — o trecho aparece {n}x em {arquivo}")
                return 1
        print(f"ÂNCORAS  {len(MUTACOES)}/{len(MUTACOES)} únicas")
        rc, saida = _roda(tmp, env)
        linha = next((l.strip() for l in saida.splitlines() if "TESTES:" in l), "")
        if rc != 0:
            print(f"BASE VERMELHA (rc={rc}) — mutações não rodam: {linha}")
            return 2
        print(f"BASE VERDE  {T}  {linha}\n")
        for arquivo, original, sabotagem, marca, quebra in MUTACOES:
            caminho = os.path.join(tmp, arquivo)
            fonte = open(caminho, encoding="utf-8").read()
            open(caminho, "w", encoding="utf-8").write(fonte.replace(original, sabotagem))
            try:
                rc, saida = _roda(tmp, env)
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
            d = _desfecho(rc, saida, marca)
            contagem[d] += 1
            print(f"{d:8s} {quebra:46s} rc={rc}")
        # arquivo NOVO na raiz, sem classificação (rastreado pelo git da cópia)
        novo = os.path.join(tmp, "dados_novos.json")
        open(novo, "w", encoding="utf-8").write("{}\n")
        subprocess.run(["git", "add", "dados_novos.json"], cwd=tmp, check=True,
                       capture_output=True)
        try:
            rc, saida = _roda(tmp, env)
        finally:
            subprocess.run(["git", "rm", "-q", "--cached", "dados_novos.json"], cwd=tmp,
                           capture_output=True)
            os.remove(novo)
        d = _desfecho(rc, saida, "C03.nenhum_arquivo_sem_classe")
        contagem[d] += 1
        print(f"{d:8s} {'arquivo novo na raiz sem classificação':46s} rc={rc}")
    total = sum(contagem.values())
    print(f"\nMUTAÇÕES: {contagem['MORTA']}/{total} mortas por falha explícita | "
          f"vivas {contagem['VIVA!']} | timeout {contagem['TIMEOUT']} | erro {contagem['ERRO']}")
    return 0 if contagem["MORTA"] == total else 1


if __name__ == "__main__":
    sys.exit(main())
