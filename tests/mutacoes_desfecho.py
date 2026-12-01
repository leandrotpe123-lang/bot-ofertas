"""
Mutações do CRITÉRIO DOS EXECUTORES (tests/_desfecho.py) — relatório
reproduzível.

Cada sabotagem afrouxa o critério de "morreu?" de um jeito que faria uma
medição mentir (timeout ou quebra contando como detecção, processo neto
sobrevivendo ao prazo). tests/test_desfecho.py tem de FALHAR,
explicitamente, na checagem esperada.

O executor usa o próprio critério da CÓPIA ORIGINAL (importado antes de
qualquer sabotagem), nunca o sabotado.

Roda numa CÓPIA temporária do repositório; a árvore de trabalho nunca é
alterada. Fora de scripts/testes.sh. Uso:

    python tests/mutacoes_desfecho.py

Saída 0 = âncoras únicas, base verde e todas MORTAS; 1 = alguma VIVA,
TIMEOUT ou ERRO, ou âncora ausente/repetida; 2 = base vermelha.
"""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _desfecho import FALHA, PASSA, executar  # noqa: E402

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
D = "tests/_desfecho.py"
T = "tests/test_desfecho.py"

# (trecho original, sabotagem, marca da checagem que tem de falhar, o que quebra)
MUTACOES = [
    ("    if rc is None:\n        return TIMEOUT\n", "    if rc is None:\n        return FALHA\n",
     "D01.rc=None", "timeout conta como detecção"),
    ("        if m and int(m.group(4)) > 0:\n            return FALHA\n",
     "        return FALHA\n",
     "D01.rc=1:'Traceback", "código 1 sem resumo conta como detecção"),
    ("        if m and int(m.group(4)) > 0:\n", "        if m:\n",
     "D01.rc=1:'TESTES: 3/3 verdes", "resumo sem falhas conta como detecção"),
    ("    if rc == 1:\n", "    if rc != 0:\n",
     "D01.rc=2", "qualquer código diferente de 0 conta como detecção"),
    ("            os.killpg(p.pid, signal.SIGKILL)\n", "            p.kill()\n",
     "D02.grupo_de_processos_morto", "no timeout, o neto sobrevive"),
    ("    for d in (FALHA, TIMEOUT, ERRO):\n", "    for d in (TIMEOUT, FALHA, ERRO):\n",
     "D03.falha_vence_timeout", "timeout esconde a falha de outro arquivo"),
    ("    for d in (FALHA, TIMEOUT, ERRO):\n", "    for d in (FALHA, TIMEOUT):\n",
     "D03.erro_nao_e_passa", "erro some no agregado"),
]


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_desfecho_") as tmp:
        shutil.copytree(RAIZ, tmp, dirs_exist_ok=True,
                        ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))
        caminho = os.path.join(tmp, D)
        fonte = open(caminho, encoding="utf-8").read()
        for original, _, _, quebra in MUTACOES:
            if fonte.count(original) != 1:
                print(f"ÂNCORA?  {quebra} — o trecho aparece {fonte.count(original)}x em {D}")
                return 1
        print(f"ÂNCORAS  {len(MUTACOES)}/{len(MUTACOES)} únicas")
        base = executar(T, tmp, env, 120)
        if base.desfecho != PASSA:
            print(f"BASE VERMELHA ({base.desfecho}) — mutações não rodam: {base.resumo}")
            return 2
        print(f"BASE VERDE  {T}  {base.resumo}\n")
        for original, sabotagem, marca, quebra in MUTACOES:
            open(caminho, "w", encoding="utf-8").write(fonte.replace(original, sabotagem))
            try:
                e = executar(T, tmp, env, 120)
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
            if e.desfecho == FALHA:
                rotulo = "MORTA" if any(marca in l for l in e.falhas) else "VIVA!"
            else:
                rotulo = {PASSA: "VIVA!"}.get(e.desfecho, e.desfecho)
            contagem[rotulo] = contagem.get(rotulo, 0) + 1
            print(f"{rotulo:7s}  {quebra:50s} rc={e.rc} {e.duracao_s:.1f}s")
    mortas = contagem.get("MORTA", 0)
    print(f"\nMUTAÇÕES: {mortas}/{len(MUTACOES)} mortas por falha explícita | "
          f"vivas {contagem.get('VIVA!', 0)} | timeout {contagem.get('TIMEOUT', 0)} | "
          f"erro {contagem.get('ERRO', 0)}")
    return 0 if mortas == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
