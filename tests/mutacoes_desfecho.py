"""
Mutações do CRITÉRIO DOS EXECUTORES (tests/_desfecho.py) — relatório
reproduzível.

Cada sabotagem afrouxa o critério de "morreu?" de um jeito que faria uma
medição mentir: timeout ou quebra contando como detecção, PASSA sem
evidência completa (sem resumo, sem teste rodado, com falha), FALHA sem
evidência completa, nenhuma execução contando como PASSA, processo neto
sobrevivendo ao prazo. tests/test_desfecho.py tem de FALHAR,
explicitamente, NA checagem esperada (a marca casa com a linha de falha
daquela checagem; falha de outra checagem não prova nada e conta VIVA).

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

# (trecho original, sabotagem, marca da checagem que tem de falhar, o que quebra).
# A marca termina em " ::" — o formato da linha de falha do runner — e casa
# com UMA checagem só: falha de outra checagem não conta como prova.
_SEM_RESUMO = '    if len(resumos) != 1:\n        return ERRO, f"{len(resumos)} resumos do runner (esperado 1)"\n'
MUTACOES = [
    ('        return TIMEOUT, "prazo estourado"\n', '        return FALHA, "prazo estourado"\n',
     "D01.estouro_e_timeout ::", "timeout conta como detecção"),
    ('        return ERRO, "não executou"\n', '        return TIMEOUT, "não executou"\n',
     "D01.nao_executou ::", "processo que nem rodou vira timeout"),
    (_SEM_RESUMO, '    if rc == 0 and not resumos:\n        return PASSA, ""\n' + _SEM_RESUMO,
     "D01.codigo0_sem_resumo ::", "código 0 sem resumo conta como PASSA"),
    (_SEM_RESUMO, _SEM_RESUMO.replace("        return ERRO,", "        return (FALHA if rc == 1 else ERRO),"),
     "D01.codigo1_sem_resumo ::", "import quebrado (código 1 sem resumo) conta como detecção"),
    ("    if len(resumos) != 1:\n", "    if not resumos:\n",
     "D01.dois_resumos_verdes ::", "mais de um resumo: vale o primeiro"),
    ('_RESUMO = re.compile(r"^TESTES:', '_RESUMO = re.compile(r"TESTES:',
     "D01.resumo_no_meio_da_linha ::", "resumo no meio de outra linha vale"),
    ("    if total < 1:\n", "    if total < 0:\n",
     "D01.nenhum_teste_rodou ::", "nenhum teste rodado conta como PASSA"),
    ("        if verdes == total and falhas == 0:\n", "        if falhas == 0:\n",
     "D01.codigo0_nem_todos_verdes ::", "PASSA sem todos verdes"),
    ("        if verdes == total and falhas == 0:\n", "        if verdes == total:\n",
     "D01.codigo0_com_falhas ::", "PASSA com falhas no resumo"),
    ("        if falhas > 0 and verdes < total and _LINHA_FALHA.search(saida):\n",
     "        if verdes < total and _LINHA_FALHA.search(saida):\n",
     "D01.codigo1_resumo_sem_falhas ::", "FALHA com FALHAS: 0"),
    ("        if falhas > 0 and verdes < total and _LINHA_FALHA.search(saida):\n",
     "        if falhas > 0 and _LINHA_FALHA.search(saida):\n",
     "D01.codigo1_todos_verdes ::", "FALHA com todos os testes verdes"),
    ("        if falhas > 0 and verdes < total and _LINHA_FALHA.search(saida):\n",
     "        if falhas > 0 and verdes < total:\n",
     "D01.codigo1_sem_lista_de_falhas ::", "FALHA sem a lista de falhas do runner"),
    ("    if rc == 1:\n", "    if rc != 0:\n",
     "D01.codigo2_com_falha ::", "qualquer código diferente de 0 conta como detecção"),
    ("    except OSError as e:\n", "    except ValueError as e:\n",
     "D02.interpretador_ausente_e_erro ::", "interpretador ausente derruba o executor"),
    ("            os.killpg(p.pid, signal.SIGKILL)\n", "            p.kill()\n",
     "D02.grupo_de_processos_morto ::", "no timeout, o neto sobrevive"),
    ("    if not ds:\n        return ERRO\n", "    if not ds:\n        return PASSA\n",
     "D03.vazio_e_erro ::", "nenhuma execução conta como PASSA"),
    ("    for d in (FALHA, TIMEOUT):\n", "    for d in (TIMEOUT, FALHA):\n",
     "D03.falha_vence_timeout ::", "timeout esconde a falha de outro arquivo"),
    ("    return PASSA if all(d == PASSA for d in ds) else ERRO\n", "    return PASSA\n",
     "D03.erro_nao_e_passa ::", "erro some no agregado"),
    ("    return PASSA if all(d == PASSA for d in ds) else ERRO\n",
     "    return ERRO if ERRO in ds else PASSA\n",
     "D03.desconhecido_nao_e_passa ::", "desfecho desconhecido vira PASSA"),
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
            prova = [l for l in e.falhas if marca in l]
            if e.desfecho == FALHA:
                rotulo = "MORTA" if prova else "VIVA!"
            else:
                rotulo = {PASSA: "VIVA!"}.get(e.desfecho, e.desfecho)
            contagem[rotulo] = contagem.get(rotulo, 0) + 1
            print(f"{rotulo:7s}  {quebra:58s} rc={e.rc} {e.duracao_s:.1f}s")
            print(f"         {(prova or e.falhas or [e.motivo or e.resumo])[0][:110]}")
    mortas = contagem.get("MORTA", 0)
    print(f"\nMUTAÇÕES: {mortas}/{len(MUTACOES)} mortas por falha explícita | "
          f"vivas {contagem.get('VIVA!', 0)} | timeout {contagem.get('TIMEOUT', 0)} | "
          f"erro {contagem.get('ERRO', 0)}")
    return 0 if mortas == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
