"""
Mutações do CRITÉRIO DOS EXECUTORES (tests/_desfecho.py) — relatório
reproduzível.

Cada sabotagem afrouxa o critério de "morreu?" — ou a retomada da medição
diferencial — de um jeito que faria uma medição mentir: timeout ou quebra contando como detecção, PASSA sem
evidência completa (sem resumo, sem teste rodado, com falha), FALHA sem
evidência completa, nenhuma execução contando como PASSA, processo neto
sobrevivendo ao prazo, checkpoint de outra árvore (ou de outro critério,
parâmetro ou commit) retomado como se fosse o mesmo. tests/test_desfecho.py
(ou tests/test_diferencial_retomada.py, nas da retomada) tem de FALHAR,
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
from _desfecho import GARANTIA, PASSA, executar, julgar, linha_resumo  # noqa: E402

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
D = "tests/_desfecho.py"
T = "tests/test_desfecho.py"
DIF = "tests/diferencial_remocao_brain.py"
TR = "tests/test_diferencial_retomada.py"

# (trecho original, sabotagem, marca da checagem que tem de falhar, o que quebra
# [, arquivo-alvo — padrão tests/_desfecho.py [, teste — padrão tests/test_desfecho.py]]).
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
    ('_LINHA_FALHA = re.compile(r"^(?:   > |        -> )\\S"', '_LINHA_FALHA = re.compile(r"^(?:   > )\\S"',
     "D01.falha_runner_main ::", "só o formato do harness (o main() de 5 arquivos vira ERRO)"),
    ('_LINHA_FALHA = re.compile(r"^(?:   > |        -> )\\S"', '_LINHA_FALHA = re.compile(r"^\\s*-?> ?\\S"',
     "D01.lista_fora_do_formato ::", "qualquer linha com > ou -> vale como lista de falhas"),
    ('            print(f"        -> {f}")\n', '            print(f"    -> {f}")\n',
     "D04.runner.test_sonda_entrega.py ::", "runner main() muda o formato da falha", "tests/test_sonda_entrega.py"),
    # ── A retomada da medição diferencial (tests/test_diferencial_retomada.py) ──
    ('        "conteudo_sha256": _conteudo(copia),\n', '        "conteudo_sha256": RAIZ,\n',
     ":: R.arquivo_ignorado_mudou_rejeitado ::", "assinatura pelo CAMINHO, não pelo conteúdo (o defeito da revisão)",
     DIF, TR),
    ('        "arvore_sha": sha,\n', '        "arvore_sha": "",\n',
     ":: R.commit_vazio_rejeitado ::", "assinatura sem o commit", DIF, TR),
    ('("TEMPO_MAX", "MAX_POR_MODULO", "PARTE", "RESTANTES", "MODULOS")',
     '("MAX_POR_MODULO", "PARTE", "RESTANTES", "MODULOS")',
     ":: R.parametro_mudou_rejeitado ::", "assinatura sem um parâmetro", DIF, TR),
    ('        "criterio_sha256": hashlib.sha256(open(os.path.join(aqui, "_desfecho.py"), "rb").read()).hexdigest(),\n',
     '        "criterio_sha256": "",\n',
     ":: R.criterio_mudou_rejeitado ::", "assinatura sem o critério", DIF, TR),
    ("    if sujos.strip():\n", "    if False:\n",
     ":: R.sujo_rejeitado ::", "árvore suja é medida", DIF, TR),
    ('            if velho.get("assinatura") != assin:\n', "            if False:\n",
     ":: R.commit_novo_rejeitado ::", "retomada aceita outra assinatura", DIF, TR),
    ("                if str(alvo) in velho:\n", "                if False:\n",
     ":: R.retomada_mede_so_o_que_falta ::", "retomada mede de novo o que já foi medido", DIF, TR),
    ("        if processou:", "        if True:",
     ":: R.nada_a_medir_saida_intacta ::", "rodar sem nada a medir reescreve a saída", DIF, TR),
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
        fontes = {}
        for m in MUTACOES:
            alvo = m[4] if len(m) > 4 else D
            fontes.setdefault(alvo, open(os.path.join(tmp, alvo), encoding="utf-8").read())
            if fontes[alvo].count(m[0]) != 1:
                print(f"ÂNCORA?  {m[3]} — o trecho aparece {fontes[alvo].count(m[0])}x em {alvo}")
                return 1
        print(f"ÂNCORAS  {len(MUTACOES)}/{len(MUTACOES)} únicas")
        for teste in sorted({m[5] if len(m) > 5 else T for m in MUTACOES}):
            base = executar(teste, tmp, env, 300)
            if base.desfecho != PASSA:
                print(f"BASE VERMELHA ({base.desfecho}) em {teste} — mutações não rodam: "
                      f"{base.resumo or base.motivo}")
                return 2
            print(f"BASE VERDE  {teste}  {base.resumo}")
        print()
        for m in MUTACOES:
            original, sabotagem, marca, quebra = m[:4]
            alvo = m[4] if len(m) > 4 else D
            teste = m[5] if len(m) > 5 else T
            caminho, fonte = os.path.join(tmp, alvo), fontes[alvo]
            open(caminho, "w", encoding="utf-8").write(fonte.replace(original, sabotagem))
            try:
                e = executar(teste, tmp, env, 300)
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
            rotulo, prova = julgar([e], [marca])
            contagem[rotulo] = contagem.get(rotulo, 0) + 1
            print(f"{rotulo:14s}  {quebra:58s} rc={e.rc} {e.duracao_s:.1f}s")
            print(f"                {(prova or [e.motivo or e.resumo])[0][:110]}")
    print("\n" + linha_resumo(contagem, len(MUTACOES)))
    return 0 if contagem.get(GARANTIA, 0) == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
