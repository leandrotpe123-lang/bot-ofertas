"""
Mutações da COMPOSIÇÃO ESTRUTURAL (pipeline/composicao.py) — relatório
reproduzível da MR-B.

Cada sabotagem quebra UMA regra da régua (fortes, estrutura, as quatro
relações, a prioridade e os desempates do plano, cobertura, principal,
donos, conflitos) ou a fronteira da extração (a família reexporta os
mesmos objetos; a régua não importa nada de I/O) e roda
tests/test_composicao.py, que tem de falhar NA CHECAGEM DECLARADA.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh (leva cerca de um minuto). Uso:

    python tests/mutacoes_composicao.py

Saída 0 = âncoras únicas, base verde e todas em GARANTIA; 1 = alguma
OUTRA_CHECAGEM, VIVA, TIMEOUT ou ERRO, ou âncora que não existe mais (ou
repete); 2 = base vermelha.
"""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _desfecho import GARANTIA, PASSA, executar, julgar, linha_resumo  # noqa: E402

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
C = "pipeline/composicao.py"
F = "pipeline/familia.py"
T = "tests/test_composicao.py"
_PRIO = "        return (len(f[m]), scores.get(m, 0), m == escrito, -m)\n"

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── fortes
    (C, "    return frozenset(k for k in (chaves or ()) if eh_chave_forte(k))\n",
     "    return frozenset(k for k in (chaves or ()) if k)\n",
     T, ":: C03.fracas_e_vazias_fora ::", "fortes: só âncoras fortes"),
    # ── estrutura
    (C, "    if any(eh_chave_destino(k) for k in f):\n",
     "    if False:\n",
     T, ":: C04.com_destino_codigo_e_atributo ::", "estrutura: com destino o código sai"),
    (C, '                         or k.split("|", 2)[1:2] != ["cup"])\n',
     '                         or k.split("|", 2)[1:2] == ["cup"])\n',
     T, ":: C04.com_destino_produto_fica ::", "estrutura: com destino o produto fica"),
    (C, "    f = fortes(chaves)\n    if any(",
     "    f = fortes(chaves)\n    return f\n    if any(",
     T, ":: C05.diferem_com_destino ::", "fortes e estrutura não se fundem"),
    # ── relacao_composicao
    (C, "    if not c or not a:\n        return None\n",
     "    if not c and not a:\n        return None\n",
     T, ":: C06.none_sem_composicao_forte ::", "relação None sem forte de um lado"),
    (C, "    perde = not estrutura(a) <= c\n",
     "    perde = not fortes(a) <= c\n",
     T, ":: C06.lista_codigo_atributo ::", "relação mede ESTRUTURA do alvo"),
    (C, "    if perde and ganha:\n        return PARCIAL\n",
     "    if perde or ganha:\n        return PARCIAL\n",
     T, ":: C06.quatro_relacoes ::", "PARCIAL só quando perde E ganha"),
    (C, "    if ganha:\n        return AMPLIA\n",
     "    if ganha:\n        return REDUZ\n",
     T, ":: C06.quatro_relacoes ::", "ganhar é AMPLIA"),
    (C, 'IGUAL, AMPLIA, REDUZ, PARCIAL = "IGUAL", "AMPLIA", "REDUZ", "PARCIAL"\n',
     'IGUAL, AMPLIA, REDUZ, PARCIAL = "IGUAL", "REDUZ", "AMPLIA", "PARCIAL"\n',
     T, ":: C06.valores_das_constantes ::", "os valores das quatro relações"),
    # ── plano_fusao: prioridade e desempates
    (C, _PRIO, "        return (scores.get(m, 0), len(f[m]), m == escrito, -m)\n",
     T, ":: C07.estrutura_antes_do_score ::", "1º campo: |fortes|"),
    (C, _PRIO, "        return (len(f[m]), m == escrito, -m)\n",
     T, ":: C07.score_desempata_mesma_composicao ::", "2º campo: score"),
    (C, _PRIO, "        return (len(f[m]), scores.get(m, 0), -m)\n",
     T, ":: C07.empate_fica_o_escrito ::", "3º campo: o escrito"),
    (C, _PRIO, "        return (len(f[m]), scores.get(m, 0), m == escrito, m)\n",
     T, ":: C07.desempate_fica_o_msg_id_menor ::", "4º campo: −msg_id"),
    (C, _PRIO, "        return (len(f[m]), scores.get(m, 1), m == escrito, -m)\n",
     T, ":: C10.mesmo_comportamento_de_2d372bd ::", "score ausente vale 0"),
    (C, "    if escrito not in f:\n        return plano\n",
     "    if False:\n        return plano\n",
     T, ":: C07.escrito_sem_forte_nao_planeja ::", "escrito sem forte: plano vazio"),
    (C, "    for m in sorted(f, key=prio):\n",
     "    for m in f:\n",
     T, ":: C09.deterministico_na_ordem_de_entrada ::", "retirada na ordem da prioridade"),
    # ── cobertura, principal, donos, conflitos
    (C, "        if e[m] <= exibido:\n",
     "        if e[m] & exibido:\n",
     T, ":: C08.intersecao_nao_basta_vira_conflito ::", "sai só com cobertura total"),
    (C, "            principal[m] = max(outros, key=lambda x: (len(e[m] & f[x]), prio(x)))\n",
     "            principal[m] = min(outros, key=lambda x: (len(e[m] & f[x]), prio(x)))\n",
     T, ":: C08.cobridor_maior_intersecao_e_prioridade ::", "principal = maior interseção"),
    (C, "        while m in principal and m not in seen:\n",
     "        while False:\n",
     T, ":: C08.principal_final ::", "principal é o sobrevivente final"),
    (C, "                donos[k] = quem[0] if quem else p\n",
     "                donos[k] = quem[-1] if quem else p\n",
     T, ":: C08.dono_menor_sobrevivente ::", "dono = menor sobrevivente que exibe"),
    (C, "    return (ex & fy) | (ey & fx)\n",
     "    return ex & fy\n",
     T, ":: C08.duplicidade_simetrica ::", "duplicidade nos dois sentidos"),
    (C, "            if x < y:\n",
     "            if x != y:\n",
     T, ":: C08.ordem_do_plano ::", "cada conflito uma vez, x < y"),
    # ── fronteira da extração
    (F, "                                 plano_fusao, relacao_composicao)\n",
     "                                 plano_fusao, relacao_composicao)\n\n\n"
     "def fortes(chaves):\n    return frozenset(chaves or ())\n",
     T, ":: C01.familia_nao_tem_copia_da_regua ::", "a família não redefine a régua"),
    (C, "from pipeline.resolucao_identidade import eh_chave_destino, eh_chave_forte\n",
     "from pipeline.resolucao_identidade import eh_chave_destino, eh_chave_forte\nimport config  # noqa\n",
     T, ":: C02.imports_da_regua ::", "a régua não importa configuração/I/O"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def _roda(tmp: str, teste: str, env: dict):
    return executar(teste, tmp, env, 300)


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_composicao_") as tmp:
        _copiar(tmp)
        for arquivo, original, _, _, _, garantia in MUTACOES:
            n = open(os.path.join(tmp, arquivo), encoding="utf-8").read().count(original)
            if n != 1:
                print(f"ÂNCORA?  {garantia} — o trecho aparece {n}x em {arquivo}")
                return 1
        print(f"ÂNCORAS  {len(MUTACOES)}/{len(MUTACOES)} únicas")
        for teste in sorted({m[3] for m in MUTACOES}):
            e = _roda(tmp, teste, env)
            if e.desfecho != PASSA:
                print(f"BASE VERMELHA ({e.desfecho}) em {teste} — mutações não rodam: {e.resumo}")
                return 2
            print(f"BASE VERDE  {teste}  {e.resumo}")
        print()
        for arquivo, original, sabotagem, teste, marca, garantia in MUTACOES:
            caminho = os.path.join(tmp, arquivo)
            fonte = open(caminho, encoding="utf-8").read()
            open(caminho, "w", encoding="utf-8").write(fonte.replace(original, sabotagem))
            try:
                e = _roda(tmp, teste, env)
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
            rotulo, prova = julgar([e], [marca])
            contagem[rotulo] = contagem.get(rotulo, 0) + 1
            print(f"{rotulo:14s}  {garantia:48s} rc={e.rc} {e.duracao_s:.1f}s")
            print(f"                {(prova or [e.motivo or e.resumo])[0][:120]}")
    print("\n" + linha_resumo(contagem, len(MUTACOES)))
    return 0 if contagem.get(GARANTIA, 0) == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
