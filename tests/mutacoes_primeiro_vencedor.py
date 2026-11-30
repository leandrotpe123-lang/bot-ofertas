"""
Mutações do PRIMEIRO VENCEDOR no canal de cupons — relatório reproduzível.

Regra do dono (30/11/2026): a Fada dos Cupons é só referência de CONTEÚDO;
a primeira publicação válida de uma identidade prevalece, de qualquer fonte;
a posterior sem mudança real não a substitui; produto e live sozinha não vão
ao canal de cupons; live como meio de resgate não impede. Cada mutação
SABOTA uma dessas garantias — as sete pedidas pelo dono, com variantes nos
pontos reais do caminho (entrada, família, decisão, score, aplicadores,
canal de cupons) — e roda os testes que a protegem. A mutação tem de MORRER.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_primeiro_vencedor.py

Saída 0 = base verde e todas mortas; 1 = alguma viva ou âncora que não
existe (ou repete); 2 = base vermelha (nada do relatório valeria).
"""
import os
import shutil
import subprocess
import sys
import tempfile

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TESTES = ("tests/test_cupons_primeiro_vencedor.py",
          "tests/test_cupons_campanhas.py")
DE = "pipeline/decisao.py"
SC = "pipeline/score.py"
AP = "pipeline/publicacao_aplicadores.py"
PB = "pipeline/publicacao.py"
OP = "pipeline/orchestrator_pipeline.py"
EC = "pipeline/espelho_cupons.py"
FADA = '"-1002050488946"'          # config.GRUPO_ID["fadadoscupons"]

_EVOLUI = ("_com_midia(Decisao(EVOLUIR, \"EVOLUI\", novo_score=score, exigir_imagem=fato_midia, "
           "permite_substituir=True, na_janela=na_janela, score_atual=score_atual))")

# (arquivo, trecho original — exatamente uma ocorrência, sabotagem, garantia)
MUTACOES = [
    # 1. a Fada recebe prioridade
    (DE, "    # ── DECISÃO 1: score MAIOR → evolui (edita; fallback substitui) ──\n",
     f"    if str(norm.chat) == {FADA} and tem_orcamento:\n        return {_EVOLUI}\n"
     "    # ── DECISÃO 1: score MAIOR → evolui (edita; fallback substitui) ──\n",
     "Fada prioritária na decisão (substitui)"),
    (SC, "    return score\n\n\n# ── Escala de score",
     f"    return score + (1 if str(norm.chat) == {FADA} else 0)\n\n\n# ── Escala de score",
     "Fada prioritária no score (+1)"),
    # 2. fonte não autorizada é bloqueada
    (AP, "    para_cupons = espelho_cupons.vai_para_cupons(\n"
         "        ofertas if exibidas is None else exibidas)\n",
     "    para_cupons = espelho_cupons.vai_para_cupons(\n"
     f"        ofertas if exibidas is None else exibidas) and str(norm.chat) == {FADA}\n",
     "canal de cupons só para a Fada"),
    (OP, "    pedido = transitorio.abrir()\n",
     f"    if str(bruta.chat) != {FADA}:\n        return\n    pedido = transitorio.abrir()\n",
     "só a Fada publica"),
    # 3. posterior substitui a primeira sem mudança real
    (DE, "    if score_cmp > score_atual:\n",
     "    if score_cmp >= score_atual:\n",
     "score igual substitui"),
    (DE, '    return _com_midia(Decisao(IGNORAR, "SCORE_NAO_EVOLUI",\n',
     f'    return {_EVOLUI}\n    return _com_midia(Decisao(IGNORAR, "SCORE_NAO_EVOLUI",\n',
     "a mais nova sempre substitui"),
    # 4. duplicidade entre fontes gera duas publicações
    (PB, "        msg_id_rel = familia.post_da_familia(ofertas, dest_fix, destinos,\n",
     "        msg_id_rel = (lambda *a, **k: None)(ofertas, dest_fix, destinos,\n",
     "outra fonte não acha a família (2 posts)"),
    # 5. produto com cupom entra
    (EC, "    return segmento in _ESPECIES_DO_CANAL\n",
     "    return segmento in _ESPECIES_DO_CANAL or segmento is None\n",
     "produto entra no canal de cupons"),
    # 6. live sozinha entra
    (EC, "    return bool(proprias) and all(_da_linha(k) for k in proprias)\n",
     "    return bool(ancoras) and all(_da_linha(k) for k in proprias)\n",
     "live sozinha entra"),
    # 7. campanha válida resgatada na live é bloqueada
    (EC, "    proprias = [k for k in ancoras if not familia.eh_chave_container(k)]\n",
     "    proprias = ancoras\n",
     "resgate na live bloqueado"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def _rodar(tmp: str, env: dict) -> tuple:
    """(todos verdes?, resumo por arquivo)."""
    verdes, partes = True, []
    for t in TESTES:
        p = subprocess.run([sys.executable, t], cwd=tmp, capture_output=True,
                           text=True, timeout=600, env=env)
        linha = next((l.strip() for l in p.stdout.splitlines() if "TESTES:" in l), "")
        verdes = verdes and p.returncode == 0
        partes.append(f"{os.path.basename(t)[5:-3]}: {linha.replace('TESTES: ', '') or p.returncode}")
    return verdes, " | ".join(partes)


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    vivas = 0
    with tempfile.TemporaryDirectory(prefix="mutacoes_vencedor_") as tmp:
        _copiar(tmp)
        # ÂNCORAS primeiro: todas existem e são únicas, ou nada roda.
        ruins = []
        for arquivo, original, _sab, garantia in MUTACOES:
            n = open(os.path.join(tmp, arquivo), encoding="utf-8").read().count(original)
            if n != 1:
                ruins.append(f"ÂNCORA {n}x  {garantia} ({arquivo})")
        print(f"ÂNCORAS: {len(MUTACOES) - len(ruins)}/{len(MUTACOES)} únicas")
        if ruins:
            print("\n".join(ruins))
            return 1
        # BASE: sem mutação, os testes têm de passar.
        verdes, resumo = _rodar(tmp, env)
        if not verdes:
            print(f"BASE VERMELHA — mutações não rodam: {resumo}")
            return 2
        print(f"BASE VERDE  {resumo}\n")
        for arquivo, original, sabotagem, garantia in MUTACOES:
            caminho = os.path.join(tmp, arquivo)
            fonte = open(caminho, encoding="utf-8").read()
            open(caminho, "w", encoding="utf-8").write(fonte.replace(original, sabotagem))
            try:
                verdes, resumo = _rodar(tmp, env)
                vivas += 1 if verdes else 0
                print(f"{'VIVA!' if verdes else 'MORTA'}  {garantia:45s} {resumo}")
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
    print(f"\nMUTAÇÕES: {len(MUTACOES) - vivas}/{len(MUTACOES)} mortas")
    return 0 if vivas == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
