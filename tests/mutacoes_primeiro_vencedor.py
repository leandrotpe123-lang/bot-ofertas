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
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _desfecho import FALHA, PASSA, agregar, executar  # noqa: E402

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
    """(desfecho agregado, resumo por arquivo, a 1ª checagem que falhou em cada
    arquivo que FALHOU) — critério de tests/_desfecho.py: só FALHA explícita
    conta como morte; TIMEOUT e ERRO aparecem à parte. Este executor não tem
    checagem esperada por sabotagem: a prova impressa diz QUAL falhou."""
    execs = [executar(t, tmp, env, 600) for t in TESTES]
    partes = [f"{os.path.basename(e.teste)[5:-3]}: {e.resumo.replace('TESTES: ', '') or e.desfecho}"
              for e in execs]
    prova = [f"{os.path.basename(e.teste)[5:-3]}: {l}" for e in execs if e.desfecho == FALHA
             for l in e.falhas[:1]]
    return agregar(execs), " | ".join(partes), prova


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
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
        desfecho, resumo, prova = _rodar(tmp, env)
        if desfecho != PASSA:
            print(f"BASE VERMELHA ({desfecho}) — mutações não rodam: {resumo}")
            return 2
        print(f"BASE VERDE  {resumo}\n")
        for arquivo, original, sabotagem, garantia in MUTACOES:
            caminho = os.path.join(tmp, arquivo)
            fonte = open(caminho, encoding="utf-8").read()
            open(caminho, "w", encoding="utf-8").write(fonte.replace(original, sabotagem))
            try:
                desfecho, resumo, prova = _rodar(tmp, env)
                rotulo = {FALHA: "MORTA", PASSA: "VIVA!"}.get(desfecho, desfecho)
                contagem[rotulo] = contagem.get(rotulo, 0) + 1
                print(f"{rotulo:7s}  {garantia:45s} {resumo}")
                for l in prova[:2]:
                    print(f"         {l[:120]}")
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
    mortas = contagem.get("MORTA", 0)
    print(f"\nMUTAÇÕES: {mortas}/{len(MUTACOES)} mortas por falha explícita | "
          f"vivas {contagem.get('VIVA!', 0)} | timeout {contagem.get('TIMEOUT', 0)} | "
          f"erro {contagem.get('ERRO', 0)}")
    return 0 if mortas == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
