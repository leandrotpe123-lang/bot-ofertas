"""
Mutações da identidade da LISTA do Mercado Livre — relatório reproduzível.

Garantia (duplicação real de 27/11 e 30/11/2026): a CAMPANHA
(`coupon_campaign_id`) é o destino da lista — páginas diferentes da mesma
campanha são UM post; campanhas diferentes, com o mesmo cupom, continuam
em posts separados. Cada mutação SABOTA um lado disso e roda os testes que
o protegem. A mutação tem de MORRER.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_lista_campanha.py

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
TESTES = ("tests/test_lista_ml_mesma_campanha.py",
          "tests/test_familia_destino.py")
LK = "plataformas/mercadolivre/links.py"
FA = "pipeline/familia.py"

_COM = '        return f"{IDENTIFICADOR}:lista:campanha:{campanha}"\n'

# (arquivo, trecho original — exatamente uma ocorrência, sabotagem, garantia)
MUTACOES = [
    (LK, _COM, '        return f"{IDENTIFICADOR}:lista:{container}:{campanha}"\n',
     "a página volta para a chave (duplica)"),
    (LK, _COM, '        return f"{IDENTIFICADOR}:lista:{container}"\n',
     "campanha ignorada (campanhas juntam)"),
    (LK, _COM, '        return f"{IDENTIFICADOR}:lista:campanha"\n',
     "todas as campanhas viram uma"),
    (LK, "    if campanha:\n" + _COM, "    if True:\n" + _COM,
     "lista sem campanha vira chave vazia"),
    (FA, "    return not do_post or not do_post.isdisjoint(destinos)\n",
     "    return True\n",
     "família aceita qualquer destino"),
    (FA, "    return not do_post or not do_post.isdisjoint(destinos)\n",
     "    return not do_post\n",
     "família recusa todo outro destino"),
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
    with tempfile.TemporaryDirectory(prefix="mutacoes_listacamp_") as tmp:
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
