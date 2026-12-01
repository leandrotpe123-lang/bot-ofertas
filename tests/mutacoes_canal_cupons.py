"""
Mutações do canal de cupons "tudo menos produto" — relatório reproduzível.

Cada mutação SABOTA uma garantia da frente "o canal de cupons segue a linha
da Fada dos Cupons: cupom e campanha da loja passam; produto, live,
vitrine/busca e site fora de loja não" (pedidos do dono, 29 e 30/11/2026) e roda os testes que a protegem. A mutação tem de MORRER (algum
teste falha). Uma mutação VIVA é uma garantia que nenhum teste protege.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_canal_cupons.py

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
TESTES = ("tests/test_cupons_campanhas.py",
          "tests/test_espelho_cupons.py",
          "tests/test_encontro_por_destino.py")
EC = "pipeline/espelho_cupons.py"

# (arquivo, trecho original — exatamente uma ocorrência, sabotagem, garantia)
MUTACOES = [
    (EC, "    return _aberto and _eh_do_canal(chaves)\n",
     "    return _aberto and eh_identidade_cupom(chaves)\n",
     "volta a regra antiga (só cupom)"),
    (EC, "    ancoras = [k for k in chaves if _segmento(k) not in _FATOS_EXIBIDOS]\n",
     "    ancoras = [k for k in chaves if _segmento(k) not in _FATOS_EXIBIDOS\n"
     "               and _segmento(k) is not None]\n",
     "produto é ignorado (campanha com produto passa)"),
    (EC, "    ancoras = [k for k in chaves if _segmento(k) not in _FATOS_EXIBIDOS]\n",
     "    ancoras = list(chaves)\n",
     "fato exibido passa a decidir"),
    (EC, "    return bool(proprias) and all(_da_linha(k) for k in proprias)\n",
     "    return bool(proprias)\n",
     "fora da linha passa (espécie, vitrine, live…)"),
    (EC, "    return bool(proprias) and all(_da_linha(k) for k in proprias)\n",
     "    return all(_da_linha(k) for k in proprias)\n",
     "post só com fato ou só com a live passa"),
    (EC, "    proprias = [k for k in ancoras if not familia.eh_chave_container(k)]\n",
     "    proprias = ancoras\n",
     "a live (container) passa a decidir"),
    (EC, "    if eh_identidade_cupom(chaves):\n        return True                       # composição de cupom: o de sempre\n",
     "",
     "cupom de sempre deixa de ter prioridade"),
    (EC, '_ESPECIES_DO_CANAL = frozenset({"cup", "cupb", "dest", "camp", "cash", "url", "txt"})\n',
     '_ESPECIES_DO_CANAL = frozenset({"cup", "cupb", "dest", "camp", "cash", "txt"})\n',
     "lista fechada perde url (PSP)"),
    (EC, '_ESPECIES_DO_CANAL = frozenset({"cup", "cupb", "dest", "camp", "cash", "url", "txt"})\n',
     '_ESPECIES_DO_CANAL = frozenset({"cup", "cupb", "dest", "camp", "cash", "url", "txt", "nova"})\n',
     "lista fechada ganha espécie fora do núcleo"),
    (EC, '_FATOS_EXIBIDOS = frozenset({"link", "cupt"})\n',
     '_FATOS_EXIBIDOS = frozenset({"link"})\n',
     "lista de fatos perde o código escrito"),
    (EC, "    if len(partes) == 2 and partes[1] in _ESPECIES_DO_CANAL:\n        return partes[1]\n",
     "",
     "cashback sem percentual some"),
    (EC, '            if len(partes) >= 3 and partes[0] == "promotion" and partes[1] == "psp":\n',
     "            if False:\n",
     "PSP da Amazon barrado"),
    (EC, "            return (len(partes) == 1 and partes[0].lower() not in _AMAZON_NAVEGACAO\n"
         "                    and not filtros)\n",
     "            return len(partes) == 1 and partes[0].lower() not in _AMAZON_NAVEGACAO\n",
     "página da Amazon com filtro passa"),
    (EC, "            return (len(partes) == 1 and partes[0].lower() not in _AMAZON_NAVEGACAO\n",
     "            return (len(partes) == 1\n",
     "produto/vitrine da Amazon sem filtro passa"),
    (EC, "        if host in _AMAZON:\n",
     '        if "amazon" in host:\n',
     "outro domínio da Amazon passa"),
    (EC, '            return len(partes) >= 2 and partes[0] == "m"\n',
     "            return True\n",
     "qualquer página da Shopee passa"),
    (EC, "        return False\n    except Exception:                                  # noqa: BLE001\n        return False\n",
     "        return True\n    except Exception:                                  # noqa: BLE001\n        return False\n",
     "site fora de loja passa"),
    (EC, "    if not (_tem_mensagem(msg_id_dest) or _eh_do_canal(db_exibida(msg_id_dest))):\n",
     "    if not (_tem_mensagem(msg_id_dest) or eh_identidade_cupom(db_exibida(msg_id_dest))):\n",
     "reconciliação pedida com a regra antiga"),
    (EC, "    cupom = _eh_do_canal(db_exibida(mid))\n",
     "    cupom = eh_identidade_cupom(db_exibida(mid))\n",
     "reconciliação aplicada com a regra antiga"),
    (EC, "    return _aberto and _eh_do_canal(chaves)\n",
     "    return _eh_do_canal(chaves)\n",
     "canal desligado deixa de ser inerte"),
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
    with tempfile.TemporaryDirectory(prefix="mutacoes_cupons_") as tmp:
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
