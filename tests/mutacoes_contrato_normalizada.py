"""
Mutações do CONTRATO DA NORMALIZAÇÃO (MensagemNormalizada em módulo
próprio): relatório reproduzível das garantias de
tests/test_contrato_normalizada.py.

Cada sabotagem quebra UMA garantia da fronteira: a normalização reexportar
o mesmo objeto, o contrato ser folha, os consumidores fora do núcleo
importarem o contrato e não a etapa, os módulos que dependem do contrato
não carregarem a etapa (nem, os puros, o Telegram e o HTTP), e o contrato
continuar o de 3b72bc8 (campos, ordem, tipos, padrões, parâmetros). Cada
uma roda tests/test_contrato_normalizada.py, que tem de falhar NA CHECAGEM
DECLARADA.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_contrato_normalizada.py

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
C = "pipeline/mensagem_normalizada.py"
NZ = "pipeline/normalizacao.py"
T = "tests/test_contrato_normalizada.py"
_DO_CONTRATO = "from pipeline.mensagem_normalizada import MensagemNormalizada\n"
_DA_ETAPA = "from pipeline.normalizacao import MensagemNormalizada\n"

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── a reexportação
    (NZ, _DO_CONTRATO,
     "from pipeline.mensagem_normalizada import MensagemNormalizada as _Contrato\n\n\n"
     "class MensagemNormalizada(_Contrato):\n"
     "    pass\n",
     T, ":: N01.mesmo_objeto ::", "a normalização reexporta o MESMO objeto"),
    (NZ, '    "MensagemNormalizada", "normalizar", "limpar_texto",\n',
     '    "normalizar", "limpar_texto",\n',
     T, ":: N01.continua_no_all_da_normalizacao ::", "o nome continua no __all__ da normalização"),
    # ── o contrato é folha
    (C, "from typing import Dict, List, Tuple\n",
     "from typing import Dict, List, Tuple\n\nimport config  # noqa: F401\n",
     T, ":: N02.imports_do_contrato ::", "o contrato não importa nada do projeto"),
    (C, "from typing import Dict, List, Tuple\n",
     "from typing import Dict, List, Tuple\n\nfrom pipeline.ingestao import MensagemBruta  # noqa: F401\n",
     T, ":: N04.mensagem_normalizada_sem_a_normalizacao ::", "o contrato sozinho não carrega a etapa"),
    # ── os consumidores dependem do contrato, não da etapa
    ("pipeline/natureza.py", _DO_CONTRATO, _DA_ETAPA,
     T, ":: N04.natureza_sem_a_normalizacao ::", "natureza não carrega a etapa"),
    ("pipeline/score.py", _DO_CONTRATO, _DA_ETAPA,
     T, ":: N04.score_sem_a_normalizacao ::", "score não carrega a etapa"),
    # Desde a S3, decisao e midia_politica chegam à escala, não ao score.
    ("pipeline/score_escala.py", "from pipeline.identidade import username_de\n",
     "from pipeline.identidade import username_de\n" + _DA_ETAPA.rstrip("\n") + "  # noqa: F401\n",
     T, ":: N04.decisao_sem_a_normalizacao ::", "decisao (pela escala) não carrega a etapa"),
    ("pipeline/montagem_texto.py", _DO_CONTRATO, _DA_ETAPA,
     T, ":: N05.montagem_texto_sem_telegram_e_http ::", "montagem_texto importa sem Telegram e HTTP"),
    ("pipeline/montagem_imagem.py", _DO_CONTRATO, _DA_ETAPA,
     T, ":: N04.montagem_imagem_sem_a_normalizacao ::", "montagem_imagem não carrega a etapa"),
    ("pipeline/montagem.py", _DO_CONTRATO, _DA_ETAPA,
     T, ":: N04.montagem_sem_a_normalizacao ::", "montagem não carrega a etapa"),
    # Desde a S4, saida chega ao contrato da montagem (MensagemMontada), não
    # à montagem.
    ("pipeline/mensagem_montada.py", "from typing import Dict\n",
     "from typing import Dict\n\n" + _DA_ETAPA.rstrip("\n") + "  # noqa: F401\n",
     T, ":: N04.saida_sem_a_normalizacao ::", "saida (pelo contrato da montagem) não carrega a etapa"),
    ("pipeline/enriquecimento.py", _DO_CONTRATO, _DA_ETAPA,
     T, ":: N03.enriquecimento_usa_o_contrato ::", "enriquecimento importa o contrato"),
    ("pipeline/deduplicacao.py", _DO_CONTRATO, _DA_ETAPA,
     T, ":: N03.so_o_nucleo_pela_normalizacao ::", "fora do núcleo, ninguém pela normalização"),
    # ── o contrato é o de 3b72bc8
    (C, '    texto_analise:     str          = "" \n',
     '    texto_analise:     str          = " "\n',
     T, ":: N06.campos_ordem_tipos_e_padroes ::", "os padrões dos campos não mudam"),
    (C, "    msg_id:            int\n    chat:              str\n",
     "    chat:              str\n    msg_id:            int\n",
     T, ":: N06.campos_ordem_tipos_e_padroes ::", "a ordem dos campos (construção posicional)"),
    (C, "    ids_globais:       List[str]    = field(default_factory=list)\n",
     "    ids_globais:       List[str]    = field(default_factory=tuple)\n",
     T, ":: N06.campos_ordem_tipos_e_padroes ::", "a fábrica do padrão das listas"),
    (C, "    is_override:       bool         = False\n",
     "",
     T, ":: N06.campos_ordem_tipos_e_padroes ::", "nenhum campo some"),
    (C, "@dataclass\nclass MensagemNormalizada:\n",
     "@dataclass(frozen=True)\nclass MensagemNormalizada:\n",
     T, ":: N06.parametros_da_dataclass ::", "os parâmetros da dataclass não mudam"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_contrato_") as tmp:
        _copiar(tmp)
        for arquivo, original, _, _, _, garantia in MUTACOES:
            n = open(os.path.join(tmp, arquivo), encoding="utf-8").read().count(original)
            if n != 1:
                print(f"ÂNCORA?  {garantia} — o trecho aparece {n}x em {arquivo}")
                return 1
        print(f"ÂNCORAS  {len(MUTACOES)}/{len(MUTACOES)} únicas")
        for teste in sorted({m[3] for m in MUTACOES}):
            e = executar(teste, tmp, env, 300)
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
                e = executar(teste, tmp, env, 300)
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
            rotulo, prova = julgar([e], [marca])
            contagem[rotulo] = contagem.get(rotulo, 0) + 1
            print(f"{rotulo:14s}  {garantia:48s} rc={e.rc} {e.duracao_s:.1f}s")
            print(f"                {(prova or [e.motivo or e.resumo])[0][:150]}")
    print("\n" + linha_resumo(contagem, len(MUTACOES)))
    return 0 if contagem.get(GARANTIA, 0) == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
