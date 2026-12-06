"""
Mutações da FRONTEIRA DA NORMALIZAÇÃO (o orquestrador é o único cliente da
etapa): relatório reproduzível das garantias de
tests/test_fronteira_normalizacao.py.

Cada sabotagem quebra UMA garantia: só o orquestrador importa a etapa (em
qualquer forma: import, `from pipeline import`, relativo, importlib, dentro
de função), o núcleo (identidade_oferta, publicacao) importa a classe do
contrato e o MESMO objeto, as anotações do núcleo resolvem para ele, os
módulos depois da etapa não carregam a transformação nem a leitura da
fonte, a identidade da oferta e o enriquecimento importam sem Telegram e
HTTP, e o processo da produção continua carregando a etapa no boot. Cada
uma roda tests/test_fronteira_normalizacao.py, que tem de falhar NA
CHECAGEM DECLARADA.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_fronteira_normalizacao.py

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
IO = "pipeline/identidade_oferta.py"
PB = "pipeline/publicacao.py"
EN = "pipeline/enriquecimento.py"
DD = "pipeline/deduplicacao.py"
T = "tests/test_fronteira_normalizacao.py"
_DO_CONTRATO = "from pipeline.mensagem_normalizada import MensagemNormalizada\n"
_DA_ETAPA = "from pipeline.normalizacao import MensagemNormalizada\n"


def _junto(linha: str) -> str:
    """O import do contrato fica; `linha` entra logo depois dele."""
    return _DO_CONTRATO + linha + "\n"


# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── F01: só o orquestrador importa a etapa, em qualquer forma
    (PB, "def _container_de(norm: Optional[MensagemNormalizada], ofertas: list) -> str:\n",
     "def _container_de(norm: Optional[MensagemNormalizada], ofertas: list) -> str:\n"
     "    from pipeline import normalizacao  # noqa: F401\n",
     T, ":: F01.so_o_orquestrador_importa_a_etapa ::", "F01 `from pipeline import`, dentro de função"),
    ("pipeline/montagem.py", _DO_CONTRATO, _junto("import pipeline.normalizacao  # noqa: F401"),
     T, ":: F01.so_o_orquestrador_importa_a_etapa ::", "F01 `import pipeline.normalizacao`, fora do núcleo"),
    ("pipeline/natureza.py", _DO_CONTRATO, _junto("from .normalizacao import normalizar  # noqa: F401"),
     T, ":: F01.so_o_orquestrador_importa_a_etapa ::", "F01 import relativo"),
    (DD, _DO_CONTRATO, _junto("import importlib\n_ETAPA = importlib.import_module(\"pipeline.normalizacao\")"),
     T, ":: F01.so_o_orquestrador_importa_a_etapa ::", "F01 importlib.import_module"),
    # ── F02: o núcleo usa o contrato, o mesmo objeto, e as anotações resolvem
    (IO, _DO_CONTRATO, _DA_ETAPA,
     T, ":: F02.identidade_oferta_usa_o_contrato ::", "F02 identidade_oferta volta pela etapa"),
    (PB, _DO_CONTRATO, _DA_ETAPA,
     T, ":: F02.publicacao_usa_o_contrato ::", "F02 publicacao volta pela etapa"),
    (PB, _DO_CONTRATO,
     "from pipeline.mensagem_normalizada import MensagemNormalizada as _Contrato\n\n\n"
     "class MensagemNormalizada(_Contrato):\n"
     "    pass\n",
     T, ":: F02.mesmo_objeto_no_nucleo ::", "F02 publicacao com cópia da classe"),
    (IO, _DO_CONTRATO, "",
     T, ":: F02.anotacoes_do_nucleo_resolvem ::", "F02 identidade_oferta sem o import (\"não usado\")"),
    (PB, _DO_CONTRATO, "",
     T, ":: F02.anotacoes_do_nucleo_resolvem ::", "F02 publicacao sem o import (\"não usado\")"),
    # ── F03: depois da etapa, sem a transformação
    (IO, _DO_CONTRATO, _DA_ETAPA,
     T, ":: F03.identidade_oferta_sem_a_transformacao ::", "F03 identidade_oferta carrega a etapa"),
    (PB, _DO_CONTRATO, _DA_ETAPA,
     T, ":: F03.publicacao_sem_a_transformacao ::", "F03 publicacao carrega a etapa"),
    (EN, _DO_CONTRATO, _junto("import utils.url_resolver  # noqa: F401"),
     T, ":: F03.enriquecimento_sem_a_transformacao ::", "F03 enriquecimento carrega o resolvedor"),
    (DD, _DO_CONTRATO, _junto("import utils.encurtador  # noqa: F401"),
     T, ":: F03.deduplicacao_sem_a_transformacao ::", "F03 deduplicacao carrega o encurtador"),
    # ── F04: sem a leitura da fonte
    (IO, _DO_CONTRATO, _junto("import pipeline.normalizacao_identidade  # noqa: F401"),
     T, ":: F04.identidade_oferta_sem_a_leitura_da_fonte ::", "F04 identidade_oferta carrega a leitura"),
    (EN, _DO_CONTRATO, _junto("from pipeline.ingestao import MensagemBruta  # noqa: F401"),
     T, ":: F04.enriquecimento_sem_a_leitura_da_fonte ::", "F04 enriquecimento carrega a ingestão"),
    (DD, _DO_CONTRATO, _junto("import pipeline.normalizacao_texto  # noqa: F401"),
     T, ":: F04.deduplicacao_sem_a_leitura_da_fonte ::", "F04 deduplicacao carrega a leitura"),
    # ── F05: identidade e enriquecimento sem Telegram e HTTP
    (IO, _DO_CONTRATO, _junto("import aiohttp  # noqa: F401"),
     T, ":: F05.identidade_oferta_sem_telegram_e_http ::", "F05 identidade_oferta importa aiohttp"),
    (EN, _DO_CONTRATO, _junto("import telethon  # noqa: F401"),
     T, ":: F05.enriquecimento_sem_telegram_e_http ::", "F05 enriquecimento importa telethon"),
    # ── F06: a produção carrega a etapa no boot, pelo orquestrador
    ("pipeline/orchestrator_pipeline.py", "from pipeline.normalizacao import normalizar\n",
     "async def normalizar(*a, **k):\n"
     "    from pipeline.normalizacao import normalizar as _n\n"
     "    return await _n(*a, **k)\n",
     T, ":: F06.main_carrega_a_etapa_no_boot ::", "F06 o orquestrador adia a etapa"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_fronteira_") as tmp:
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
