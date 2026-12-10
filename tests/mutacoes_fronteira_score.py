"""
Mutações da FRONTEIRA DO SCORE (o cálculo do conteúdo e a escala de
comparação): relatório reproduzível das garantias de
tests/test_fronteira_score.py.

Cada sabotagem quebra UMA garantia: na produção só o enriquecimento importa
o score (em qualquer forma: import, `from pipeline import`, relativo,
importlib, dentro de função); decisao, midia_politica e
publicacao_aplicadores importam da escala, e o MESMO objeto; o contrato
público do score continua (reexportação) e as versões gravadas no banco
não mudam; score.py não define a escala, não lê o grupo de origem e não
volta a pesar mídia; a escala não depende do cálculo; importados sozinhos,
os consumidores e a escala não carregam o cálculo; e o processo da
produção vê a mesma escala em todos. Cada uma roda
tests/test_fronteira_score.py, que tem de falhar NA CHECAGEM DECLARADA.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_fronteira_score.py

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
T = "tests/test_fronteira_score.py"
SC = "pipeline/score.py"
ES = "pipeline/score_escala.py"
DE = "pipeline/decisao.py"
MP = "pipeline/midia_politica.py"
AP = "pipeline/publicacao_aplicadores.py"

_DE_IMPORT = "from pipeline.score_escala import V_LEGADO, score_na_escala\n"
_MP_IMPORT = "from pipeline.score_escala import midia_ruim\n"
_AP_IMPORT = "from pipeline.score_escala import V_CONTEUDO\n"
_DE_VERSAO = '    versao_post = estado.get("score_versao") or V_LEGADO\n'
_SC_REEXPORTA = ("from pipeline.score_escala import (  # noqa: F401\n"
                 "    V_CONTEUDO, V_LEGADO, midia_ruim, score_na_escala)\n")
_SC_INICIO = "    texto = norm.texto_limpo\n    score = 0\n"
_ES_IDENTIDADE = "from pipeline.identidade import username_de\n"

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── E01: só o enriquecimento importa o score, em qualquer forma
    (DE, _DE_VERSAO,
     "    from pipeline import score as _sc  # noqa: F401\n" + _DE_VERSAO,
     T, ":: E01.so_o_enriquecimento_importa_o_score ::",
     "decisao, dentro de função: from pipeline import score"),
    (AP, _AP_IMPORT,
     _AP_IMPORT + "from .score import V_CONTEUDO as _V  # noqa: F401\n",
     T, ":: E01.so_o_enriquecimento_importa_o_score ::",
     "aplicadores, import relativo"),
    ("pipeline/reativacao.py", "    if not texto:\n        return False\n",
     "    import importlib\n    importlib.import_module(\"pipeline.score\")\n"
     "    if not texto:\n        return False\n",
     T, ":: E01.so_o_enriquecimento_importa_o_score ::",
     "outro módulo, importlib dentro de função"),
    ("pipeline/vida_oferta.py", "VIDA_OFERTA_S = 60 * 60 ",
     "import pipeline.score  # noqa: F401,E402\n\nVIDA_OFERTA_S = 60 * 60 ",
     T, ":: E01.so_o_enriquecimento_importa_o_score ::",
     "outro módulo, import pipeline.score"),
    # ── E02: os consumidores importam da escala, e o MESMO objeto
    (DE, _DE_IMPORT, "from pipeline.score import V_LEGADO, score_na_escala\n",
     T, ":: E02.decisao_usa_a_escala ::", "decisao volta pelo score"),
    (MP, _MP_IMPORT, "from pipeline.score import midia_ruim\n",
     T, ":: E02.midia_politica_usa_a_escala ::", "midia_politica volta pelo score"),
    (AP, _AP_IMPORT, "from pipeline.score import V_CONTEUDO\n",
     T, ":: E02.publicacao_aplicadores_usa_a_escala ::", "aplicadores voltam pelo score"),
    (MP, _MP_IMPORT,
     _MP_IMPORT + "import config as _cfg  # noqa: E402\n"
     "from pipeline.identidade import username_de as _u  # noqa: E402\n\n\n"
     "def midia_ruim(chat):  # noqa: F811 — cópia de mesmo comportamento\n"
     "    return _u(chat) in _cfg._GRUPOS_IMG_RUIM\n",
     T, ":: E02.mesmo_objeto_da_escala ::", "midia_politica com cópia do predicado"),
    # ── E03: contrato público do score e versões gravadas no banco
    (SC, _SC_REEXPORTA, "",
     T, ":: E03.contrato_publico_do_score ::", "a reexportação é apagada"),
    (ES, "V_CONTEUDO = 2\n", "V_CONTEUDO = 3\n",
     T, ":: E03.versoes_gravadas_no_banco ::", "a versão gravada muda de valor"),
    # ── E04: o score só calcula o conteúdo
    (SC, _SC_REEXPORTA,
     _SC_REEXPORTA + "from pipeline.score_escala import midia_ruim as _da_escala  # noqa: E402\n\n\n"
     "def midia_ruim(chat: str) -> bool:  # noqa: F811\n"
     "    return _da_escala(chat)\n",
     T, ":: E04.score_nao_define_a_escala ::", "o score volta a definir midia_ruim"),
    (SC, _SC_INICIO,
     _SC_INICIO + "    from pipeline.identidade import username_de\n"
     "    if username_de(norm.chat) in __import__(\"config\")._GRUPOS_IMG_RUIM:\n"
     "        score -= 1\n",
     T, ":: E04.score_nao_le_o_grupo_de_origem ::", "o grupo de origem volta a pesar"),
    (SC, _SC_INICIO,
     _SC_INICIO + "    if norm.tem_midia and not midia_ruim(norm.chat):\n"
     "        score += 2\n",
     T, ":: E04.calculo_sem_peso_de_midia ::", "o peso de mídia volta ao cálculo"),
    # ── E05: a escala não depende do cálculo
    (ES, "    if not tem_midia:\n        return 0\n",
     "    from pipeline import score as _sc  # noqa: F401\n"
     "    if not tem_midia:\n        return 0\n",
     T, ":: E05.escala_so_importa_config_e_identidade ::",
     "a escala importa o score dentro de função"),
    # ── E06: importados sozinhos, sem o cálculo
    (ES, _ES_IDENTIDADE,
     _ES_IDENTIDADE + "from pipeline.mensagem_normalizada import MensagemNormalizada  # noqa: F401\n",
     T, ":: E06.score_escala_sem_o_calculo ::", "a escala carrega o contrato da normalização"),
    (MP, _MP_IMPORT, _MP_IMPORT + "import pipeline.natureza  # noqa: F401,E402\n",
     T, ":: E06.midia_politica_sem_o_calculo ::", "midia_politica carrega a natureza"),
    (DE, _DE_IMPORT, _DE_IMPORT + "import pipeline.mensagem_normalizada  # noqa: F401\n",
     T, ":: E06.decisao_sem_o_calculo ::", "decisao carrega o contrato da normalização"),
    (AP, _AP_IMPORT, _AP_IMPORT + "import pipeline.enriquecimento  # noqa: F401\n",
     T, ":: E06.publicacao_aplicadores_sem_o_calculo ::",
     "aplicadores carregam o score pelo enriquecimento"),
    # ── E07: o processo da produção vê a mesma escala
    (DE, _DE_IMPORT,
     _DE_IMPORT + "_sne = score_na_escala\n\n\n"
     "def score_na_escala(*a, **k):  # noqa: F811 — embrulho de mesmo resultado\n"
     "    return _sne(*a, **k)\n",
     T, ":: E07.main_ve_a_mesma_escala ::", "decisao embrulha a projeção"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_fronteira_score_") as tmp:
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
            print(f"{rotulo:14s}  {garantia:52s} rc={e.rc} {e.duracao_s:.1f}s")
            print(f"                {(prova or [e.motivo or e.resumo])[0][:150]}")
    print("\n" + linha_resumo(contagem, len(MUTACOES)))
    return 0 if contagem.get(GARANTIA, 0) == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
