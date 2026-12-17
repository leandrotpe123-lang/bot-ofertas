"""
Mutações da FRONTEIRA DA MONTAGEM (o contrato de saída e quem renderiza):
relatório reproduzível das garantias de tests/test_fronteira_montagem.py.

Cada sabotagem quebra UMA garantia: na produção só quem monta (o
orquestrador e a publicação) importa a montagem, em qualquer forma
(import, `from pipeline import`, relativo, importlib, alias de
import_module, dentro de função);
a saída importa o contrato, e o objeto é o MESMO em todos; o contrato é
folha (só a biblioteca padrão) e só dados; a montagem não define o
contrato; o formato é o de e7e1fc9 e as anotações da saída resolvem;
importados sozinhos, o contrato, a saída e quem chega a ela não carregam
a renderização; e o processo da produção vê a mesma classe, que montar()
constrói com a imagem ainda None. Cada uma roda
tests/test_fronteira_montagem.py, que tem de falhar NA CHECAGEM
DECLARADA.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_fronteira_montagem.py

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
C = "pipeline/mensagem_montada.py"
MO = "pipeline/montagem.py"
SA = "pipeline/saida.py"
T = "tests/test_fronteira_montagem.py"
_DO_CONTRATO = "from pipeline.mensagem_montada import MensagemMontada\n"
_TYPING = "from typing import Dict\n"
_ULTIMO_CAMPO = "    msg_id_origem: int\n"
_COPIA_DA_CLASSE = (
    "from dataclasses import dataclass\n"
    "from typing import Dict\n\n\n"
    "@dataclass\n"
    "class MensagemMontada:\n"
    "    msg_id:        int\n"
    "    chat:          str\n"
    "    plat:          str\n"
    "    sku:           str\n"
    "    texto:         str\n"
    "    imagem:        object\n"
    "    mapa:          Dict[str, str]\n"
    "    msg_id_origem: int\n\n\n")
_SUBCLASSE = (
    "from pipeline.mensagem_montada import MensagemMontada as _Contrato\n\n\n"
    "class MensagemMontada(_Contrato):\n"
    "    pass\n\n\n")

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── só quem monta importa a montagem, em qualquer forma
    (SA, _DO_CONTRATO,
     _DO_CONTRATO + "\n\ndef _remontar(norm):\n"
     "    from pipeline import montagem\n"
     "    return montagem.montar(norm)\n",
     T, ":: M01.so_quem_monta_importa_a_montagem ::", "saida, `from pipeline import` dentro de função"),
    ("pipeline/convergencia.py", "import globals as g\n",
     "import globals as g\nimport pipeline.montagem  # noqa: F401\n",
     T, ":: M01.so_quem_monta_importa_a_montagem ::", "convergencia, `import pipeline.montagem`"),
    ("pipeline/espelho_cupons.py",
     "def _url_do_canal(url: str) -> bool:\n"
     '    """A URL (canônica, já afiliada) é campanha da loja na linha da Fada?"""\n',
     "def _url_do_canal(url: str) -> bool:\n"
     '    """A URL (canônica, já afiliada) é campanha da loja na linha da Fada?"""\n'
     "    from . import montagem  # noqa: F401\n",
     T, ":: M01.so_quem_monta_importa_a_montagem ::", "espelho_cupons, relativo dentro de função"),
    ("pipeline/post_apagado.py", "def _fontes(mid: int) -> frozenset:\n",
     "def _fontes(mid: int) -> frozenset:\n"
     "    import importlib\n"
     '    importlib.import_module(".montagem", "pipeline")\n',
     T, ":: M01.so_quem_monta_importa_a_montagem ::", "post_apagado, importlib relativo em função"),
    ("pipeline/comentarios.py", "from typing import Optional\n",
     "from typing import Optional\n"
     "from importlib import import_module as carregar\n\n\n"
     "def _recarregar_montagem():\n"
     '    return carregar("pipeline.montagem")\n',
     T, ":: M01.so_quem_monta_importa_a_montagem ::", "comentarios, alias de import_module em função"),
    # ── a saída usa o contrato, e o objeto é o mesmo
    (SA, _DO_CONTRATO, "from pipeline.montagem import MensagemMontada\n",
     T, ":: M02.saida_usa_o_contrato ::", "saida volta a importar da montagem"),
    (SA, _DO_CONTRATO, _SUBCLASSE,
     T, ":: M02.mesmo_objeto_do_contrato ::", "saida usa uma subclasse (outro objeto)"),
    # ── o contrato é folha e só dados
    (C, _TYPING,
     _TYPING + "\nfrom pipeline.mensagem_normalizada import MensagemNormalizada  # noqa: F401\n",
     T, ":: M03.contrato_folha ::", "o contrato não importa do projeto"),
    (C, _TYPING, _TYPING + "\nimport telethon  # noqa: F401\n",
     T, ":: M03.contrato_folha ::", "o contrato só usa a biblioteca padrão"),
    (C, _ULTIMO_CAMPO,
     _ULTIMO_CAMPO + "\n\ndef imagem_de(montada):\n    return montada.imagem\n",
     T, ":: M03.contrato_so_dados ::", "o contrato não ganha função"),
    (C, _TYPING, _TYPING + "\n_ENVIADAS = {}\n",
     T, ":: M03.contrato_so_dados ::", "o contrato não guarda estado"),
    # ── a montagem não define o contrato
    (MO, _DO_CONTRATO, _COPIA_DA_CLASSE,
     T, ":: M04.montagem_nao_define_o_contrato ::", "a montagem não volta a definir a classe"),
    # ── o formato de e7e1fc9 e as anotações
    (C, "    imagem:        object\n", "    imagem:        bytes\n",
     T, ":: M05.formato_do_contrato ::", "os tipos dos campos não mudam"),
    (C, _ULTIMO_CAMPO, "    msg_id_origem: int = 0\n",
     T, ":: M05.formato_do_contrato ::", "nenhum campo ganha padrão"),
    (C, "@dataclass\nclass MensagemMontada:\n", "@dataclass(frozen=True)\nclass MensagemMontada:\n",
     T, ":: M05.formato_do_contrato ::", "os parâmetros da dataclass não mudam"),
    (SA, _DO_CONTRATO,
     "from typing import TYPE_CHECKING\n\nif TYPE_CHECKING:\n    " + _DO_CONTRATO,
     T, ":: M05.anotacoes_resolvem ::", "as anotações da saída resolvem em execução"),
    # ── importados sozinhos, sem a renderização
    (C, _TYPING, _TYPING + "\nfrom pipeline import montagem_texto  # noqa: F401\n",
     T, ":: M06.mensagem_montada_sem_a_renderizacao ::", "o contrato não carrega o texto"),
    (SA, "from pipeline import apagados_pelo_worker, canais\n",
     "from pipeline import apagados_pelo_worker, canais\nfrom pipeline import papel  # noqa: F401\n",
     T, ":: M06.saida_sem_a_renderizacao ::", "saida não carrega a renderização"),
    ("pipeline/convergencia.py",
     "from pipeline import espelho_cupons, exclusao, familia, saida, transferencia\n",
     "from pipeline import espelho_cupons, exclusao, familia, saida, transferencia\n"
     "from pipeline import montagem_texto  # noqa: F401\n",
     T, ":: M06.convergencia_sem_a_renderizacao ::", "convergencia não carrega a renderização"),
    ("pipeline/espelho_cupons.py", "from pipeline import canais, familia\n",
     "from pipeline import canais, familia\nfrom pipeline import montagem_imagem  # noqa: F401\n",
     T, ":: M06.espelho_cupons_sem_a_renderizacao ::", "espelho_cupons não carrega a renderização"),
    # ── o processo da produção
    (MO, _DO_CONTRATO, _SUBCLASSE,
     T, ":: M07.main_ve_o_mesmo_contrato ::", "a montagem expõe o MESMO objeto na produção"),
    (MO, "        imagem=None,\n", '        imagem=b"",\n',
     T, ":: M07.main_ve_o_mesmo_contrato ::", "montar() não materializa a imagem"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_fronteira_montagem_") as tmp:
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
