"""
Mutações do CÓDIGO MORTO (MR-C) — relatório reproduzível.

Cada sabotagem desfaz uma garantia da remoção e roda
tests/test_codigo_morto.py, que tem de falhar NA CHECAGEM DECLARADA:
  · M01 — um símbolo removido (F01–F03) volta a existir, inclusive pela
    reexportação da fachada database;
  · M02 — um nome VIVO de logger, database ou database_comentarios some
    ou muda de nome, e algum consumidor do repositório deixaria de
    resolver.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM; TIMEOUT e ERRO à
parte, nunca contam como detecção; VIVA = passou. Saída 0 só com TODAS em
GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada. Sem cache de bytecode. Fora de scripts/testes.sh. Uso:

    python tests/mutacoes_codigo_morto.py

Saída 0 = âncoras únicas, base verde e todas em GARANTIA; 1 = alguma
OUTRA_CHECAGEM, VIVA, TIMEOUT ou ERRO, ou âncora ausente/repetida;
2 = base vermelha.
"""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _desfecho import GARANTIA, PASSA, executar, julgar, linha_resumo  # noqa: E402

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
T = "tests/test_codigo_morto.py"
_IDADE = "def _idade_str(date) -> str:\n"
_DONO = "def db_comentario_dono(dest: int) -> Optional[str]:\n"
_REEXP = "from database_manutencao import db_limpar\n"

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── M01: o que saiu não volta
    ("logger.py", _IDADE, "def _ts_str(date) -> str:\n    return \"-\"\n\n\n" + _IDADE,
     T, ":: M01.removidos_ausentes ::", "F01 logger._ts_str volta"),
    ("database.py", _REEXP, _REEXP + "_db_count_links = db_limpar\n",
     T, ":: M01.removidos_ausentes ::", "F02 reexportação em database volta"),
    ("database_manutencao.py", "def db_limpar():\n",
     "def _db_count_links() -> int:\n    return 0\n\n\ndef db_limpar():\n",
     T, ":: M01.removidos_ausentes ::", "F02 database_manutencao._db_count_links volta"),
    ("database_comentarios.py", _DONO,
     "def db_comentario_de_post(dest: int):\n    return None\n\n\n" + _DONO,
     T, ":: M01.removidos_ausentes ::", "F03 db_comentario_de_post volta"),
    # ── M02: nenhum consumidor quebra
    ("database.py", _REEXP, "",
     T, ":: M02.consumidores_resolvem ::", "database deixa de reexportar db_limpar"),
    ("logger.py", _IDADE, "def _idade_str_x(date) -> str:\n",
     T, ":: M02.consumidores_resolvem ::", "logger._idade_str muda de nome"),
    ("database_comentarios.py", "def db_comentario_reservar(",
     "def db_comentario_reservar_x(",
     T, ":: M02.consumidores_resolvem ::", "db_comentario_reservar muda de nome"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def _roda(tmp: str, teste: str, env: dict):
    return executar(teste, tmp, env, 300)


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_codigo_morto_") as tmp:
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
