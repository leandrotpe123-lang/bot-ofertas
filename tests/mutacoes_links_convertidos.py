"""
Mutações do cache de links convertidos — relatório reproduzível.

Cada mutação SABOTA uma garantia da frente "links convertidos sem prazo,
só convertidos" (pedido do dono, 29/11/2026) e roda os testes que a
protegem. A mutação tem de MORRER (algum teste falha). Uma mutação VIVA é
uma garantia que nenhum teste protege.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_links_convertidos.py

Saída 0 = base verde e todas mortas; 1 = alguma viva ou âncora que não
existe (ou repete); 2 = base vermelha (nada do relatório valeria).
"""
import os
import shutil
import subprocess
import sys
import tempfile

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TESTES = ("tests/test_links_convertidos_permanentes.py",
          "tests/test_shopee_fixos.py",
          "tests/test_amazon_cache_so_short.py")
MN = "database_manutencao.py"
DL = "database_links.py"
SH = "plataformas/shopee/afiliacao.py"
MG = "plataformas/magalu.py"
AM = "plataformas/amazon.py"

_SEM_PRAZO = "            # links_cache e short_links: sem prazo (ver o cabeçalho).\n"

# (arquivo, trecho original — exatamente uma ocorrência, sabotagem, garantia)
MUTACOES = [
    (MN, _SEM_PRAZO,
     '            db.execute("DELETE FROM links_cache  WHERE ts<?", (agora - 30 * 86400,))\n',
     "volta o prazo de 30 dias"),
    (MN, _SEM_PRAZO,
     '            db.execute("DELETE FROM links_cache  WHERE ts<?", (agora - 60 * 86400,))\n',
     "prazo de 2 meses"),
    (MN, _SEM_PRAZO,
     '            db.execute("DELETE FROM links_cache  WHERE ts<?", (agora - 365 * 86400,))\n',
     "prazo de 1 ano"),
    (MN, _SEM_PRAZO,
     '            db.execute("DELETE FROM short_links  WHERE ts<?", (agora - 30 * 86400,))\n',
     "encurtador próprio ganha prazo"),
    (MN, '            db.execute("DELETE FROM post_estado  WHERE ts<?", (agora - 30 * 86400,))\n',
     "", "varredura para de limpar as outras tabelas"),
    (DL, '                db.execute(\n                    "UPDATE links_cache SET ts=? WHERE url_orig=?",\n'
         '                    (time.time(), url))\n',
     "", "leitura para de marcar o último uso"),
    (SH, '        _perf_marca("repasse")\n',
     '        registrar_link(url, url, _IDENTIFICADOR)\n        _perf_marca("repasse")\n',
     "repasse (flapremios) volta a ser gravado"),
    (SH, '        _perf_marca("repasse")\n',
     '        registrar_link(url, Afiliacao(publicada=url, canonica=url), _IDENTIFICADOR)\n'
     '        _perf_marca("repasse")\n',
     "repasse gravado disfarçado de Afiliacao"),
    (MG, "    registrar_link(url_original, afiliada, _IDENTIFICADOR)\n",
     "    from database import db_set_link\n"
     "    db_set_link(url_original, afiliada, afiliada, _IDENTIFICADOR)\n",
     "plataforma grava por fora do mediador"),
    (AM, "    fallback = _url_fallback(afiliada)\n",
     "    fallback = _url_fallback(afiliada)\n"
     "    registrar_link(url_original, fallback, _IDENTIFICADOR)\n",
     "Amazon grava a longa do cookie morto"),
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
    with tempfile.TemporaryDirectory(prefix="mutacoes_links_") as tmp:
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
