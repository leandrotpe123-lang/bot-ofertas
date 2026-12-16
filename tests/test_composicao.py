"""
COMPOSIÇÃO ESTRUTURAL — a régua pura que saiu de pipeline/familia.py.

pipeline/composicao.py guarda a régua de contenção estrutural: `fortes`,
`estrutura`, `relacao_composicao`, `Plano` e `plano_fusao`. Ela foi movida
de pipeline/familia.py sem alterar uma linha; a família importa e
reexporta os MESMOS objetos, então os chamadores de sempre
(`familia.fortes`, `familia.plano_fusao`, `familia.REDUZ`…) não mudam.

  C01  a família reexporta os mesmos objetos (contrato público mantido)
  C02  a régua é pura: não importa a família, banco, Telegram nem log
  C03  fortes: produto exato, cupom com código e destino; o resto é fraco
  C04  estrutura: com destino declarado, o código é ATRIBUTO (sai)
  C05  fortes e estrutura são conceitos distintos (nunca a mesma função)
  C06  relacao_composicao: IGUAL | AMPLIA | REDUZ | PARCIAL | None
  C07  plano_fusao: prioridade e desempates, campo a campo
  C08  plano_fusao: cobertura, principal, donos e conflitos
  C09  propriedades em 1500 grupos: determinismo, cobertura na hora da saída
  C10  impressão digital do comportamento de antes da extração
  C11  divergência REGISTRADA (não corrigida aqui): na cascata, o código que
       só uma lista que também saiu exibia deixa de ser exibido
"""
import ast
import hashlib
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, ler_fonte, preparar, rodar  # noqa: E402

preparar()

from pipeline import composicao, familia                    # noqa: E402
from pipeline.resolucao_identidade import eh_chave_destino  # noqa: E402

NOMES = ("IGUAL", "AMPLIA", "REDUZ", "PARCIAL", "fortes", "estrutura",
         "relacao_composicao", "Plano", "plano_fusao")

# chaves no formato do resolvedor (pipeline.resolucao_identidade)
P1, P2, P3, P4, P5 = "shopee|A1", "shopee|A2", "shopee|A3", "shopee|A4", "shopee|A5"
X, Y, Z = "ml|cup|X", "ml|cup|Y", "ml|cup|Z"
D1, D2 = "ml|dest|L1", "ml|dest|L2"
FRACAS = ("shopee|camp|c1", "shopee|cash", "ml|cupb|relampago",
          "shopee|url|https://shopee.com.br/x", "shopee|txt|ab12")
VAZIAS = ("", "shopee|", "shopee|cup|", "ml|dest|", "|x")


def _resumo(pl):
    """Plano → (fusões {perdedor: principal}, conflitos {(x, y)})."""
    return ({m: p for m, p, _ in pl.fusoes}, {(x, y) for x, y, _ in pl.conflitos})


def test_C01_familia_reexporta_os_mesmos_objetos(r):
    for n in NOMES:
        r.check(getattr(familia, n, None) is getattr(composicao, n), f"C01.mesmo_objeto_{n}",
                f"familia.{n} não é composicao.{n}")
    publicos = {"fortes", "estrutura", "relacao_composicao", "plano_fusao", "Plano"}
    r.check(publicos <= set(familia.__all__), "C01.continua_no_all_da_familia",
            str(sorted(publicos - set(familia.__all__))))
    r.check(set(NOMES) == set(composicao.__all__), "C01.all_da_composicao",
            str(sorted(composicao.__all__)))
    # o resto da família (encontros, adoção) usa a MESMA régua
    r.check(familia.__dict__.get("fortes") is composicao.fortes
            and "def fortes" not in ler_fonte("pipeline/familia.py"),
            "C01.familia_nao_tem_copia_da_regua")


_PROIBIDOS = ("pipeline.familia", "pipeline.convergencia", "pipeline.publicacao",
              "pipeline.decisao", "pipeline.saida", "database", "database_conexao",
              "database_posts", "config", "logger", "client", "globals", "telethon",
              "aiohttp", "plataformas", "sqlite3")


def test_C02_composicao_e_pura_e_nao_importa_familia(r):
    arv = ast.parse(ler_fonte("pipeline/composicao.py"))
    mods = sorted({n.module for n in ast.walk(arv) if isinstance(n, ast.ImportFrom)}
                  | {a.name for n in ast.walk(arv) if isinstance(n, ast.Import) for a in n.names})
    r.check(mods == ["__future__", "dataclasses", "pipeline.resolucao_identidade"],
            "C02.imports_da_regua", str(mods))
    arv_f = ast.parse(ler_fonte("pipeline/familia.py"))
    r.check(any(isinstance(n, ast.ImportFrom) and n.module == "pipeline.composicao"
                for n in arv_f.body), "C02.familia_importa_a_composicao")
    # importar a régua sozinha, num processo limpo, não carrega I/O nem a família
    cod = ("import json, sys; sys.path.insert(0, sys.argv[1]); import pipeline.composicao; "
           "print(json.dumps(sorted(sys.modules)))")
    p = subprocess.run([sys.executable, "-c", cod, RAIZ], capture_output=True, text=True,
                       timeout=60, env={k: v for k, v in os.environ.items() if k != "PYTHONPATH"})
    carregados = json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else None
    ruins = sorted(m for m in (carregados or [])
                   if any(m == x or m.startswith(x + ".") for x in _PROIBIDOS))
    r.check(carregados is not None and "pipeline.composicao" in carregados and not ruins,
            "C02.import_isolado_sem_io", f"rc={p.returncode} ruins={ruins} {p.stderr[-300:]}")


def test_C03_fortes(r):
    f = composicao.fortes
    r.check(f([P1, X, D1]) == frozenset({P1, X, D1}), "C03.produto_cupom_destino_sao_fortes")
    r.check(f(FRACAS) == frozenset() and f(VAZIAS) == frozenset(), "C03.fracas_e_vazias_fora",
            str(f(FRACAS) | f(VAZIAS)))
    r.check(f([P1, *FRACAS, *VAZIAS]) == frozenset({P1}), "C03.filtra_e_mantem_so_as_fortes")
    r.check(f(None) == frozenset() and f([]) == frozenset() and f(set()) == frozenset(),
            "C03.nada_vira_vazio")
    r.check(type(f([P1])) is frozenset and type(f(None)) is frozenset, "C03.devolve_frozenset")
    # com destino declarado o CÓDIGO continua forte (é estrutura que o tira)
    r.check(f([D1, X, Y]) == frozenset({D1, X, Y}), "C03.codigo_com_destino_continua_forte")


def test_C04_estrutura(r):
    e = composicao.estrutura
    r.check(e([P1, P2, X]) == frozenset({P1, P2, X}), "C04.sem_destino_e_as_fortes")
    r.check(e([D1, X, Y]) == frozenset({D1}), "C04.com_destino_codigo_e_atributo",
            str(e([D1, X, Y])))
    r.check(e([D1, X, P1]) == frozenset({D1, P1}), "C04.com_destino_produto_fica",
            str(e([D1, X, P1])))
    r.check(e([D1, D2, X]) == frozenset({D1, D2}), "C04.varios_destinos_ficam")
    r.check(e([X, *FRACAS]) == frozenset({X}), "C04.fracas_nunca_sao_estrutura")
    r.check(e(None) == frozenset() and type(e([P1])) is frozenset, "C04.vazio_e_tipo")
    r.check(e(["ml|dest|", X]) == frozenset({X}), "C04.destino_vazio_nao_e_destino")


def test_C05_fortes_e_estrutura_sao_conceitos_distintos(r):
    r.check(composicao.fortes is not composicao.estrutura
            and familia.fortes is not familia.estrutura, "C05.funcoes_distintas")
    com_dest = [D1, X]
    r.check(composicao.fortes(com_dest) != composicao.estrutura(com_dest),
            "C05.diferem_com_destino",
            f"{composicao.fortes(com_dest)} × {composicao.estrutura(com_dest)}")
    r.check(composicao.fortes([P1, X]) == composicao.estrutura([P1, X]),
            "C05.coincidem_sem_destino")


def test_C06_relacao_composicao(r):
    rc = composicao.relacao_composicao
    r.check((rc({P1}, {P1}), rc({P1, P2}, {P1}), rc({P1}, {P1, P2}), rc({P1, P2}, {P2, P3}))
            == (composicao.IGUAL, composicao.AMPLIA, composicao.REDUZ, composicao.PARCIAL),
            "C06.quatro_relacoes")
    r.check((composicao.IGUAL, composicao.AMPLIA, composicao.REDUZ, composicao.PARCIAL)
            == ("IGUAL", "AMPLIA", "REDUZ", "PARCIAL"), "C06.valores_das_constantes")
    r.check((rc({"shopee|cash"}, {P1}), rc({P1}, {"shopee|cash"}), rc(set(), {P1}),
             rc({P1}, None), rc(None, None)) == (None, None, None, None, None),
            "C06.none_sem_composicao_forte")
    r.check(rc({P1, "shopee|cash"}, {P1}) == "IGUAL", "C06.ignora_fracas")
    # lista (destino declarado): o código é atributo
    r.check((rc({D1, Y}, {D1, X}), rc({D1, X, Y}, {D1, X}), rc({D1, X}, {X}), rc({X}, {D1, X}),
             rc({X, Y}, {X}), rc({Y}, {X}), rc({D1}, {D2}))
            == ("IGUAL", "IGUAL", "AMPLIA", "REDUZ", "AMPLIA", "PARCIAL", "PARCIAL"),
            "C06.lista_codigo_atributo")


def test_C07_plano_prioridade_e_desempates(r):
    pf = composicao.plano_fusao
    # 1º campo: |fortes| — estrutura antes do score
    r.check(_resumo(pf(10, {10: {P1}, 5: {P1, P2}}, {10: 99, 5: 1})) == ({10: 5}, set())
            and _resumo(pf(10, {10: {P1, P2}, 7: {P1}, 4: {P2}}, {10: 1, 7: 10, 4: 10}))
            == ({7: 10, 4: 10}, set()), "C07.estrutura_antes_do_score")
    # 2º campo: score, entre composições do mesmo tamanho
    r.check(_resumo(pf(10, {10: {P1}, 5: {P1}}, {10: 8, 5: 15})) == ({10: 5}, set())
            and _resumo(pf(10, {10: {P1}, 5: {P1}}, {10: 15, 5: 8})) == ({5: 10}, set()),
            "C07.score_desempata_mesma_composicao")
    # 3º campo: é o escrito
    r.check(_resumo(pf(10, {10: {P1, P2}, 5: {P1, P2}})) == ({5: 10}, set())
            and _resumo(pf(5, {10: {P1, P2}, 5: {P1, P2}})) == ({10: 5}, set()),
            "C07.empate_fica_o_escrito")
    # 4º campo: −msg_id — tudo igual e nenhum é o escrito: fica o MENOR msg_id
    r.check(_resumo(pf(10, {10: {P2}, 5: {P1}, 6: {P1}})) == ({6: 5}, set())
            and _resumo(pf(10, {10: {P2}, 6: {P1}, 5: {P1}})) == ({6: 5}, set()),
            "C07.desempate_fica_o_msg_id_menor")
    r.check(pf(10, {5: {P1}, 6: {P1}}).fusoes == [] and pf(10, {10: {"shopee|cash"}, 5: {P1}}).fusoes == [],
            "C07.escrito_sem_forte_nao_planeja")
    sem_scores = pf(10, {10: {P1, P2}, 5: {P1}})
    r.check(_resumo(sem_scores) == _resumo(pf(10, {10: {P1, P2}, 5: {P1}}, {})) == ({5: 10}, set()),
            "C07.scores_ausentes_valem_zero")


def test_C08_plano_cobertura_donos_e_conflitos(r):
    pf = composicao.plano_fusao
    r.check(_resumo(pf(10, {10: {P1, P2}, 5: {P2, P3}})) == ({}, {(5, 10)}),
            "C08.intersecao_nao_basta_vira_conflito")
    pl = pf(10, {10: {P1, P3}, 7: {P1, P2}, 4: {P2, P3}, 2: {P2}})
    r.check(_resumo(pl) == ({2: 4, 7: 10}, {(4, 10)}) and pl.envolve(10) and pl.envolve(4)
            and not pl.envolve(7), "C08.coberto_pela_uniao_e_conflito_residual", str(_resumo(pl)))
    donos7 = [d for m, _, d in pl.fusoes if m == 7][0]
    r.check(donos7 == {P1: 10, P2: 4}, "C08.donos_por_quem_exibe", str(donos7))
    r.check(pl.fusoes == [(2, 4, {P2: 4}), (7, 10, {P1: 10, P2: 4})]
            and pl.conflitos == [(4, 10, frozenset({P3}))], "C08.ordem_do_plano",
            f"{pl.fusoes} {pl.conflitos}")
    r.check(_resumo(pf(10, {10: {P1}, 7: {P1, P2}, 4: {P1, P3}}))[0] == {10: 4},
            "C08.cobridor_maior_intersecao_e_prioridade")
    # cadeia: 4 sai para 7 (maior interseção), 7 sai depois para 10 — o
    # principal de 4 é o sobrevivente FINAL (10), e P4 fica com quem a exibe (6)
    P6 = "shopee|A6"
    pl = pf(10, {4: {P1, P4}, 7: {P1, P4, P2}, 10: {P1, P2, P3}, 6: {P4, P5, P6}})
    r.check(pl.fusoes == [(4, 10, {P1: 10, P4: 6}), (7, 10, {P1: 10, P2: 10, P4: 6})]
            and pl.conflitos == [], "C08.principal_final", f"{pl.fusoes} {pl.conflitos}")
    # âncora que o principal não exibe: vai para o MENOR sobrevivente que a exibe
    pl = pf(10, {10: {P1, P3}, 4: {P2, P4}, 6: {P2, P5}, 7: {P1, P2}})
    r.check(pl.fusoes == [(7, 10, {P1: 10, P2: 4})], "C08.dono_menor_sobrevivente", str(pl.fusoes))
    r.check(pl.conflitos == [(4, 6, frozenset({P2}))], "C08.sobreviventes_que_duplicam_conflitam",
            str(pl.conflitos))
    r.check(_resumo(pf(10, {10: {D2, X}, 5: {D1, X}})) == ({}, set())
            and _resumo(pf(10, {10: {D1, X}, 5: {X}})) == ({5: 10}, set()),
            "C08.lista_codigo_atributo_no_plano")
    r.check(_resumo(pf(10, {5: {D1, X}, 10: {X, Z}})) == ({}, {(5, 10)}),
            "C08.duplicidade_simetrica")
    r.check(composicao.Plano().fusoes == [] and composicao.Plano().conflitos == []
            and composicao.Plano().fusoes is not composicao.Plano().fusoes, "C08.plano_vazio_novo")


# ── corpus determinístico (só random(): sequência garantida entre versões)
_ALFA = (P1, P2, P3, "ml|MLB9", X, Y, Z, "shopee|cup|X", D1, D2) + FRACAS + VAZIAS[:3]


class _Gerador:
    def __init__(self, semente):
        import random
        self._r = random.Random(semente)

    def u(self):
        return self._r.random()

    def n(self, k):
        return int(self.u() * k)

    def chaves(self, p=0.25):
        return {c for c in _ALFA if self.u() < p}


def _corpus(semente=20261202):
    g = _Gerador(semente)
    conj = [g.chaves() for _ in range(1500)]
    pares = [(g.chaves(), g.chaves()) for _ in range(1500)]
    grupos = []
    for _ in range(1500):
        ids = []
        while len(ids) < 2 + g.n(5):
            m = 1 + g.n(20)
            if m not in ids:
                ids.append(m)
        comp = {m: g.chaves(0.3) for m in ids}
        scores = {m: g.n(4) for m in ids if g.u() < 0.7}
        escrito = ids[g.n(len(ids))] if g.u() < 0.9 else 99
        grupos.append((escrito, comp, scores))
    return conj, pares, grupos


def _plano_json(pl):
    return [[[m, p, sorted(d.items())] for m, p, d in pl.fusoes],
            [[x, y, sorted(s)] for x, y, s in pl.conflitos]]


def test_C09_propriedades_no_corpus(r):
    c = composicao
    conj, pares, grupos = _corpus()
    r.check(all(c.estrutura(k) <= c.fortes(k) for k in conj), "C09.estrutura_contida_nas_fortes")
    r.check(all(c.relacao_composicao(a, b) is None or (c.fortes(a) and c.fortes(b)) for a, b in pares),
            "C09.relacao_none_so_sem_forte")
    ruins_det, ruins_saida, fora_do_registro, cascatas = [], [], [], 0
    for escrito, comp, scores in grupos:
        pl = c.plano_fusao(escrito, comp, scores)
        inv = c.plano_fusao(escrito, dict(reversed(list(comp.items()))),
                            dict(reversed(list(scores.items()))))
        if _plano_json(pl) != _plano_json(inv):
            ruins_det.append((escrito, comp, scores))
        # as fusões saem na ordem da retirada: quem sai está coberto pelos
        # que AINDA estão vivos naquele momento
        com_forte = {m for m, v in comp.items() if c.fortes(v)}
        saidos = []
        for m, _, _ in pl.fusoes:
            vivos = com_forte - set(saidos) - {m}
            exib = frozenset().union(*(c.fortes(comp[x]) for x in vivos)) if vivos else frozenset()
            if not c.estrutura(comp[m]) <= exib:
                ruins_saida.append((escrito, comp, scores))
            saidos.append(m)
        # no FIM, a única perda possível é a do C11: código de cupom que só
        # uma lista (destino declarado) que também saiu exibia
        ficam = com_forte - set(saidos)
        exib = frozenset().union(*(c.fortes(comp[x]) for x in ficam)) if ficam else frozenset()
        perdas = {k for m in saidos for k in c.estrutura(comp[m]) - exib}
        cascatas += bool(perdas)
        for k in perdas:
            if not (k.split("|", 2)[1:2] == ["cup"]
                    and any(k in c.fortes(comp[y]) and any(map(eh_chave_destino, comp[y])) for y in saidos)):
                fora_do_registro.append((k, escrito, comp, scores))
    r.check(not ruins_det, "C09.deterministico_na_ordem_de_entrada", str(ruins_det[:1]))
    r.check(not ruins_saida, "C09.coberto_na_hora_da_saida", str(ruins_saida[:1]))
    r.check(not fora_do_registro, "C09.perda_no_fim_so_a_registrada_no_C11",
            f"{len(fora_do_registro)} fora do padrão; cascatas={cascatas}: {fora_do_registro[:1]}")
    r.check(sum(1 for e, cp, s in grupos if composicao.plano_fusao(e, cp, s).fusoes) > 100
            and sum(1 for e, cp, s in grupos if composicao.plano_fusao(e, cp, s).conflitos) > 100,
            "C09.corpus_exercita_fusao_e_conflito")


# Impressão digital do comportamento de pipeline/familia.py na main 2d372bd
# (antes da extração), sobre o corpus acima: fortes e estrutura de 1500
# conjuntos, relacao_composicao de 1500 pares e plano_fusao de 1500 grupos.
IMPRESSAO_2D372BD = "73381ebb064d17a02cc872b17a6b2f7bc82f1f512cca9087cc241a5f2b7ed127"


def test_C10_impressao_digital_de_antes_da_extracao(r):
    c = composicao
    conj, pares, grupos = _corpus()
    saida = {"fortes": [sorted(c.fortes(k)) for k in conj] + [sorted(c.fortes(None))],
             "estrutura": [sorted(c.estrutura(k)) for k in conj] + [sorted(c.estrutura(None))],
             "relacao": [c.relacao_composicao(a, b) for a, b in pares],
             "plano": [_plano_json(c.plano_fusao(e, cp, s)) for e, cp, s in grupos]}
    h = hashlib.sha256(json.dumps(saida, sort_keys=True).encode()).hexdigest()
    r.check(h == IMPRESSAO_2D372BD, "C10.mesmo_comportamento_de_2d372bd", h)


def test_C11_divergencia_registrada_cascata(r):
    """Divergência ENCONTRADA na extração e NÃO corrigida aqui (mesmo
    comportamento antes e depois; decisão do dono, em frente própria).

    O docstring de plano_fusao promete "um post SAI quando toda a sua
    estrutura continua exibida pelos que ficam" e "cada âncora forte do
    que sai vai para um sobrevivente que a EXIBE". A retirada gulosa
    confere a cobertura só no momento em que cada post sai (C09). Numa
    cascata isso não basta quando quem cobria era uma LISTA (destino
    declarado), para a qual o código é atributo (7B):

      12 = {A3, Z}          sem destino: Z é estrutura
      11 = {L2, Z, A3}      lista L2 com o código Z (o escrito)
       7 = {L2, X, A3, P1}  a mesma lista L2, com o código X

    12 sai coberto por 11 (Z) e 7; depois 11 sai coberto por 7 (mesma
    lista: Z é atributo). No fim, nenhum sobrevivente exibe Z, e o dono
    de Z vira o principal 7, que não o exibe. Este teste fixa o
    comportamento de HOJE para que a extração não o mude às escondidas."""
    A3, L2, Z_ = "shopee|A3", "ml|dest|L2", Z
    pl = composicao.plano_fusao(11, {12: {A3, Z_}, 11: {L2, Z_, A3}, 7: {L2, X, A3, P1}})
    r.check(pl.fusoes == [(12, 7, {A3: 7, Z_: 7}), (11, 7, {A3: 7, L2: 7, Z_: 7})]
            and pl.conflitos == [], "C11.cascata_comportamento_de_hoje", f"{pl.fusoes} {pl.conflitos}")
    r.check(Z_ not in composicao.fortes({L2, X, A3, P1}), "C11.o_sobrevivente_nao_exibe_o_codigo")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "COMPOSIÇÃO ESTRUTURAL · a régua pura fora da família"))
