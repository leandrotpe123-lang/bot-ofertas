"""
TETO DO PERCENTUAL — "20% OFF, limite R$ 50" e "20% OFF, limite R$ 100" são
cupons diferentes.

Auditoria de identidade (replay real de 5.039 mensagens das 5 fontes,
03–09/11/2026): a régua de lançamento (cupom_lancamento) comparava o
percentual SEM o teto — `beneficio_do_cupom` devolve só `pct:20` para os dois
textos —, enquanto a identidade já os separava (`cupb|p:20-50` ×
`cupb|p:20-100`). Reproduzido pelo pipeline real:
  · Frente M (cupom × cupom, fontes diferentes, na rajada): UM post — na main;
  · ponte por destino (cupom × evento, mesma página): UM post — na candidata
    66110d2, que herdou a régua (a main deixava dois).
Para o VALOR a régua já separava mínimos diferentes (_valor_compativel); o
teto do percentual ficou de fora.

Por que separar só quando os DOIS lados declaram teto: no replay, 252 pares
do MESMO código entre fontes, 0 com os dois tetos declarados e diferentes.
Teto ausente é compatível. [E4] A extração que perdia o teto em "acima de
R$ 199, limite R$ 50" foi corrigida na frente própria
(tests/test_condicoes_do_beneficio.py); a régua deste arquivo passou a ser a
das condições do E4, que inclui esta.

  01  régua pura: tetos diferentes → conflito; iguais, ou de um lado só,
      ou nos formatos reais de Fada e Promotom → igual
  02  Frente M: tetos diferentes → DOIS posts; iguais → UM
  03  ponte por destino (cupom × evento, mesma página): diferentes → DOIS;
      iguais → UM
  04  teto de um lado só (o caso real da extração) continua juntando

    python tests/test_teto_do_percentual.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_espelho_cupons as E                                 # noqa: E402
from test_cupom_sem_codigo import FADA, PROMOTOM, msg           # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from pipeline import cupom_lancamento as CL                     # noqa: E402
from pipeline.assunto_oferta import (                           # noqa: E402
    DECLARADA, Condicao, beneficios_declarados)
from pipeline.identidade_oferta import identidades              # noqa: E402
from pipeline.natureza import natureza                          # noqa: E402

ML = "mercadolivre"
PAG = "https://www.mercadolivre.com.br/ofertas/cupons-da-semana"
OUTRA = "https://www.mercadolivre.com.br/ofertas/outra-pagina"

# formatos reais das fontes (RESGATEALLSITE0211, 03/11): o mesmo cupom
PROMOTOM_FMT = "Cupom Mercado Livre\n\n20% OFF, Limite de R$ 50 OFF"
FADA_FMT = "🔥 Cupom Mercado Livre\n\n🎟 20% OFF acima de R$199, limite R$50"


def _perfil(t):
    return CL.perfil(t, ML)


def test_01_regua_pura(r):
    casos = (
        ("20% OFF limite R$50", "20% OFF limite R$100", "conflito"),
        ("Cupom 20% OFF, limite R$ 50", "Cupom 20% OFF, limite R$ 50", "igual"),
        ("20% OFF limite R$50", "Cupom 20% OFF Mercado Livre", "igual"),
        ("Cupom 20% OFF Mercado Livre", "Próximo Cupom 20% OFF Mercado Livre", "igual"),
        (PROMOTOM_FMT, FADA_FMT, "igual"),
        ("20% OFF limite R$50", "25% OFF limite R$50", "conflito"),
    )
    for a, b, esperado in casos:
        r.check(CL.compativeis(_perfil(a), _perfil(b)) == esperado,
                f"01.{a[:22]}×{b[:22]}", CL.compativeis(_perfil(a), _perfil(b)))
    # o teto lido nos dois formatos reais — antes do E4 o da Fada se perdia
    r.check(beneficios_declarados("20% OFF limite R$50")[0].teto == Condicao(DECLARADA, "50")
            and beneficios_declarados(FADA_FMT)[0].teto == Condicao(DECLARADA, "50"),
            "01.tetos_extraidos")


def _posts(ns):
    async def corpo(c):
        for n in ns:
            await E.pub(n)
    c = E.cenario(corpo)
    return len(c.no_canal(E.GRUPO_DESTINO))


def test_02_frente_m(r):
    a = msg(FADA, "🔥 Cupom Mercado Livre 20% OFF, limite R$ 50\n\n✅ Resgate aqui: https://meli.la/x",
            urls_longas=[PAG], plat=ML)
    b = msg(PROMOTOM, "🔥 Cupom Mercado Livre 20% OFF, limite R$ 100\n\n-Resgate aqui: https://meli.la/y",
            urls_longas=[OUTRA], plat=ML)
    r.check(identidades(a) == [f"{ML}|cupb|p:20-50"] and identidades(b) == [f"{ML}|cupb|p:20-100"],
            "02.identidades_ja_separavam", f"{identidades(a)} {identidades(b)}")
    r.check(_posts([a, b]) == 2, "02.tetos_diferentes_dois_posts")
    c = msg(PROMOTOM, "🔥 Cupom Mercado Livre 20% OFF, limite R$ 50\n\n-Resgate aqui: https://meli.la/z",
            urls_longas=[OUTRA], plat=ML)
    r.check(_posts([a, c]) == 1, "02.mesmo_teto_um_post")


def test_03_ponte_por_destino(r):
    cupom = msg(FADA, "🔥 Cupom Mercado Livre 20% OFF, limite R$ 50\n\n✅ Resgate aqui: https://meli.la/x",
                urls_longas=[PAG], plat=ML)
    ev100 = msg(PROMOTOM, "🔥 Mercado Livre: 20% OFF, limite R$ 100\n\nhttps://meli.la/y",
                urls_longas=[PAG], plat=ML)
    ev50 = msg(PROMOTOM, "🔥 Mercado Livre: 20% OFF, limite R$ 50\n\nhttps://meli.la/y",
               urls_longas=[PAG], plat=ML)
    r.check(natureza(cupom) == "cupom" and natureza(ev100) == "evento", "03.um_de_cada_lado")
    r.check(_posts([cupom, ev100]) == 2, "03.tetos_diferentes_dois_posts")
    r.check(_posts([ev100, cupom]) == 2, "03.ordem_inversa_dois_posts")
    r.check(_posts([cupom, ev50]) == 1, "03.mesmo_teto_um_post")


def test_04_teto_de_um_lado_so_continua_juntando(r):
    a = msg(PROMOTOM, PROMOTOM_FMT, urls_longas=[OUTRA], plat=ML)
    b = msg(FADA, FADA_FMT, urls_longas=[PAG], plat=ML)
    r.check(natureza(a) == natureza(b) == "cupom", "04.cupons", f"{natureza(a)} {natureza(b)}")
    r.check(_posts([a, b]) == 1, "04.formatos_reais_um_post")


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom',))
    sys.exit(rodar(globals(), "TETO DO PERCENTUAL · 20% limite 50 ≠ 20% limite 100"))
