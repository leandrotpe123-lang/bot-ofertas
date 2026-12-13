"""
CONDIÇÕES DO BENEFÍCIO (E4) — piso, teto e compra máxima, com ESTADO.

Auditoria de identidade (replay real de 5.039 mensagens das 5 fontes,
03–09/11/2026), achado E4: a assinatura do cupom perdia o teto, e ninguém lia
o mínimo, nos formatos reais de Fada e Samuel —
    "20% OFF acima de R$199, limite R$50"   → p:20     (Fada, Samuel)
    "20% OFF, Limite de R$ 50 OFF"          → p:20-50  (Promotom)
    "30% OFF em R$ 1, Limite de R$ 500 OFF" → p:30     (Promotom)
— porque o padrão só procurava o limite colado no "OFF". Dos 108 códigos
percentuais publicados por 2+ fontes naquela semana, 49 divergiam só por isso
(fixture abaixo, linhas reais). E quem compara tratava a condição PERDIDA como
AUSENTE, e ausente é compatível.

Agora cada benefício traz piso, teto e compra máxima, cada um AUSENTE,
DECLARADA ou AMBIGUA, e `nao_reconhecido` quando a cláusula tem valor ou
condição que a leitura não interpreta. A régua (cupom_lancamento): declarada
dos dois lados e diferente separa; de um lado só é compatível (regra do dono
para o mínimo, 15/10); ambígua ou não reconhecida NUNCA dá "igual".

  01  os dois formatos E4
  02  formatos reais por fonte (Fada, Samuel, Promotom, Fumotom)
  03  mínimo: as formas reais, e "sem mínimo" = 0
  04  compra máxima não é teto
  05  estados: ausente, ambígua, não reconhecida (erro de digitação, sem R$)
  06  condição em linha própria: só gruda quando a linha começa por ela
  07  assinatura: só o teto entra; o portão "% OFF" e as chaves de antes seguem
  08  os 49 códigos reais: a MESMA chave em todas as fontes
  09  régua do percentual: igual, diferente, um lado só, incerta
  10  régua do valor: regra do dono preservada; o piso lido além da assinatura
  11  pipeline real (Frente M): mesmo cupom em formatos diferentes → 1 post;
      tetos diferentes → 2; teto ilegível → a régua não junta

    python tests/test_condicoes_do_beneficio.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_espelho_cupons as E                                   # noqa: E402
from test_cupom_sem_codigo import FADA, PROMOTOM, SAMUEL, msg     # noqa: E402
from _harness_e5 import rodar                                     # noqa: E402
from pipeline import cupom_lancamento as CL                       # noqa: E402
from pipeline.assunto_oferta import (                             # noqa: E402
    AMBIGUA, AUSENTE, DECLARADA, assinatura_do_beneficio, beneficios_declarados)
from pipeline.identidade_oferta import identidades                # noqa: E402

ML, SHP = "mercadolivre", "shopee"
PAG = "https://www.mercadolivre.com.br/ofertas/cupons-da-semana"
OUTRA = "https://www.mercadolivre.com.br/ofertas/outra-pagina"


def _um(texto):
    bs = beneficios_declarados(texto)
    assert len(bs) == 1, bs
    return bs[0]


def _cond(b):
    return {p: (getattr(b, p).estado, getattr(b, p).valor)
            for p in ("piso", "teto", "compra_max")}


def _r(a, b, plat=ML):
    return CL.compativeis(CL.perfil(a, plat), CL.perfil(b, plat))


def test_01_formatos_e4(r):
    b = _um("🎟 20% OFF acima de R$199, limite R$50")
    r.check(_cond(b) == {"piso": (DECLARADA, "199"), "teto": (DECLARADA, "50"),
                         "compra_max": (AUSENTE, "")} and not b.nao_reconhecido,
            "01.acima_de_e_limite", str(_cond(b)))
    b = _um("30% OFF em R$ 1, Limite de R$ 500 OFF: BARATOAGORA")
    r.check(_cond(b)["piso"] == (DECLARADA, "1") and _cond(b)["teto"] == (DECLARADA, "500"),
            "01.em_r1_e_limite_de", str(_cond(b)))
    r.check(assinatura_do_beneficio("🎟 20% OFF acima de R$199, limite R$50") == ("p:20-50",)
            and assinatura_do_beneficio("30% OFF em R$ 1, Limite de R$ 500 OFF") == ("p:30-500",),
            "01.assinatura_com_o_teto")


def test_02_formatos_reais_por_fonte(r):
    casos = (   # (fonte/id real, linha, piso, teto)
        ("fadadoscupons/18346", "🎟 25% OFF acima de R$119, limite R$40: FULL0911", "119", "40"),
        ("samuel/126329", "🎟 25% OFF acima de R$ 119, limite R$ 40: FULL0911", "119", "40"),
        ("samuel/126138", "🎟 15% OFF, Limite de R$ 20 OFF: FULL0711", "", "20"),
        ("promotom/113324", "20% OFF em R$ 80, Limite de R$ 50 OFF:", "80", "50"),
        ("fadadoscupons/13856", "🎟 30% OFF (limite R$15)", "", "15"),
        ("fadadoscupons/8498", "🎟 20% OFF (limitado a R$20)", "", "20"),
        ("samuel/108785", "🎟 10% OFF em R$ 350, máx de R$ 50 OFF: SEUCUPOM10", "350", "50"),
        ("samuel/122969", "🎟 10% OFF acima de R$ 80, MAXIMO DE R$10", "80", "10"),
        ("fadadoscupons/6277", "🔥 20% OFF acima de R$30, limitado a R$300 OFF", "30", "300"),
        ("fadadoscupons/3996", "✅ 10% OFF nas compras acima de R$30, limitado a R$50 OFF", "30", "50"),
        ("fumotom/31079", "10% OFF em R$ 89, Limite de R$ 20 OFF: FULL1209", "89", "20"),
        ("samuel/109916", "🎟 10% OFF em compras a partir R$ 800.00 (limitado a R$ 200.00): BORA",
         "800", "200"),
    )
    for k, linha, piso, teto in casos:
        b = _um(linha)
        esperado = ((DECLARADA, piso) if piso else (AUSENTE, ""), (DECLARADA, teto))
        r.check((_cond(b)["piso"], _cond(b)["teto"]) == esperado and not b.nao_reconhecido,
                f"02.{k}", str(_cond(b)))


def test_03_minimo(r):
    casos = (
        ("🎟 20% OFF acima R$279, limite R$60: MERCADOBBB20", "279"),     # Fada 11788
        ("15% OFF em compras apartir de R$ 60.00 (limite de R$69)", "60"),  # Promotom 112111
        ("5% OFF a mais em compras + R$ 250.00: 5PRIMEBRASIL", "250"),     # Promotom 104064
        ("🔥 Cupom 30% comprando mais de R$ 49", "49"),                     # Samuel 111599
        ("✅ 10% OFF compra mínima R$20", "20"),
        ("🎟 15% OFF sem mínimo, limitado a R$10", "0"),                    # Fada 5776
        ("🎟 15% OFF em R$189", "189"),                                     # Fada 6042
    )
    for linha, piso in casos:
        r.check(_cond(_um(linha))["piso"] == (DECLARADA, piso), f"03.{piso}",
                str(_cond(_um(linha))))
    v = _um("🎟 R$ 20 OFF nas compras acima de R$ 99")
    r.check(v.tipo == "v" and v.valor == "20" and _cond(v)["piso"] == (DECLARADA, "99"),
            "03.valor_nas_compras_acima_de", str(v))


def test_04_compra_maxima_nao_e_teto(r):
    b = _um("🎟 15% OFF em Compras até R$ 800: INFLUDUPLA22H")              # Samuel 120859
    r.check(_cond(b)["compra_max"] == (DECLARADA, "800") and _cond(b)["teto"] == (AUSENTE, ""),
            "04.em_compras_ate", str(_cond(b)))
    b = _um("🎟 20% OFF em compras entre R$599 e R$2.000: BLACK20")         # Fada 10661
    r.check(_cond(b)["piso"] == (DECLARADA, "599") and _cond(b)["compra_max"] == (DECLARADA, "2000"),
            "04.entre", str(_cond(b)))
    b = _um("20% OFF até R$ 500: PELANDO20")                               # _COND_TETO
    r.check(_cond(b)["teto"] == (DECLARADA, "500"), "04.ate_depois_do_off_e_teto", str(_cond(b)))
    r.check(_r("🎟 15% OFF em Compras até R$ 800", "🎟 15% OFF, limite R$ 800") == "compativel",
            "04.compra_max_x_teto_nunca_igual")


def test_05_estados(r):
    b = _um("🎟 20% OFF")
    r.check(all(e == AUSENTE for e, _ in _cond(b).values()) and not b.nao_reconhecido,
            "05.ausente_de_verdade", str(_cond(b)))
    b = _um("🎟 Cupom 50% OFF limitado a R$20 + Cupons até R$500 OFF")       # Fada 10025
    r.check(_cond(b)["teto"] == (AMBIGUA, "20|500"), "05.ambigua", str(_cond(b)))
    for k, linha in (("samuel/116349", "🎟 10% OFF acima de R$ 99, limie R$ 300: LEVOUBARATO"),
                     ("fadadoscupons/11382", "🎟 15% OFF acima de R$79, limite 150: OFICIAIS15OFF"),
                     ("promotom/111359", "40% OFF, Limite de 150 em ESTOQUE DO MELI: OFERTASTOP"),
                     ("samuel/118065", "🔥Cupom Zé Delivery - 50% limitado a 25,00 - Beats")):
        b = _um(linha)
        r.check(b.nao_reconhecido and _cond(b)["teto"][0] != DECLARADA,
                f"05.nao_reconhecido.{k}", str(b))
    r.check(_um("🎟 10% OFF acima de R$ 99, limie R$ 300: LEVOUBARATO").piso == _um(
        "🎟 10% OFF acima de R$ 99, limite R$ 300").piso, "05.o_que_leu_continua_lido")


def test_06_linha_propria(r):
    b = _um("🎟 20% OFF\n(limitado a R$20)")
    r.check(_cond(b)["teto"] == (DECLARADA, "20"), "06.limitado_abaixo_gruda", str(_cond(b)))
    b = _um("🎟 20% OFF\n🚚 Frete grátis acima de R$19")
    r.check(_cond(b)["piso"] == (AUSENTE, "") and not b.nao_reconhecido,
            "06.frete_proprio_nao_gruda", str(b))
    b = _um("🎟 15% OFF acima de R$699, limite R$150: MELIMAISVIP\n\nAssine Meli+, a partir de R$ 9,90:")
    r.check(_cond(b)["piso"] == (DECLARADA, "699") and not b.nao_reconhecido,
            "06.assinatura_meli_nao_e_condicao", str(b))     # Fada 10522


def test_07_assinatura(r):
    # só o teto do percentual muda; o resto é byte a byte o de antes
    r.check(assinatura_do_beneficio("🎟 R$30 OFF em R$299\n🎟 R$90 OFF em R$899")
            == ("v:30-299", "v:90-899"), "07.valor_intocado")
    r.check(assinatura_do_beneficio("🎟 20% OFF limitado a R$20") == ("p:20-20",),
            "07.padrao_curto_intocado")
    r.check(assinatura_do_beneficio("Cupom Shopee 20/69") == ("v:20-69",), "07.titulo_intocado")
    r.check(assinatura_do_beneficio("🔥 Compre 2 e ganhe 50% de desconto em 1") == (),
            "07.sem_off_nao_vira_chave")
    # a dúvida da leitura aparece NA CHAVE: chave fraca nunca afirma mais do
    # que a leitura provou (senão a família por sobreposição une antes da
    # régua — bloqueador 2 da revisão de segurança)
    r.check(assinatura_do_beneficio("🎟 Cupom 50% OFF limitado a R$20 + Cupons até R$500 OFF")
            == ("p:50-20?teto:20,500",), "07.ambiguo_marca_a_chave")
    r.check(assinatura_do_beneficio("🎟 10% OFF acima de R$ 99, limie R$ 300") == ("p:10?r$300",),
            "07.ilegivel_marca_a_chave")
    r.check(assinatura_do_beneficio("🎟 10% OFF\nlimie R$ 300") == ("p:10?r$300",),
            "07.ilegivel_na_linha_seguinte_marca_a_chave")
    r.check(assinatura_do_beneficio("🎟 R$ 20 OFF em R$ 99 limie R$ 300") == ("v:20-99?r$300",),
            "07.valor_ilegivel_marca_a_chave")
    r.check(assinatura_do_beneficio("🎟 10% OFF") == ("p:10",)
            and assinatura_do_beneficio("🎟 10% OFF\n\nAssine Meli+ a partir de R$ 9,90") == ("p:10",),
            "07.lido_por_inteiro_sem_marca")
    r.check(assinatura_do_beneficio("🎟 15% OFF em Compras até R$ 800") == ("p:15",),
            "07.compra_max_fora_da_chave")
    a = msg(FADA, "🔥 Cupom Mercado Livre\n\n🎟 20% OFF acima de R$199, limite R$50", plat=ML)
    b = msg(PROMOTOM, "Cupom Mercado Livre\n\n20% OFF, Limite de R$ 50 OFF", plat=ML)
    r.check(identidades(a) == identidades(b) == [f"{ML}|cupb|p:20-50"], "07.mesma_chave_cupb",
            f"{identidades(a)} {identidades(b)}")


CODIGOS_TETO_DE_UM_LADO_SO = (
    ('15MODA0411', {
        'fadadoscupons': '🎟 15% OFF acima de R$150, limite R$40: 15MODA0411',
        'promotom': '15% OFF, Limite de R$ 40 OFF: 15MODA0411',
        'samuel': '🎟 15% OFF acima de R$ 150, limite R$ 40: 15MODA0411',
    }),
    ('APROVEITAMAIS', {
        'fadadoscupons': '🎟 30% OFF, limite R$500: APROVEITAMAIS',
        'promotom': '30% OFF em R$ 1, Limite de R$ 500 OFF: BARATOAGORA, APROVEITAMAIS',
    }),
    ('BARATOAGORA', {
        'fadadoscupons': '🎟 30% OFF, limite R$500: BARATOAGORA',
        'promotom': '30% OFF em R$ 1, Limite de R$ 500 OFF: BARATOAGORA, APROVEITAMAIS',
    }),
    ('BORTODEZ', {
        'fadadoscupons': '🎟 10% OFF acima de R$79, limite R$30: BORTODEZ',
        'promotom': '10% OFF, Limite de R$ 30 OFF: BORTODEZ',
        'samuel': '🎟 10% OFF acima de R$ 79, limite R$ 30: BORTODEZ',
    }),
    ('CASA0311', {
        'fadadoscupons': '🎟 15% OFF acima de R$249, limite R$80: CASA0311',
        'promotom': '15% OFF, Limite de R$ 80 OFF: CASA0311',
        'samuel': '🎟 15% OFF, Limite de R$ 80 OFF: CASA0311',
    }),
    ('COMPRAAGORA', {
        'fadadoscupons': '🎟 25% OFF, limite R$500: COMPRAAGORA',
        'promotom': '25% OFF em R$ 1, Limite de R$ 500 OFF: COMPRAAGORA, PROMOIMPERDIVEL, GANHEDESCONTO',
        'samuel': '🎟 25% OFF, limite R$ 500: COMPRAAGORA',
    }),
    ('CORREAGORA', {
        'fadadoscupons': '🎟 15% OFF acima de R$99, limite R$80: CORREAGORA',
        'promotom': '15% OFF, Limite de R$ 80 OFF: CORREAGORA',
        'samuel': '🎟 15% OFF, Limite de R$ 80 OFF: CORREAGORA',
    }),
    ('CUPOM10', {
        'fadadoscupons': '🎟 10% OFF acima de R$79, limite R$30: CUPOM10',
        'promotom': '10% OFF, Limite de R$ 30 OFF: CUPOM10',
        'samuel': '🎟 10% OFF acima de R$ 79, limite R$ 30: CUPOM10',
    }),
    ('CUPOMDEZ', {
        'fadadoscupons': '🎟 10% OFF acima de R$79, limite R$30: CUPOMDEZ',
        'promotom': '10% OFF, Limite de R$ 30 OFF: CUPOMDEZ',
        'samuel': '🎟 10% OFF acima de R$ 79, limite R$ 30: CUPOMDEZ',
    }),
    ('DECORACAO0611', {
        'fadadoscupons': '🎟 20% OFF acima de R$129, limite R$80: DECORACAO0611',
        'promotom': '20% OFF, Limite de R$ 80 OFF: DECORACAO0611',
    }),
    ('DESCONTONAHORA', {
        'fadadoscupons': '🎟 30% OFF, limite R$500: DESCONTONAHORA',
        'promotom': '30% OFF em R$ 1, Limite de R$ 500 OFF: ECONOMIZAML, DESCONTONAHORA',
        'samuel': '🎟 30% OFF, limite R$ 500: DESCONTONAHORA',
    }),
    ('ECONOMIZAML', {
        'fadadoscupons': '🎟 30% OFF, limite R$500: ECONOMIZAML',
        'promotom': '30% OFF em R$ 1, Limite de R$ 500 OFF: ECONOMIZAML, DESCONTONAHORA',
        'samuel': '🎟 30% OFF, limite R$ 500: ECONOMIZAML',
    }),
    ('ESPECIALML', {
        'fadadoscupons': '🎟 18% OFF acima de R$99, limite R$50: ESPECIALML',
        'promotom': '18% OFF, Limite de R$ 50 OFF: ESPECIALML',
        'samuel': '🎟 18% OFF, Limite de R$ 50 OFF: ESPECIALML',
    }),
    ('ESPORTE0911', {
        'fadadoscupons': '🎟 15% OFF acima de R$89, limite R$40: ESPORTE0911',
        'promotom': '15% OFF, Limite de R$ 40 OFF: ESPORTE0911, LOJAS0911',
        'samuel': '🎟 15% OFF acima de R$ 89, limite R$ 40: ESPORTE0911',
    }),
    ('ESQUENTA11DO11', {
        'fadadoscupons': '🎟 10% OFF acima de R$79, limite R$100: ESQUENTA11DO11',
        'promotom': '10% OFF, Limite de R$ 100 OFF: ESQUENTA11DO11',
    }),
    ('ESTOQUE0511', {
        'fadadoscupons': '🎟 30% OFF acima de R$79, limite R$50: ESTOQUE0511',
        'fadapromos': '🎟 30% OFF acima de R$79, limite R$50: ESTOQUE0511',
        'promotom': '30% OFF, Limite de R$ 50 OFF: ESTOQUE0511',
        'samuel': '🎟 30% OFF acima de R$ 79, limite R$ 50: ESTOQUE0511',
    }),
    ('FULL0411', {
        'fadadoscupons': '🎟 10% OFF acima de R$89, limite R$20: FULL0411',
        'promotom': '10% OFF, Limite de R$ 20 OFF: FULL0411',
        'samuel': '🎟 10% OFF acima de R$ 89, limite R$ 20: FULL0411',
    }),
    ('FULL0611', {
        'fadadoscupons': '🎟 10% OFF acima de R$89, limite R$20: FULL0611',
        'promotom': '10% OFF, Limite de R$ 20 OFF: FULL0611',
        'samuel': '🎟 10% OFF acima de R$ 89, limite R$ 20: FULL0611',
    }),
    ('FULL0811', {
        'fadadoscupons': '🎟 20% OFF acima de R$119, limite R$50: FULL0811',
        'promotom': '20% OFF, Limite de R$ 50 OFF: FULL0811',
        'samuel': '🎟 20% OFF acima de R$ 119, limite R$ 50: FULL0811',
    }),
    ('FULL0911', {
        'fadadoscupons': '🎟 25% OFF acima de R$119, limite R$40: FULL0911',
        'promotom': '25% OFF, Limite de R$ 40 OFF: FULL0911',
        'samuel': '🎟 25% OFF acima de R$ 119, limite R$ 40: FULL0911',
    }),
    ('FULLRESGATE0311', {
        'fadadoscupons': '🎟 20% OFF acima de R$119, limite R$40: FULLRESGATE0311',
        'promotom': '20% OFF, Limite de R$ 40 OFF: FULLRESGATE0311',
        'samuel': '🎟 20% OFF acima de R$ 119, limite R$ 40: FULLRESGATE0311',
    }),
    ('FULLRESGATE0611', {
        'fadadoscupons': '🎟 20% OFF acima de R$119, limite R$40: FULLRESGATE0611',
        'promotom': '20% OFF, Limite de R$ 40 OFF: FULLRESGATE0611',
        'samuel': '🎟 20% OFF acima de R$ 119, limite R$ 40: FULLRESGATE0611',
    }),
    ('GANHEDESCONTO', {
        'fadadoscupons': '🎟 25% OFF, limite R$500: GANHEDESCONTO',
        'promotom': '25% OFF em R$ 1, Limite de R$ 500 OFF: COMPRAAGORA, PROMOIMPERDIVEL, GANHEDESCONTO',
        'samuel': '🎟 25% OFF, limite R$ 500: GANHEDESCONTO',
    }),
    ('GARANTAJA', {
        'fadadoscupons': '🎟 25% OFF, limite R$500: GARANTAJA',
        'promotom': '25% OFF em R$ 1, Limite de R$ 500 OFF: GARANTAJA, OFERTABOA',
        'samuel': '🎟 25% OFF, limite R$ 500: GARANTAJA',
    }),
    ('JOGOS0811', {
        'fadadoscupons': '🎟 15% OFF acima de R$200, limite R$80: JOGOS0811',
        'promotom': '15% OFF, Limite de R$ 80 OFF: JOGOS0811',
        'samuel': '🎟 15% OFF acima de R$ 200, limite R$ 80: JOGOS0811',
    }),
    ('LOJAS0411', {
        'fadadoscupons': '🎟 10% OFF acima de R$89, limite R$40: LOJAS0411',
        'promotom': '10% OFF, Limite de R$ 40 OFF: LOJAS0411',
        'samuel': '🎟 10% OFF acima de R$ 89, limite R$ 40: LOJAS0411',
    }),
    ('LOJAS0711', {
        'fadadoscupons': '🎟 10% OFF acima de R$89, limite R$40: LOJAS0711',
        'promotom': '10% OFF, Limite de R$ 40 OFF: LOJAS0711',
    }),
    ('LOJAS0911', {
        'fadadoscupons': '🎟 15% OFF acima de R$89, limite R$40: LOJAS0911',
        'promotom': '15% OFF, Limite de R$ 40 OFF: ESPORTE0911, LOJAS0911',
        'samuel': '🎟 15% OFF acima de R$ 89, limite R$ 40: LOJAS0911',
    }),
    ('MAISCUPONS25', {
        'fadadoscupons': '🎟 25% OFF, limite R$500: MAISCUPONS25',
        'promotom': '25% OFF em R$ 1, Limite de R$ 500 OFF: MELIOFF25, PROMOFLASH25, MAISCUPONS25',
    }),
    ('MELIMAIS0711', {
        'fadadoscupons': '🎟 20% OFF acima de R$299, limite R$80: MELIMAIS0711',
        'promotom': '20% OFF, Limite de R$ 80 OFF: MELIMAIS0711',
    }),
    ('MELIOFERTAS', {
        'fadadoscupons': '🎟 20% OFF acima de R$79, limite R$60: MELIOFERTAS',
        'promotom': '20% OFF, Limite de R$ 60 OFF: MELIOFERTAS',
        'samuel': '🎟 20% OFF, Limite de R$ 60 OFF: MELIOFERTAS',
    }),
    ('MELIOFF22', {
        'fadadoscupons': '🎟 22% OFF, limite R$500: MELIOFF22',
        'promotom': '22% OFF em R$ 1, Limite de R$ 500 OFF: MELIOFF22',
    }),
    ('MELIOFF25', {
        'fadadoscupons': '🎟 25% OFF, limite R$500: MELIOFF25',
        'promotom': '25% OFF em R$ 1, Limite de R$ 500 OFF: MELIOFF25, PROMOFLASH25, MAISCUPONS25',
    }),
    ('MELIVIP20', {
        'fadadoscupons': '🎟 20% OFF, limite R$500: MELIVIP20',
        'promotom': '20% OFF em R$ 1, Limite de R$ 500 OFF: MELIVIP20',
    }),
    ('MODABELEZA0811', {
        'fadadoscupons': '🎟 20% OFF acima de R$89, limite R$30: MODABELEZA0811',
        'promotom': '20% OFF, Limite de R$ 30 OFF: MODABELEZA0811',
    }),
    ('MOMENTOPROMO', {
        'fadadoscupons': '🎟 30% OFF, limite R$500: MOMENTOPROMO',
        'promotom': '30% OFF em R$ 1, Limite de R$ 500 OFF: MOMENTOPROMO',
        'samuel': '🎟 30% OFF, limite R$ 500: MOMENTOPROMO',
    }),
    ('MOVEIS0711', {
        'fadadoscupons': '🎟 15% OFF acima de R$299, limite R$80: MOVEIS0711',
        'promotom': '15% OFF, Limite de R$ 80 OFF: MOVEIS0711',
    }),
    ('OFERTABOA', {
        'fadadoscupons': '🎟 25% OFF, limite R$500: OFERTABOA',
        'promotom': '25% OFF em R$ 1, Limite de R$ 500 OFF: GARANTAJA, OFERTABOA',
        'samuel': '🎟 25% OFF, limite R$ 500: OFERTABOA',
    }),
    ('OFICIAIS0511', {
        'fadadoscupons': '🎟 15% OFF acima de R$89, limite R$40: OFICIAIS0511',
        'promotom': '15% OFF, Limite de R$ 40 OFF: OFICIAIS0511',
        'samuel': '🎟 15% OFF, Limite de R$ 40 OFF: OFICIAIS0511',
    }),
    ('PROMOFLASH25', {
        'fadadoscupons': '🎟 25% OFF, limite R$500: PROMOFLASH25',
        'promotom': '25% OFF em R$ 1, Limite de R$ 500 OFF: MELIOFF25, PROMOFLASH25, MAISCUPONS25',
    }),
    ('QUEIMA0911', {
        'fadadoscupons': '🎟 25% OFF acima de R$79, limite R$50: QUEIMA0911',
        'promotom': '25% OFF, Limite de R$ 50 OFF: QUEIMA0911',
    }),
    ('QUEROOFERTA', {
        'fadadoscupons': '🎟 22% OFF, limite R$500: QUEROOFERTA',
        'promotom': '22% OFF em R$ 1, Limite de R$ 500 OFF: QUEROOFERTA',
    }),
    ('RESGATEALLSITE0211', {
        'fadadoscupons': '🎟 20% OFF acima de R$199, limite R$50: RESGATEALLSITE0211',
        'promotom': '20% OFF, Limite de R$ 50 OFF: RESGATEALLSITE0211',
        'samuel': '🎟 20% OFF acima de R$ 199, limite R$ 50: RESGATEALLSITE0211',
    }),
    ('RESGATEALLSITE0411', {
        'fadadoscupons': '🎟 20% OFF acima de R$199, limite R$50: RESGATEALLSITE0411',
        'promotom': '20% OFF, Limite de R$ 50 OFF: RESGATEALLSITE0411',
        'samuel': '🎟 20% OFF acima de R$ 199, limite R$ 50: RESGATEALLSITE0411',
    }),
    ('RESGATEALLSITE0711', {
        'fadadoscupons': '🎟 20% OFF acima de R$199, limite R$50: RESGATEALLSITE0711',
        'promotom': '20% OFF, Limite de R$ 50 OFF: RESGATEALLSITE0711',
        'samuel': '🎟 20% OFF acima de R$ 199, limite R$ 50: RESGATEALLSITE0711',
    }),
    ('SITE031115', {
        'fadadoscupons': '🎟 15% OFF acima de R$89, limite R$20: SITE031115',
        'promotom': '15% OFF, Limite de R$ 20 OFF: SITE031115',
        'samuel': '🎟 15% OFF, Limite de R$ 20 OFF: SITE031115',
    }),
    ('SUPER0411', {
        'fadadoscupons': '🎟 15% OFF acima de R$99, limite R$30: SUPER0411',
        'promotom': '15% OFF, Limite de R$ 30 OFF: SUPER0411',
        'samuel': '🎟 15% OFF acima de R$ 99, limite R$ 30: SUPER0411',
    }),
    ('SUPER0611', {
        'fadadoscupons': '🎟 15% OFF acima de R$99, limite R$30: SUPER0611',
        'promotom': '15% OFF, Limite de R$ 30 OFF: SUPER0611',
        'samuel': '🎟 15% OFF acima de R$ 99, limite R$ 30: SUPER0611',
    }),
    ('TIENDAS0311', {
        'fadadoscupons': '🎟 15% OFF acima de R$89, limite R$40: TIENDAS0311',
        'promotom': '15% OFF, Limite de R$ 40 OFF: TIENDAS0311',
        'samuel': '🎟 15% OFF, Limite de R$ 40 OFF: TIENDAS0311',
    }),
)


def test_08_os_49_codigos_reais(r):
    r.check(len(CODIGOS_TETO_DE_UM_LADO_SO) == 49, "08.fixture_inteiro")
    iguais, pisos_coerentes = 0, 0
    for cod, linhas in CODIGOS_TETO_DE_UM_LADO_SO:
        chaves = {f: tuple(a for a in assinatura_do_beneficio(l) if a.startswith("p:"))
                  for f, l in linhas.items()}
        iguais += len(set(chaves.values())) == 1 and all(len(c) == 1 for c in chaves.values())
        pisos = {_um(l).piso.valor for l in linhas.values() if _um(l).piso.estado == DECLARADA}
        pisos_coerentes += len(pisos) <= 1
        if len(set(chaves.values())) != 1:
            r.check(False, f"08.{cod}", str(chaves))
    r.check(iguais == 49, "08.mesma_chave_nas_fontes", str(iguais))
    r.check(pisos_coerentes == 49, "08.piso_nunca_contradiz", str(pisos_coerentes))


def test_09_regua_do_percentual(r):
    casos = (
        ("🎟 20% OFF acima de R$199, limite R$50", "20% OFF, Limite de R$ 50 OFF", "igual"),
        ("🎟 20% OFF acima de R$199, limite R$50", "🎟 20% OFF acima de R$ 199, limite R$ 50", "igual"),
        ("🎟 20% OFF acima de R$199, limite R$50", "🎟 20% OFF acima de R$199, limite R$100", "conflito"),
        ("🎟 20% OFF acima de R$199, limite R$50", "🎟 20% OFF acima de R$99, limite R$50", "conflito"),
        ("🎟 15% OFF em Compras até R$ 800", "🎟 15% OFF em Compras até R$ 500", "conflito"),
        ("🎟 20% OFF", "🎟 20% OFF", "igual"),
        ("🎟 20% OFF", "🎟 20% OFF acima de R$199, limite R$50", "igual"),
        ("🎟 10% OFF acima de R$ 99, limie R$ 300", "🎟 10% OFF acima de R$ 99, limite R$ 100", "compativel"),
        ("🎟 10% OFF acima de R$ 99, limie R$ 300", "🎟 10% OFF acima de R$ 99", "compativel"),
        ("🎟 Cupom 50% OFF limitado a R$20 + Cupons até R$500 OFF", "🎟 50% OFF limitado a R$20",
         "compativel"),
        ("🎟 20% OFF acima de R$ 99, limie R$ 300", "🎟 20% OFF acima de R$ 79", "conflito"),
        ("🎟 20% OFF", "🎟 25% OFF", "conflito"),
        # o percentual existe para o descritor ("5" de "1.5%") e a leitura de
        # condições não o achou: falha de leitura, não ausência
        ("🎟 Cupom 1.5% OFF", "🎟 5% OFF", "compativel"),
        # … e o outro % em comum NÃO o salva: sem o portão, "1.5%" × "5%"
        # casariam pelo 10% e o 5% sem leitura ficaria de fora (igual)
        ("🎟 Cupom 1.5% OFF\n🎟 10% OFF", "🎟 5% OFF\n🎟 10% OFF", "compativel"),
        # lista × avulso: compara PAR a PAR (Fada 15062 × Promotom 101163)
        ("🎟 10% OFF acima de R$79, limite R$40: PLACAR\n🎟 10% OFF acima de R$149, limite R$150: MELI",
         "10% OFF, Limite de R$ 40 OFF: PLACAR", "igual"),
        ("🎟 10% OFF acima de R$79, limite R$40: PLACAR\n🎟 10% OFF acima de R$149, limite R$150: MELI",
         "10% OFF, Limite de R$ 70 OFF: MIAMI6", "conflito"),
        # compra máxima escrita de dois jeitos (Magalu INFLUDUPLA18H, Fada 16624 × Promotom 107994)
        ("🎟 20% OFF em produtos de até R$800: INFLUDUPLA18H",
         "20% OFF em Compras até R$ 800: INFLUDUPLA18H", "igual"),
        # PAREAMENTO (revisão de segurança, bloqueador 3)
        # lista × lista: um par igual NÃO esconde o conflito do outro
        ("🎟 20% OFF, limite R$50\n🎟 30% OFF, limite R$50",
         "🎟 20% OFF, limite R$50\n🎟 30% OFF, limite R$80", "conflito"),
        # lista × lista: um par igual e outro ilegível → dúvida, não igual
        ("🎟 20% OFF, limite R$50\n🎟 30% OFF, limite R$50",
         "🎟 20% OFF, limite R$50\n🎟 30% OFF, limie R$ 80", "compativel"),
        # composições diferentes dos DOIS lados → dúvida
        ("🎟 20% OFF, limite R$50\n🎟 30% OFF, limite R$50",
         "🎟 20% OFF, limite R$50\n🎟 40% OFF, limite R$50", "compativel"),
        # mesmo % com tetos diferentes na lista × avulso que é um deles
        ("🎟 10% OFF, limite R$40\n🎟 10% OFF, limite R$150", "🎟 10% OFF, limite R$40", "igual"),
        # … × avulso sem teto: cabe nos dois → ambíguo, não igual
        ("🎟 10% OFF, limite R$40\n🎟 10% OFF, limite R$150", "🎟 10% OFF", "compativel"),
        # … × avulso com teto que não é nenhum dos dois → conflito
        ("🎟 10% OFF, limite R$40\n🎟 10% OFF, limite R$150", "🎟 10% OFF, limite R$70", "conflito"),
        # lista × lista com o mesmo % repetido: par a par, um uso cada
        ("🎟 10% OFF, limite R$40\n🎟 10% OFF, limite R$150",
         "🎟 10% OFF, limite R$150\n🎟 10% OFF, limite R$40", "igual"),
        ("🎟 10% OFF, limite R$40\n🎟 10% OFF, limite R$150",
         "🎟 10% OFF, limite R$40\n🎟 10% OFF, limite R$70", "conflito"),
        # MENÇÃO no título do valor que o texto detalha: um cupom, não dois.
        # Sem isso a menção casava com o avulso e ESCONDIA o conflito da
        # linha detalhada (limite 50 × limite 100 dava "igual")…
        ("Cupom 20% OFF Mercado Livre\n\n🎟 20% OFF, limite R$50",
         "🎟 20% OFF, limite R$100", "conflito"),
        # … e o mesmo cupom com título virava dúvida de pareamento
        # (Fada 15168 × Promotom 101565, o mesmo VAICRAQUE; 146 pares reais)
        ("Possível cupom 50% OFF Amazon\n\n🎟 50% OFF acima de R$80, limite R$50: VAICRAQUE",
         "Cupom Amazon\n\n50% OFF em R$ 80, limite de R$ 50 OFF: VAICRAQUE", "igual"),
        # o tutorial repete o % do título: o mesmo benefício conta uma vez
        ("🔥 Cupom 30% OFF Mercado Livre\n4️⃣ Resgate o cupom de 30% OFF",
         "Cupom 30% OFF Mercado Livre\n4 Resgate o cupom de 30% OFF", "igual"),
        # avulso que cabe em DOIS cupons da lista com o mesmo teto (Promotom
        # 101184 × Fada 15076): não se prova qual → dúvida, não igual
        ("🎟 10% OFF acima de R$79, limite R$40\n🎟 10% OFF acima de R$99, limite R$40",
         "10% OFF, Limite de R$ 40 OFF", "compativel"),
        # menção seca × lista com dois cupons do mesmo %: dúvida
        ("Próximo Cupom 15% OFF Mercado Livre",
         "🎟 15% OFF acima de R$79, limite R$29\n🎟 15% OFF acima de R$79, limite R$60",
         "compativel"),
    )
    for a, b, esperado in casos:
        r.check(_r(a, b) == esperado and _r(b, a) == esperado,
                f"09.{a[2:24]}×{b[2:24]}", f"{_r(a, b)} / {_r(b, a)}")
    # benefícios lidos sem nenhum valor em comum: com leitura exigida é falha
    # de leitura (dúvida); sem leitura exigida (valor), o critério de antes
    vinte, trinta = beneficios_declarados("🎟 20% OFF"), beneficios_declarados("🎟 30% OFF")
    r.check(CL._condicoes(vinte, trinta, exige_leitura=True) == "condicao_incerta"
            and CL._condicoes(vinte, trinta, exige_leitura=False) == "igual",
            "09.sem_valor_em_comum_exige_leitura")
    # perfil explícito (sem texto) não tem leitura a exigir: o critério de antes
    r.check(CL.compativeis(CL.Perfil("", "20", frozenset(), False),
                           CL.Perfil("", "20", frozenset(), False)) == "igual",
            "09.perfil_explicito_como_antes")


def test_10_regua_do_valor(r):
    # caso real do dono (14/10): Fada 17836 × Promotom 111397, o mesmo cupom
    r.check(_r("🔥 Cupom R$60 OFF", "R$ 60 OFF em R$ 499", SHP) == "igual",
            "10.regra_do_dono_preservada")
    r.check(_r("🎟 R$ 30 OFF em R$ 299", "🎟 R$ 30 OFF em R$ 399", SHP) == "conflito",
            "10.minimos_diferentes")
    r.check(_r("🎟 R$ 20 OFF nas compras acima de R$ 99", "🎟 R$ 20 OFF em R$ 149", SHP)
            == "conflito", "10.piso_lido_alem_da_assinatura")
    r.check(_r("🎟 R$ 20 OFF em R$ 99, limie R$ 300", "🎟 R$ 20 OFF em R$ 99", SHP)
            == "compativel", "10.valor_com_residuo_nao_e_igual")
    r.check(_r("Cupom Shopee 20/69", "🎟 R$20 OFF em R$69", SHP) == "igual",
            "10.titulo_abreviado_como_antes")
    # lista × avulso, par a par (Fada 15103 × Promotom 101245, o mesmo H4RR701)
    lista = "🚨 CUPOM SHOPEE 🚨\n\n🎟 R$5 OFF em R$25: H4RR701\n🎟 R$10 OFF em R$60: 74YN12"
    r.check(_r(lista, "Cupom Shopee\n\nR$ 5 OFF em R$ 25: H4RR701", SHP) == "igual",
            "10.lista_contem_o_avulso")
    r.check(_r(lista, "Cupom Shopee\n\nR$ 5 OFF em R$ 40: OUTRO", SHP) == "conflito",
            "10.lista_sem_o_avulso")
    # o par é do MESMO desconto: o R$10 da lista não "salva" o R$5 de mínimo
    # diferente (a assinatura não lê "nas compras acima de"; a leitura lê)
    r.check(_r("🎟 R$5 OFF nas compras acima de R$ 99\n🎟 R$10 OFF", "🎟 R$ 5 OFF em R$ 149", SHP)
            == "conflito", "10.par_so_do_mesmo_desconto")
    # o MESMO resíduo dos dois lados é o mesmo texto (Fumotom 32738 × Promotom 109813)
    cofrinho = ("Deposite R$ 200 no Cofrinho Mercado Livre e receba um cupom R$ 30 OFF "
                "(Leia o regulamento)")
    r.check(_r(cofrinho, cofrinho) == "igual", "10.mesmo_residuo_nao_separa")
    r.check(_r(cofrinho, cofrinho.replace("R$ 200", "R$ 500")) == "compativel",
            "10.residuo_diferente_nao_e_igual")
    r.check(_r("🎟 10% OFF acima de R$ 99, limie R$ 300", "🎟 10% OFF acima de R$ 99, limie R$ 300")
            == "igual", "10.mesmo_erro_de_digitacao_dos_dois_lados")


def _posts(ns):
    async def corpo(c):
        for n in ns:
            await E.pub(n)
    return len(E.cenario(corpo).no_canal(E.GRUPO_DESTINO))


def test_11_pipeline_real_frente_m(r):
    fada = msg(FADA, "🔥 Cupom Mercado Livre\n\n🎟 20% OFF acima de R$199, limite R$50\n\n"
                     "✅ Resgate aqui: https://meli.la/x", urls_longas=[PAG], plat=ML)
    prom = msg(PROMOTOM, "Cupom Mercado Livre\n\n20% OFF, Limite de R$ 50 OFF\n\n"
                         "-Resgate aqui: https://meli.la/y", urls_longas=[OUTRA], plat=ML)
    r.check(_posts([fada, prom]) == 1 and _posts([prom, fada]) == 1,
            "11.mesmo_cupom_formatos_diferentes_um_post")
    outro_teto = msg(SAMUEL, "🔥 Cupom Mercado Livre\n\n🎟 20% OFF acima de R$199, limite R$100"
                             "\n\n⭐️ Resgate aqui: https://meli.la/z", urls_longas=[OUTRA], plat=ML)
    r.check(_posts([fada, outro_teto]) == 2, "11.tetos_diferentes_dois_posts")
    ilegivel = msg(SAMUEL, "🔥 Cupom Mercado Livre\n\n🎟 20% OFF acima de R$199, limie R$ 300"
                           "\n\n⭐️ Resgate aqui: https://meli.la/w", urls_longas=[OUTRA], plat=ML)
    r.check(_posts([fada, ilegivel]) == 2, "11.teto_ilegivel_a_regua_nao_junta")


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('SamuelF3lipePromo',), texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "CONDIÇÕES DO BENEFÍCIO (E4) · piso, teto e compra máxima com estado"))
