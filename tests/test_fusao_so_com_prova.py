"""
FUSÃO SÓ COM PROVA — revisão de segurança do E4 (condições do benefício).

Regra do dono (18/11/2026): quando o bot não consegue PROVAR que é a mesma
promoção, ele não une duas ofertas só porque parecem parecidas. Duplicata
revisável é melhor que fusão errada que esconde uma promoção diferente.

Bloqueador 1 — "20% OFF ⏎ limie R$ 300": o R$ 300 da linha seguinte sumia.
O benefício saía sem teto e sem resíduo (teto AUSENTE), a chave saía `p:20`
— a MESMA do "20% OFF" seco de outra fonte — e a régua dava "igual" contra
"20% OFF, limite R$ 100". Agora o valor que a leitura não entende numa linha
COLADA ao bloco do benefício é resíduo dele, e a chave carrega a dúvida.
Sem anexar todo R$ da mensagem: linha em branco separa bloco, preço antes
do benefício não gruda, e condição reconhecida no meio de uma linha com
assunto próprio ("Assine Meli+ a partir de R$ 9,90") não é do cupom.

Bloqueador 2 — o pipeline inteiro: banco limpo, duas fontes, nas duas ordens
e simultâneo, em SOMBRA e em ATIVO. Quem decide, em cada caso:
  · a CHAVE (resolucao_identidade, ramo `cupb` sem nome) — com a marca de
    dúvida, `p:20?r$300` ≠ `p:20`: db_overlap_posts não acha família;
  · sem família, familia.lancamento_cupom → cupom_lancamento.classificar:
    condição incerta = INCERTO (beneficio_incomparavel) → post novo nos
    dois modos; só o PROVADO igual vira JUNTA (e só em ATIVO);
  · com família por NOME (`cupb|<nome>`, INV-E3: o nome é a identidade),
    classificar dá MANTER para a condição incerta — o contrato de hoje,
    fixado aqui (05) e levado ao dono; o conflito DECLARADO separa (06).

    python tests/test_fusao_so_com_prova.py

  01  bloqueador 1, casos a–f: leitura, chave e régua
  02  a chave de identidade carrega a dúvida (post_da_familia não a casa)
  03  pipeline: "20% OFF" × "20% OFF ⏎ limie R$ 300" → 2 posts (12 cenários)
  04  pipeline: o erro na MESMA linha → 2 posts (12 cenários)
  05  pipeline: família por NOME e condição incerta → 1 post (contrato atual)
  06  pipeline: família por NOME e conflito DECLARADO → ATIVO separa
  07  pipeline: contraste — o provado igual junta em ATIVO, nunca em SOMBRA
  08  pipeline: o MESMO resíduo nas duas fontes (exceção do _par) → 1 post
"""
import asyncio
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_cupom_sem_codigo import (                             # noqa: E402
    FADA, PROMOTOM, cenario, msg, publicar)
from test_cupom_lancamento import _Modo, _lento                  # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from logger import log_out                                       # noqa: E402
from pipeline import cupom_lancamento as CL                      # noqa: E402
from pipeline import origem                                      # noqa: E402
from pipeline.assunto_oferta import (                            # noqa: E402
    _ESCOPO_BENEFICIO, AUSENTE, DECLARADA, assinatura_do_beneficio,
    beneficios_declarados)
from pipeline.identidade_oferta import identidades               # noqa: E402

ML = "mercadolivre"
PAG = "https://www.mercadolivre.com.br/ofertas/cupons-da-semana"
OUTRA = "https://www.mercadolivre.com.br/ofertas/outra-pagina"
CAB = "Cupom Mercado Livre\n\n"
SECO = CAB + "🎟 20% OFF"
LIMIE = CAB + "20% OFF\nlimie R$ 300"            # o caso do bloqueador 1
LIMIE_LINHA = CAB + "20% OFF limie R$ 300"       # o erro na mesma linha
ORDENS = ("ab", "ba", "juntos")
MODOS = ("SOMBRA", "ATIVO")


def _r(a, b):
    """Régua nos DOIS sentidos; o resultado só vale se for o mesmo."""
    x = CL.compativeis(CL.perfil(a, ML), CL.perfil(b, ML))
    y = CL.compativeis(CL.perfil(b, ML), CL.perfil(a, ML))
    return x if x == y else f"ASSIMETRICA {x}/{y}"


def _leitura(texto):
    return [(b.valor, b.piso.estado, b.piso.valor, b.teto.estado, b.teto.valor,
             b.residuo) for b in beneficios_declarados(texto)]


def test_01_bloqueador_1_casos_a_f(r):
    a = "Cupom Mercado Livre\n\n20% OFF, limite R$ 100"
    # a) erro de digitação na MESMA linha: o R$ 300 é resíduo, nunca some
    r.check(_leitura(LIMIE_LINHA) == [("20", AUSENTE, "", AUSENTE, "", ("r$300",))],
            "01a.mesma_linha_residuo", _leitura(LIMIE_LINHA))
    r.check(_r(LIMIE_LINHA, a) == "compativel" and _r(LIMIE_LINHA, SECO) == "compativel",
            "01a.mesma_linha_nunca_igual", f"{_r(LIMIE_LINHA, a)} {_r(LIMIE_LINHA, SECO)}")
    # b) erro de digitação na linha SEGUINTE (o caso do dono)
    r.check(_leitura(LIMIE) == [("20", AUSENTE, "", AUSENTE, "", ("r$300",))],
            "01b.linha_seguinte_residuo", _leitura(LIMIE))
    r.check(_r(LIMIE, a) == "compativel" and _r(LIMIE, SECO) == "compativel",
            "01b.linha_seguinte_nunca_igual", f"{_r(LIMIE, a)} {_r(LIMIE, SECO)}")
    # c) condição RECONHECIDA na linha seguinte: vira teto declarado
    c = CAB + "20% OFF\nlimite R$ 300"
    r.check(_leitura(c) == [("20", AUSENTE, "", DECLARADA, "300", ())],
            "01c.condicao_na_linha_seguinte", _leitura(c))
    r.check(_r(c, a) == "conflito" and _r(c, CAB + "20% OFF, limite R$ 300") == "igual",
            "01c.regua_com_o_teto_lido", f"{_r(c, a)}")
    # c) … TODA forma reconhecida que abre a linha é condição do benefício
    # anterior. Antes só "limite/limitado/máximo/mínimo/válido/acima"
    # abriam linha de condição; "até R$ 50 OFF", "em compras acima de",
    # "pedido mínimo", "entre", "sem mínimo"… SUMIAM — e o cupom ficava
    # "igual" ao de limite R$ 100 e mínimo R$ 199
    ref = CAB + "20% OFF, limite R$ 100\nacima de R$ 199"
    linhas = (("até R$ 50 OFF", "teto", "50"), ("teto R$ 50", "teto", "50"),
              ("desconto máximo R$ 50", "teto", "50"),
              ("em compras acima de R$ 99", "piso", "99"),
              ("nas compras acima de R$ 99", "piso", "99"),
              ("para compras acima de R$ 99", "piso", "99"),
              ("a partir de R$ 99", "piso", "99"), ("pedidos acima de R$ 99", "piso", "99"),
              ("pedido mínimo R$ 99", "piso", "99"), ("em R$ 99", "piso", "99"),
              ("sem mínimo", "piso", "0"), ("entre R$ 100 e R$ 500", "piso", "100"),
              ("em compras até R$ 800", "compra_max", "800"))
    for seg, papel, valor in linhas:
        t = CAB + "🎟 20% OFF\n" + seg
        bs = beneficios_declarados(t)
        lida = len(bs) == 1 and getattr(bs[0], papel).estado == DECLARADA \
            and getattr(bs[0], papel).valor == valor
        r.check(lida and _r(t, ref) != "igual", f"01c.linha_de_condicao.{seg}",
                f"{_leitura(t)} {_r(t, ref)}")
    # "até R$ N OFF" sem benefício a que pertencer É o benefício (Figurinhas):
    # antes não era lido, e a dúvida ao lado dele ficava invisível à régua
    fig = "Shopee Figurinhas, ganhe cupons de até R$ 100 OFF"
    r.check([(b.tipo, b.valor) for b in beneficios_declarados(fig)] == [("v", "100")],
            "01c.ate_sem_dono_e_o_beneficio", str(_leitura(fig)))
    duvida = "Cupons de até R$ 100 OFF\nlimie R$ 300"
    r.check(_leitura(duvida) == [("100", AUSENTE, "", AUSENTE, "", ("r$300",))]
            and assinatura_do_beneficio(duvida) == ("v:100?r$300",),
            "01c.ate_beneficio_carrega_a_duvida", f"{_leitura(duvida)}")
    r.check(len(beneficios_declarados(CAB + "🎟 20% OFF\naté R$ 50 OFF")) == 1
            and len(beneficios_declarados(CAB + "🎟 20% OFF até R$ 50 OFF")) == 1,
            "01c.ate_com_dono_e_teto_nunca_outro_beneficio")
    # moeda que não é "R$": a leitura não entende — dúvida, nunca ausência.
    # Caso real: Fada 14133 (13/05) "limite $150" — o teto sumia (`p:10`)
    fada_14133 = ("🔥 Cupom Amazon APP\n\n🎟 10% OFF acima de R$ 300, limite $150: "
                  "DIADECUPOM\n\n✅ Resgate aqui:\nhttps://amzn.to/4361e2E")
    r.check(assinatura_do_beneficio(fada_14133) == ("p:10?$150",)
            and _r(fada_14133, CAB + "🎟 10% OFF acima de R$ 300") == "compativel",
            "01a.moeda_sem_r_e_duvida", str(assinatura_do_beneficio(fada_14133)))
    # o resíduo guarda o número INTEIRO: com só o 1º dígito, "limitado a 1000
    # moedas" e "a 1500 moedas" eram o MESMO resíduo e a exceção do _par os
    # declarava iguais (Samuel 120272 F4BIBANG50 × Promotom 111081 WFKD59ZLQT,
    # cupons diferentes)
    mil = "🔥 Cupom Shopee 50% Cashback em moedas, limitado a 1000 moedas"
    r.check(_r(mil, mil.replace("1000", "1500")) == "compativel" and _r(mil, mil) == "igual",
            "01a.residuo_com_o_numero_inteiro",
            f"{_r(mil, mil.replace('1000', '1500'))} {_leitura(mil)}")
    rf = CAB + "🎟 20% OFF em RF$ 500"
    r.check(_leitura(rf) == [("20", AUSENTE, "", AUSENTE, "", ("rf$500",))],
            "01a.moeda_com_erro_e_duvida", str(_leitura(rf)))
    # d) linha seguinte IRRELEVANTE
    d1 = CAB + "20% OFF\nAssine Meli+ a partir de R$ 9,90"
    r.check(_leitura(d1) == [("20", AUSENTE, "", AUSENTE, "", ())],
            "01d.assunto_proprio_nao_e_condicao", _leitura(d1))
    r.check(_r(d1, SECO) == "igual", "01d.assunto_proprio_nao_separa", _r(d1, SECO))
    # … sem forma de condição reconhecida, o valor colado não é lido:
    # dúvida (duplicata revisável), nunca condição, nunca ausência
    d2 = CAB + "20% OFF\nAssine Meli+ por R$ 9,90"
    r.check(_leitura(d2) == [("20", AUSENTE, "", AUSENTE, "", ("r$9.9",))]
            and _r(d2, SECO) == "compativel", "01d.valor_colado_nao_lido_e_duvida",
            f"{_leitura(d2)} {_r(d2, SECO)}")
    # … depois de uma linha em branco é outro bloco: nada gruda
    d3 = CAB + "20% OFF\n\nAssine Meli+ por R$ 9,90"
    r.check(_leitura(d3) == [("20", AUSENTE, "", AUSENTE, "", ())]
            and _r(d3, SECO) == "igual", "01d.linha_em_branco_separa", _leitura(d3))
    # e) duas condições e dois benefícios em linhas separadas
    e = "Cupons Mercado Livre\n\n20% OFF\nlimite R$ 50\n30% OFF\nlimite R$ 100"
    r.check(_leitura(e) == [("20", AUSENTE, "", DECLARADA, "50", ()),
                            ("30", AUSENTE, "", DECLARADA, "100", ())],
            "01e.cada_condicao_no_seu_beneficio", _leitura(e))
    r.check(_r(e, CAB + "20% OFF, limite R$ 50\n30% OFF, limite R$ 100") == "igual"
            and _r(e, CAB + "20% OFF, limite R$ 100\n30% OFF, limite R$ 50") == "conflito"
            and _r(e, CAB + "30% OFF, limite R$ 50") == "conflito",
            "01e.regua_par_a_par")
    e2 = "Cupons Mercado Livre\n\n20% OFF\nacima de R$ 99\nlimite R$ 50"
    r.check(_leitura(e2) == [("20", DECLARADA, "99", DECLARADA, "50", ())],
            "01e.duas_condicoes_em_duas_linhas", _leitura(e2))
    # f) preço de produto que NÃO é condição do cupom
    f1 = "🔥 Air Fryer Mondial 4L\n\n💵 R$ 299\n🎟 Cupom 10% OFF"
    r.check(_leitura(f1) == [("10", AUSENTE, "", AUSENTE, "", ())],
            "01f.preco_antes_do_cupom_nao_gruda", _leitura(f1))
    f3 = "🔥 Cupom Mercado Livre 10% OFF\n\nAir Fryer Mondial por R$ 299"
    r.check(_leitura(f3) == [("10", AUSENTE, "", AUSENTE, "", ())],
            "01f.preco_em_outro_bloco_nao_gruda", _leitura(f3))
    # … colado ao cupom: nunca vira condição; é dúvida, não "igual"
    f4 = "🔥 Cupom Mercado Livre 10% OFF\nAir Fryer Mondial por R$ 299"
    r.check(_leitura(f4) == [("10", AUSENTE, "", AUSENTE, "", ("r$299",))]
            and _r(f4, CAB + "10% OFF") == "compativel",
            "01f.preco_colado_e_duvida_nunca_condicao", _leitura(f4))
    # o CORTE do escopo (300 caracteres) no meio da linha seguinte — "🎟 R$ 70
    # O" sem o "FF" — não é benefício nem resíduo: é a janela que cortou
    linha = "🎟 20% OFF, limite R$ 50\n"
    cab = "Cupons Mercado Livre\n"
    corte = (cab + "a" * (_ESCOPO_BENEFICIO - 9 - len(cab) - 1 - len(linha)) + "\n" + linha
             + "🎟 R$ 70 OFF em R$ 500")
    r.check(corte[:_ESCOPO_BENEFICIO].endswith("\n🎟 R$ 70 O")
            and assinatura_do_beneficio(corte) == ("p:20-50",),
            "01f.corte_do_escopo_nao_vira_residuo", str(assinatura_do_beneficio(corte)))
    # frete grátis com mínimo, colado: é outro benefício, não condição do %
    frete = CAB + "20% OFF\n🚚 Frete grátis acima de R$ 79"
    r.check(_leitura(frete) == [("20", AUSENTE, "", AUSENTE, "", ())],
            "01f.frete_nao_e_condicao_do_percentual", _leitura(frete))


def test_02_chave_carrega_a_duvida(r):
    seco = msg(FADA, SECO, urls_longas=[PAG], plat=ML)
    duvida = msg(PROMOTOM, LIMIE, urls_longas=[OUTRA], plat=ML)
    linha = msg(PROMOTOM, LIMIE_LINHA, urls_longas=[OUTRA], plat=ML)
    r.check(identidades(seco) == [f"{ML}|cupb|p:20"], "02.seco", str(identidades(seco)))
    r.check(identidades(duvida) == identidades(linha) == [f"{ML}|cupb|p:20?r$300"],
            "02.duvida_na_chave", f"{identidades(duvida)} {identidades(linha)}")
    # o teto LIDO entra na chave como sempre; a dúvida nunca vira teto
    r.check(assinatura_do_beneficio(CAB + "20% OFF\nlimite R$ 300") == ("p:20-300",),
            "02.teto_lido_na_chave")


# ─────────────────────────────────────────────────────────────────
# Pipeline completo (publicacao.enviar), banco limpo a cada cenário
# ─────────────────────────────────────────────────────────────────
class _Captura(logging.Handler):
    MARCAS = ("[CUPOM_", "[OVERLAP_MATCH]", "[CUPOM_ADOTA", "[VALOR_")

    def __init__(self):
        super().__init__()
        self.linhas = []

    def emit(self, rec):
        m = rec.getMessage()
        if any(x in m for x in self.MARCAS):
            self.linhas.append(m)


def _cena(a, b, modo, ordem):
    """Publica `a` (Fada) e `b` (Promotom) na `ordem`, no `modo`. Devolve
    (posts criados no canal, post de cada mensagem, linhas de decisão)."""
    h = _Captura()
    log_out.addHandler(h)
    out = {}
    try:
        with _Modo(modo):
            async def corpo(c):
                na = msg(FADA, a, urls_longas=[PAG], plat=ML)
                nb = msg(PROMOTOM, b, urls_longas=[OUTRA], plat=ML)
                if ordem == "juntos":
                    _lento(c)
                    await asyncio.gather(publicar(na), publicar(nb))
                else:
                    for n in ((na, nb) if ordem == "ab" else (nb, na)):
                        await publicar(n)
                out["novos"] = c.novos
                out["posts"] = [origem.consultar(n.chat, n.msg_id) for n in (na, nb)]
            cenario(corpo)
    finally:
        log_out.removeHandler(h)
    out["linhas"] = h.linhas
    return out


def _marcas(linhas):
    return [l.split("] ")[0].split("[")[-1] + ("/" + l.split("motivo=")[1].split()[0]
                                               if "motivo=" in l else "")
            for l in linhas if "[CUPOM_" in l]


def _matriz(r, nome, a, b, esperado):
    """`esperado`: {modo: nº de posts} — vale nas três ordens."""
    for modo in MODOS:
        for ordem in ORDENS:
            o = _cena(a, b, modo, ordem)
            dist = len({p for p in o["posts"] if p is not None})
            r.check(o["novos"] == dist == esperado[modo] and None not in o["posts"],
                    f"{nome}.{modo}.{ordem}",
                    f"novos={o['novos']} posts={o['posts']} {_marcas(o['linhas'])}")
            if ordem == "ab":
                yield modo, o


def test_03_pipeline_condicao_incerta_na_linha_seguinte(r):
    for modo, o in _matriz(r, "03", SECO, LIMIE, {"SOMBRA": 2, "ATIVO": 2}):
        # quem decidiu: nenhuma família por chave; a régua disse INCERTO
        r.check(not any("[OVERLAP_MATCH]" in l for l in o["linhas"]),
                f"03.{modo}.sem_familia_pela_chave", str(o["linhas"]))
        r.check(_marcas(o["linhas"]) == ["CUPOM_INCERTO/beneficio_incomparavel"],
                f"03.{modo}.regua_registra_a_duvida", str(_marcas(o["linhas"])))


def test_04_pipeline_condicao_incerta_na_mesma_linha(r):
    for _modo, _o in _matriz(r, "04", SECO, LIMIE_LINHA, {"SOMBRA": 2, "ATIVO": 2}):
        pass


def test_05_familia_por_nome_e_condicao_incerta(r):
    # CONTRATO ATUAL (INV-E3: o nome declarado é a identidade da campanha):
    # `cupb|lojas-oficiais` dos dois lados → db_overlap_posts acha a família;
    # classificar dá MANTER (beneficio_incomparavel fora de
    # _INCERTO_COM_FAMILIA) → 1 post. Fixado aqui para que mudar seja uma
    # decisão do dono, com o impacto medido — nunca efeito colateral.
    nome = "Cupom Mercado Livre Lojas Oficiais\n\n"
    for modo, o in _matriz(r, "05", nome + "🎟 20% OFF", nome + "20% OFF\nlimie R$ 300",
                           {"SOMBRA": 1, "ATIVO": 1}):
        r.check(any("[OVERLAP_MATCH]" in l and "lojas-oficiais" in l for l in o["linhas"]),
                f"05.{modo}.familia_pelo_nome", str(o["linhas"]))
        r.check(_marcas(o["linhas"]) == [], f"05.{modo}.manter_sem_linha",
                str(_marcas(o["linhas"])))


def test_06_familia_por_nome_e_conflito_declarado(r):
    # [Valor completo, regra do dono 21/11] "20% OFF, limite R$ 50" × "…
    # limite R$ 100": valores completos diferentes → a família recusa o post
    # do mesmo nome ([VALOR_DIFERENTE]) nos DOIS modos; a separação não
    # depende mais da Frente M (antes: SOMBRA 1 post — o cupom de R$ 100
    # sumia —, ATIVO 2 pela régua).
    nome = "Cupom Mercado Livre Lojas Oficiais\n\n"
    for modo, o in _matriz(r, "06", nome + "🎟 20% OFF, limite R$ 50",
                           nome + "20% OFF, limite R$ 100", {"SOMBRA": 2, "ATIVO": 2}):
        r.check(any("[VALOR_DIFERENTE]" in l for l in o["linhas"]),
                f"06.{modo}.valor_diferente_separa", str(o["linhas"][-3:]))
        r.check(_marcas(o["linhas"]) == [], f"06.{modo}.regua_sem_caso",
                str(_marcas(o["linhas"])))


def test_07_contraste_o_provado_igual_junta(r):
    # "20% OFF" seco × "20% OFF, limite R$ 300": a condição está declarada
    # de um lado e AUSENTE do outro (regra do dono, 15/10) — igual provado.
    for modo, o in _matriz(r, "07", SECO, CAB + "20% OFF, limite R$ 300",
                           {"SOMBRA": 2, "ATIVO": 1}):
        esperado = ("CUPOM_ENCONTRO/mesmo_lancamento" if modo == "ATIVO"
                    else "CUPOM_ENCONTRO_SOMBRA/mesmo_lancamento")
        r.check(_marcas(o["linhas"]) == [esperado], f"07.{modo}.encontro",
                str(_marcas(o["linhas"])))


def test_08_mesmo_residuo_nas_duas_fontes(r):
    # Exceção do _par (bloqueador 3, NÃO alterada): o mesmo resíduo dos dois
    # lados é o mesmo texto. A chave `p:20?r$300` é a mesma → família pela
    # chave → a régua diz igual → 1 post. Fixado para a decisão do dono.
    for modo, o in _matriz(r, "08", LIMIE, CAB + "🎟 20% OFF\nlimie R$ 300",
                           {"SOMBRA": 1, "ATIVO": 1}):
        r.check(any("[OVERLAP_MATCH]" in l and "p:20?r$300" in l for l in o["linhas"]),
                f"08.{modo}.familia_pela_chave_marcada", str(o["linhas"]))


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom',))
    sys.exit(rodar(globals(), "FUSÃO SÓ COM PROVA · revisão de segurança do E4"))
