"""
IDENTIDADE NUMÉRICA DO CUPOM SEM CÓDIGO — provas de segurança (F4).

Regra do dono (22/11): o benefício decide a identidade; o nome é auxiliar;
o link é evidência complementar. Campo declarado igual dos dois lados é
compatível; campo de um lado só não separa; campo declarado diferente dos
dois lados é conflito; ambíguo não é igual nem ausência; e o número igual
SOZINHO nunca junta. Na dúvida, não funde.

Textos reais das 5 fontes (prévia pública, 01/10–21/11), páginas reais dos
links (destino lido pelo cabeçalho). Onde o corpus não tem o par do cenário
(nenhum cupom SEM código com o mesmo % e teto diferente, nem com o mesmo
%+teto e piso diferente, em 7 semanas), o texto é o real com UM campo
trocado — marcado "variante" no nome.

  01  retrato da assinatura numérica (pura)
  02  o mesmo benefício escrito diferente = 1 post (21/11; Prime 40%/300)
  03  Higiene × Colgate (28/10, o mesmo cupom 35%/200): continua 1 post
  04  mesmo percentual, limite diferente = 2 posts
  05  mesmo percentual e limite, piso diferente (os dois declaram) = 2
  06  mesmo valor, categoria incompatível = 2; mesma categoria = 1
  07  dado incompleto não prova igualdade (Moda × R$40/299; Tech ×
      Figurinhas; e as recusas da ponte: outra página, vitrine, mesma
      fonte, nomes que brigam)
  08  níveis de detalhe diferentes, mesma página única = 1 post
  09  lista pareia cupom a cupom
  10  código declarado mantém a identidade do código
  11  produto e live nunca viram cupom pelo número
  12  edição da mesma mensagem: o mesmo post
  13  SOMBRA só registra; Mercado Livre e Shopee: a Frente M decide
  14  ambiguidade: dois posts possíveis → nenhum é escolhido
  15  lista longa: o cupom DEPOIS da janela de 300 letras não vira conflito
      (veto do valor completo só com confirmação do texto inteiro); o que
      a lista não tem segue vetado
  16  páginas canônicas na ponte: mesma página junta (prova=numeros), dois
      links curtos da mesma página não divergem, páginas específicas (com
      evidência) diferentes não juntam, vitrine e raiz nunca provam sozinhas
  17  ponte por números, ponta a ponta, em textos reais (Promotom 114898 ×
      Fada 18720)
  18  página DESCONHECIDA (sem evidência): nunca prova, nunca diverge; as
      quatro classes (raiz, vitrine, específica com evidência, desconhecida)
  19  compatibilidade não prova página: ESPECIFICA só com prova afirmativa
      (fontes diferentes, um cupom completo, identidade estrita, nomes);
      compatível, igual sem condição, mesma fonte, lista, apagado e fundido
      → DESCONHECIDA, e a página não prova
  20  regressão: a página só se liga ao texto pelo que o post EXIBE — a
      posse (oferta_index) guarda a página antiga quando o mesmo post muda
      de cupom e de página, e isso nunca vira evidência

Cada cenário de publicação roda nas duas ordens e com as mensagens
simultâneas.

    python tests/test_identidade_numerica.py
"""
import asyncio
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_encontro_por_destino as D                           # noqa: E402
import test_espelho_cupons as E                                 # noqa: E402
from test_cupom_lancamento import _Modo                         # noqa: E402
from test_cupom_sem_codigo import FADA, PROMOTOM, SAMUEL        # noqa: E402
from test_valor_completo import real                            # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from logger import log_out                                      # noqa: E402
from pipeline import familia, identidade_numerica as IN         # noqa: E402
from pipeline.identidade_oferta import identidades              # noqa: E402

FUMOTOM = -1003775401737
FADAPROMOS = -1002389711530

# ── páginas reais (destino dos links, lido pelo cabeçalho) ───────
PSP_PRIME = "https://www.amazon.com.br/promotion/psp/AMAFK189VQCOC"     # 01–02/11
PSP_MODA = "https://www.amazon.com.br/promotion/psp/A1XO9G983XYULR"     # 06/11
PSP_40_299 = "https://www.amazon.com.br/promotion/psp/A2NCD1UWMH34OW"   # 11/11
PSP_POKEMON = "https://www.amazon.com.br/promotion/psp/AP6O9OWF34MLU"   # 08/10
PSP_BELEZA = "https://www.amazon.com.br/promotion/psp/AVRBB6RTGMFKO"    # 05/10
PSP_AUTO = "https://www.amazon.com.br/promotion/psp/AOVC2RB4DZUDL"      # 05/10
AMZ_CACA = "https://www.amazon.com.br/b?node=223186559011"              # 21/11
AMZ_RAIZ = "https://www.amazon.com.br/"
AMZ_DEALS = "https://www.amazon.com.br/deals"                           # vitrine real
PSP_PRIMEIRA = "https://www.amazon.com.br/promotion/psp/A1PRIMEIRACOMPRA"
PSP_PRIMEIRA_REF = PSP_PRIMEIRA + "?ref_=apps_sf_mob&linkCode=ll2"      # outro link curto
PSP_OUTRA = "https://www.amazon.com.br/promotion/psp/A2OUTRACAMPANHA"
PSP_NOVA = "https://www.amazon.com.br/promotion/psp/A3PAGINANOVA00"
SHP_TECH = "https://shopee.com.br/m/espaco-tecnologia"
SHP_FIG = "https://shopee.com.br/m/shopee-figurinhas"
SHP_TV = "https://shopee.com.br/Smart-Tv-43-Philco-i.811034337.58207219245"

# ── corpus real ──────────────────────────────────────────────────
PROMOTOM_115073 = ("Liberou mais cupons! Cupom R$ 20 em R$ 60 Amazon\n\n"
                   "1. https://link.amazon/B0ejNSnYt\n2. https://link.amazon/B02poGmGp")
SAMUEL_128846 = ("🔥 mais cupons! Cupom R$ 20 em R$ 60 Amazon\n\n1. https://amzn.to/4oQ2a1b\n"
                 "2. https://amzn.to/4oQ2a1c\n\nanúncio")
FADA_18194 = ("🔥 NOVO CUPOM 40% OFF, limite R$ 300 (Exclusivo Prime)\n\n"
              "-O desconto aparece na finalização do pedido\n\n"
              "https://link.amazon/B03XHno93\nhttps://link.amazon/B0dX04rtO")
SAMUEL_124689 = ("🔥 Novo CUPOM 40% OFF, limite R$ 300 (Exclusivo Prime)\n\n"
                 "⭐️ Confira aqui: https://amzn.to/4BD21bh\n\n"
                 "👉 Torne-se Prime (30 dias de teste grátis)\nhttps://amzn.to/4zcUaPK\n\nanúncio")
PROMOTOM_112589 = ("Mais produtos adicionados! Exclusivo Prime: Cupom 40% OFF, limitado a R$ 300 OFF"
                   "\n\n-Lista 1 https://link.amazon/B04usmL2X\n-Lista 2 https://link.amazon/B0dpa9c4Z")
PROMOTOM_112084 = ("Cupom 35% OFF, Limite de R$ 200 em Hiigiene\n\n"
                   "-Lista (Clique em \"Mostrar mais\"): https://meli.la/1seLT2Q")
FADAPROMOS_14128 = "🔥 Cupom 35% OFF, limite R$200 em Colgate\n\nhttps://meli.la/2xBiteB"
SAMUEL_123766 = ("🔥 Cupom 35% OFF, limite de R$ 200 em Colgate\n\n⭐️ Válido na lista ↓ clique "
                 "em \"Mostrar mais\":\nhttps://meli.la/2R8FpWD\n\nanúncio")
PROMOTOM_110981 = ("Cupom Amazon 30% OFF em Pokémon TCG e Brinquedos\n\n"
                   "1 https://link.amazon/B05oUSMyR\n2 https://link.amazon/B03td2YJx")
SAMUEL_118965 = ("🔥 Próximo Cupom 20% OFF em Lojas Oficiais Mercado Livre\n\n👉 Resgate agora e "
                 "use meia-noite\n\nℹ️ Tutorial:\n1. Entre no APP: https://meli.la/1Rycq2B\n2. "
                 "Clique em \"Mais\" no canto inferior direito\n3. Entre em “Cupons relâmpago do "
                 "10.10\"\n4. Resgate o cupom de 20% OFF\n\nanúncio")
SAMUEL_119050 = ("🔥 Próximo Cupom 20% OFF em Entregas Full Mercado Livre\n\n👉 Resgate agora e "
                 "use meia-noite\n\nℹ️ Tutorial:\n1. Entre no APP: https://meli.la/21Ysiuo\n2. "
                 "Clique em \"Mais\" no canto inferior direito\n3. Entre em “Cupons relâmpago do "
                 "10.10\"\n4. Resgate o cupom de 20% OFF\n\nanúncio")
# A Mega Oferta Prime (05/10): a mesma lista nas fontes; cada linha é um cupom.
PROMOTOM_110729 = ("Cupons Amazon\n\n50% OFF em Móveis\nhttps://link.amazon/B0cNyPXcN\n\n"
                   "50% OFF no mais barato levando 2\nhttps://link.amazon/B0bUh3uJb\n\n"
                   "40% OFF em Reforma e Cozinha\nhttps://link.amazon/B0i7A5Vsw\n\n"
                   "30% OFF em Beleza\nhttps://link.amazon/B0ieo2SXI\n\n"
                   "30% OFF em Itens Automotivos\nhttps://link.amazon/B0gbIYeI2")
SAMUEL_119230_BELEZA = "🔥 Cupons Amazon\n\n🔹 30% OFF em Beleza\nhttps://amzn.to/4hOBxea"
SAMUEL_119230_AUTO = "🔥 Cupons Amazon\n\n🔹 30% OFF em Itens Automotivos\nhttps://amzn.to/4hDIUF0"
PROMOTOM_110729_BELEZA = "Cupons Amazon\n\n30% OFF em Beleza\nhttps://link.amazon/B0ieo2SXI"
SAMUEL_126005 = "🔥 Cupom Amazon - Só no app R$ 40 off em Moda\n\nhttps://amzn.to/4k2xFcc\n\nanúncio"
FADA_18478 = ("🚨 Novo Cupom Amazon\n\n🎟 R$40 OFF em R$299\n\n✅ Lista de produtos:\n"
              "https://link.amazon/B06Iy3Fjs")
FADA_17526 = "🔥 Novo Cupom Shopee Tech\n\n🎟 R$100 OFF em R$999\nhttps://s.shopee.com.br/40YmMTfcfQ"
SAMUEL_118710 = ("🔥 SHOPEE FIGURINHAS\n\n🎟 Colecione figurinhas e ganhe cupons de até R$100 OFF"
                 "\n\nhttps://s.shopee.com.br/5LCKQy7iOG\n\nanúncio")
FADAPROMOS_13434 = ("🔥 Smart Tv 43'' Philco Full Hd Tv Hdr10 Dolby P43cra\n\n✅ R$ 1157\n🎟 Resgate "
                    "cupom R$ 100 OFF aqui: https://s.shopee.com.br/60RwRHjaTq\n\n"
                    "https://s.shopee.com.br/6L4i48c31v\n\nanúncio")
PROMOTOM_114233 = "Cupom Amazon APP  25% OFF, Limite de R$ 40 OFF: BLACK25OFF  -Resgate aqui: https://amzn.to/4noiFF0"

# A lista "Cupons Amazon" do Promotom 114898 (19/11 04:45), 20 cupons: o
# "Ganhe R$ 100 em compras acima de R$ 999" (PSP AGABGJDX1LQDJ) está DEPOIS
# da janela de 300 letras do leitor E4. A Fada 18720 (19/11 12:18) é o
# mesmo R$ 100/999, na MESMA PSP (com o código 100BLACKOFF).
PROMOTOM_114898 = (
    "Cupons Amazon\n\nhttps://link.amazon/B0aoszoyo\n\nEconomize 50% em Spigen Watch BFCM "
    "Discounts\nhttps://link.amazon/B06jqk7lz\n\nSó no app: 50% off em Construção\n"
    "https://link.amazon/B04QzVCcv\n\nSó no app: 50% off em Itens Automotivoss\n"
    "https://link.amazon/B06gTqvAM\n\nEconomize 40% em EDC GAMING BFCM\nhttps://link.amazon/"
    "B00G3U1Po\n\n30% de desconto em 1 item(ns)\nhttps://link.amazon/B0a9IaO2Q\n\n30% de "
    "desconto em 1 item(ns)\nhttps://link.amazon/B07O0HgTf\n\nExclusivo Prime: A partir de "
    "R$10: Compre 6 e ganhe 30% OFF\nhttps://link.amazon/B07gPObPE\n\nSó no app - 30% off em "
    "Acessórios\nhttps://link.amazon/B0a4wxdIF\n\n25% de desconto em 8 item(ns)\nhttps://"
    "link.amazon/B02R1fWlT\n\n25% de desconto em 1 item(ns)\nhttps://link.amazon/B0dVjzSqE"
    "\n\n25% de desconto em 1 item(ns)\nhttps://link.amazon/B08LV4IZt\n\n25% de desconto em "
    "1 item(ns)\nhttps://link.amazon/B0ieD0PAe\n\n25% de desconto em 1 item(ns)\nhttps://"
    "link.amazon/B0iTI9tmk\n\n20% de desconto em 1 item(ns)\nhttps://link.amazon/B0a9Ru9bQ"
    "\n\n20% de desconto em 1 item(ns)\nhttps://link.amazon/B0irVDpBC\n\n20% de desconto em "
    "6 item(ns)\nhttps://link.amazon/B08bDfhtJ\n\nSó no app: 15% off em Philips\nhttps://"
    "link.amazon/B05m2stNP\n\nGanhe R$ 100 em compras acima de R$ 999\nhttps://link.amazon/"
    "B0e0OL17p\n\nR$ 400 OFF em Bebês\nhttps://link.amazon/B0hEa4rTn")
FADA_18720 = ("🚨 Novo Cupom Amazon\n\n🎟 R$100 OFF acima de R$999 100BLACKOFF\n\n"
              "https://link.amazon/B03NOngBp")
AMZ_BLACK = "https://www.amazon.com.br/blackfriday/2"                       # 1º link da lista
PSP_100_999 = "https://www.amazon.com.br/promotion/psp/AGABGJDX1LQDJ"       # 19/11

# ── variantes (texto real, UM campo trocado) ─────────────────────
SAMUEL_124689_SEM_LIMITE = SAMUEL_124689.replace("40% OFF, limite R$ 300", "40% OFF")
SAMUEL_124689_LIMITE_150 = SAMUEL_124689.replace("limite R$ 300", "limite R$ 150")
POKEMON_LIMITE_50 = PROMOTOM_110981.replace("30% OFF em", "30% OFF, limite R$ 50 em")
POKEMON_LIMITE_100 = PROMOTOM_110981.replace("30% OFF em", "30% OFF, limite R$ 100 em")
POKEMON_PISO_100 = PROMOTOM_110981.replace("30% OFF em", "30% OFF acima de R$ 100, limite R$ 50 em")
POKEMON_PISO_200 = PROMOTOM_110981.replace("30% OFF em", "30% OFF acima de R$ 200, limite R$ 50 em")
SAMUEL_119050_FADA = SAMUEL_119050.replace("🔥 ", "🚨 ")
ML_FULL_SEM_NOME = SAMUEL_119050.replace(
    "🔥 Próximo Cupom 20% OFF em Entregas Full Mercado Livre", "🚨 Cupom 20% OFF em Entregas Full")
DECORACAO_50 = "Cupons Amazon\n\n30% OFF em Decoração - limitado a R$ 50\nhttps://link.amazon/B0dCUUOrq"
FADA_18478_BELEZA = FADA_18478.replace("Novo Cupom Amazon", "Novo Cupom Amazon Beleza")
PRIME_R20_100 = FADA_18194.replace("40% OFF, limite R$ 300", "R$ 20 OFF em R$ 100")
OUTRO_CODIGO = PROMOTOM_114233.replace("BLACK25OFF", "PRIME25OFF")
# composições diferentes (cupom a mais dos DOIS lados): dúvida, nunca prova
PRIME_LISTA_A = FADA_18194.replace("(Exclusivo Prime)", "(Exclusivo Prime)\n🎟 R$ 20 OFF em R$ 100")
PRIME_LISTA_B = SAMUEL_124689_SEM_LIMITE.replace("(Exclusivo Prime)", "(Exclusivo Prime)\n🎟 R$ 50 OFF em R$ 250")
# o mesmo R$ 40 em Moda com dois pisos (dois cupons) e a mensagem que não diz o piso
MODA_40_299 = "🚨 Novo Cupom R$ 40 OFF em R$ 299 em Moda\n\nhttps://link.amazon/B06Iy3Fjs"
MODA_40_199 = "🔥 Novo Cupom R$ 40 OFF em R$ 199 em Moda\n\nhttps://amzn.to/3Wu4C7D"
MODA_40 = "Cupom R$ 40 off em Moda\n\nhttps://amzn.to/4k2xFcc"
SEM_CODIGO_25 = PROMOTOM_114233.replace(", Limite de R$ 40 OFF: BLACK25OFF", "")
FADA_18720_SEM_CODIGO = FADA_18720.replace(" 100BLACKOFF", "")
# O cupom de primeira compra de 20/11 (50% acima de R$ 80, limite R$ 50): a
# Fada sem o limite, o Promotom com ele — sem código e sem o nome, para que
# nenhuma chave seja comum (só a ponte numérica pode juntar).
CINQUENTA_80 = ("🔥 Cupom Amazon APP\n\n🎟 50% OFF acima de R$80\n\n✅ Resgate aqui:\n"
                "https://amzn.to/4sdA6sw")
CINQUENTA_80_LIMITE_50 = ("Cupom Amazon APP\n\n50% OFF em R$ 80, limite de R$ 50 OFF\n\n"
                          "-Resgate aqui: https://amzn.to/4vYE0Ie")
EVID_CONSTRUCAO = "Cupom Amazon APP\n\n50% OFF, limite R$ 100 em Construção\n\nhttps://amzn.to/evc"
# evento (sem a palavra cupom) da mesma página do cupom: o feitio de
# fumotom/48064 ("Ganhe R$ 40 off em compras acima de R$ 299"), que o encontro
# por destino junta ao cupom de fadadoscupons/18478 (replay do corpus real)
EVENTO_50_80 = "Ganhe 50% OFF em compras acima de R$ 80, limite de R$ 50\nhttps://link.amazon/B01Ev50pc"
MODA_40_249 = "🔥 Novo Cupom R$ 40 OFF em R$ 249 em Moda\n\nhttps://amzn.to/ev249"
GANHE_100_999 = "Cupons Amazon\n\nGanhe R$ 100 em compras acima de R$ 999\nhttps://link.amazon/B0e0OL17p"
CEM_SECO = "🚨 Novo Cupom Amazon\n\n🎟 R$100 OFF\n\nhttps://link.amazon/B03NOngBp"
# lista de DOIS cupons completos (o 1º também é completo): copiada, não prova
LISTA_COMPLETA = ("Cupons Amazon\n\nR$ 20 OFF em R$ 100\nhttps://link.amazon/l1\n\n"
                  "R$ 50 OFF em R$ 250\nhttps://link.amazon/l2")
VINTE_100 = "Cupom Amazon APP\n\nR$ 20 OFF em R$ 100\n\nhttps://amzn.to/v20"
VINTE_SECO = "🔥 Cupom Amazon APP\n\n🎟 R$ 20 OFF\n\nhttps://amzn.to/v20s"
CINQUENTA_LIMITE_100_BELEZA = "Cupom Amazon APP\n\n50% OFF, limite R$ 100 em Beleza\n\nhttps://amzn.to/evb"
MODA_NOMEADO = "Cupom Amazon Moda\n\nR$ 40 OFF em R$ 299\n\nhttps://amzn.to/evm"
CASA_NOMEADO = "Cupom Amazon Casa\n\nR$ 40 OFF em R$ 299\n\nhttps://amzn.to/evk"
CINQUENTA_LIMITE_50 = "🔥 Cupom Amazon APP\n\n🎟 50% OFF, limite R$ 50\n\nhttps://amzn.to/4sdA6sw"
CINQUENTA_100 = "Cupom Amazon APP\n\n50% OFF acima de R$ 100\n\n-Resgate aqui: https://amzn.to/4vYE0Ie"
# uma linha da lista do Promotom 114898 e a mesma categoria escrita maior
CONSTRUCAO_114898 = "Cupons Amazon\n\nSó no app: 50% off em Construção\nhttps://link.amazon/B04QzVCcv"
REFORMA_CONSTRUCAO_LIMITE = ("🔥 Cupons Amazon\n\n🔹 50% OFF, limite R$ 100 em Reforma e Construção"
                             "\nhttps://amzn.to/4egpNQn")
CINQUENTA_SECO = "🔥 Cupom Amazon APP\n\n🎟 50% OFF\n\n✅ Resgate aqui:\nhttps://amzn.to/4sdA6sw"
# a vitrine /deals de verdade: cupons DIFERENTES que ela já serviu (07/10 e 08/11)
def _evidencia(url, texto=None, fontes=(FUMOTOM, SAMUEL)):
    """Duas ocasiões PASSADAS do mesmo cupom em `url` (evidência positiva
    de página específica). Por padrão, o 50% acima de R$ 80, limite R$ 50."""
    return tuple(_msg(f, texto or CINQUENTA_80_LIMITE_50, "amazon", url) for f in fontes)


DEALS_20_60 = "Cupom Amazon APP\n\nR$ 20 OFF em R$ 60\n\n-Resgate aqui: https://amzn.to/d1"
DEALS_150_1499 = "Cupom Amazon APP\n\nR$ 150 OFF em R$ 1499\n\n-Resgate aqui: https://amzn.to/d2"
# Lista NOMEADA com as linhas reais do Promotom 114898: R$ 40/199 DENTRO da
# janela (o BLACK40 de 16/11) e o R$ 100/999 FORA dela; e os avulsos com o
# mesmo nome — um que está na lista (depois do limite), outro que não está.
LISTA_NOMEADA = PROMOTOM_114898.replace(
    "Cupons Amazon\n\nhttps://link.amazon/B0aoszoyo",
    "Cupons Amazon Black Friday\n\nGanhe R$ 40 em compras acima de R$ 199\n"
    "https://link.amazon/B0aoszoyo")
AVULSO_NA_LISTA = ("🔥 Cupom Amazon Black Friday\n\n🎟 R$ 100 OFF em compras acima de R$ 999"
                   "\n\nhttps://amzn.to/491s92v")
AVULSO_FORA_DA_LISTA = AVULSO_NA_LISTA.replace("R$ 100 OFF em compras acima de R$ 999",
                                               "R$ 50 OFF em compras acima de R$ 300")
SEM_CODIGO_25_40 = PROMOTOM_114233.replace(": BLACK25OFF", "")

ORDENS = ("dir", "inv", "juntos")


class _Captura(logging.Handler):
    MARCAS = ("[NUMERO_ENCONTRO", "[NUMERO_PAGINA_DIFERENTE]", "[VALOR_DIFERENTE]",
              "[VALOR_NOME_DIFERENTE]", "[VALOR_NAO_CONFIRMADO]")

    def __init__(self):
        super().__init__()
        self.linhas = []

    def emit(self, rec):
        m = rec.getMessage()
        if any(x in m for x in self.MARCAS):
            self.linhas.append(m)


def _msg(chat, texto, plat, url, codigos=None):
    return real(chat, texto, plat, url=url, codigos=codigos)


def _cena(msgs, ordem="dir", modo=None, antes=(), encerrados=(), invalidar=None,
          preparo=None):
    """Publica `encerrados` (e encerra o ciclo deles: só histórico), `antes`
    (na ordem) e depois `msgs` na `ordem` — dir, inv ou juntos. Devolve (nº
    de posts VIVOS das mensagens + antes, {msg_id: post}, linhas)."""
    h = _Captura()
    log_out.addHandler(h)
    out = {}
    seq = list(msgs)[::-1] if ordem == "inv" else list(msgs)

    async def corpo(c):
        velhos = set()
        from database_conexao import _db
        if preparo is not None:             # estado montado à mão (só histórico)
            velhos |= await preparo(c)
        for i, n in enumerate(encerrados):  # cada um, uma ocasião PASSADA
            await E.pub(n)
            mid = E.principal_de(c, n)      # (fora do _db: o mutex não é reentrante)
            velhos.add(mid)
            with _db() as db:               # o ciclo dele acabou
                db.execute("UPDATE post_estado SET janela_fim=? WHERE msg_id_dest=?",
                           (1.0, mid))
            _invalida(mid, (invalidar or {}).get(i))
        out["_velhos"] = len(velhos)
        for n in antes:
            await E.pub(n)
        if ordem == "juntos":
            await asyncio.gather(*(E.pub(n) for n in seq))
        else:
            for n in seq:
                await E.pub(n)
        for n in list(antes) + list(msgs):
            out[n.msg_id] = E.principal_de(c, n)
        out["_posts"] = len(D._posts(c)) - out.pop("_velhos")
    try:
        if modo:
            with _Modo(modo):
                E.cenario(corpo)
        else:
            E.cenario(corpo)
    finally:
        log_out.removeHandler(h)
    return out.pop("_posts"), out, h.linhas


def _invalida(mid, marca):
    """Post apagado pelo dono (delete_status) ou fundido (fused_into)."""
    if not marca:
        return
    from database_conexao import _db
    col, val = {"apagado": ("delete_status", "dono"), "fundido": ("fused_into", 999999),
                "sem_lider": ("lider", "")}[marca]
    with _db() as db:
        db.execute(f"UPDATE post_estado SET {col}=? WHERE msg_id_dest=?", (val, mid))


def _classe(url, encerrados=(), vivos=(), invalidar=None):
    """A classe da página `url` depois de publicar `encerrados` (ocasiões
    passadas, um a um; `invalidar` {índice: "apagado"|"fundido"}) e `vivos`."""
    out = {}

    async def corpo(c):
        from database_conexao import _db
        for i, n in enumerate(encerrados):
            await E.pub(n)
            mid = E.principal_de(c, n)      # (fora do _db: o mutex não é reentrante)
            with _db() as db:
                db.execute("UPDATE post_estado SET janela_fim=? WHERE msg_id_dest=?",
                           (1.0, mid))
            _invalida(mid, (invalidar or {}).get(i))
        for n in vivos:
            await E.pub(n)
        out["c"] = familia.classe_da_pagina(familia.chave_link("amazon", url), "amazon")
    E.cenario(corpo)
    return out["c"]


def _b(texto, plat="amazon"):
    return IN.beneficios(texto, plat)


# ══════════════════════════════════════════════════════════════════
def test_01_retrato_da_assinatura(r):
    casos = (
        # rótulo, a, b, relação esperada, provado pelos números
        ("21_11_mesmo_cupom", PROMOTOM_115073, SAMUEL_128846, IN.COMPATIVEL, True),
        ("prime_40_300", FADA_18194, PROMOTOM_112589, IN.COMPATIVEL, True),
        ("prime_x_sem_limite", FADA_18194, SAMUEL_124689_SEM_LIMITE, IN.COMPATIVEL, False),
        ("prime_limite_300_x_150", FADA_18194, SAMUEL_124689_LIMITE_150, IN.CONFLITO, False),
        ("piso_100_x_200", POKEMON_PISO_100, POKEMON_PISO_200, IN.CONFLITO, False),
        ("higiene_x_colgate", PROMOTOM_112084, FADAPROMOS_14128, IN.INCERTO, False),
        ("colgate_x_colgate", FADAPROMOS_14128, SAMUEL_123766, IN.COMPATIVEL, True),
        ("beleza_x_automotivos", SAMUEL_119230_BELEZA, SAMUEL_119230_AUTO, IN.CONFLITO, False),
        ("beleza_x_beleza", SAMUEL_119230_BELEZA, PROMOTOM_110729_BELEZA, IN.COMPATIVEL, True),
        ("moda_x_40_299", SAMUEL_126005, FADA_18478, IN.COMPATIVEL, False),
        ("tech_x_figurinhas", FADA_17526, SAMUEL_118710, IN.COMPATIVEL, False),
        ("lista_x_beleza", PROMOTOM_110729, SAMUEL_119230_BELEZA, IN.COMPATIVEL, True),
        ("lista_x_decoracao_50", PROMOTOM_110729, DECORACAO_50, IN.CONFLITO, False),
        ("lista_x_automotivos", PROMOTOM_110729, SAMUEL_119230_AUTO, IN.COMPATIVEL, True),
        ("composicoes_diferentes", PRIME_LISTA_A, PRIME_LISTA_B, IN.INCERTO, False),
        ("valor_x_percentual", FADA_18478, SAMUEL_124689_SEM_LIMITE, IN.CONFLITO, False),
        ("sem_beneficio", "🔥 Caça ao Tesouro Prime", FADA_18478, IN.SEM_DADOS, False),
    )
    for rot, a, b, rel, prova in casos:
        for x, y, lado in ((a, b, "ab"), (b, a, "ba")):     # simétrica
            got = (IN.relacao(_b(x), _b(y)), IN.provado_pelos_numeros(_b(x), _b(y)))
            r.check(got == (rel, prova), f"01.{rot}.{lado}", f"{got} {IN.resumo(_b(x))} × {IN.resumo(_b(y))}")
    # leitura INCOMPLETA nunca prova conflito pela ausência: a lista publicada
    # (links convertidos, mais longos) deixa "Itens Automotivos" fora da janela
    publicada = PROMOTOM_110729.replace("https://link.amazon/", "https://www.amazon.com.br/promotion/psp/X?tag=fullpromotion-20&ref=")
    from pipeline.assunto_oferta import leitura_completa
    r.check(not leitura_completa(publicada) and leitura_completa(PROMOTOM_110729),
            "01.janela_incompleta", "")
    r.check(IN.relacao(_b(publicada), _b(SAMUEL_119230_AUTO)) == IN.COMPATIVEL,
            "01.texto_inteiro_acha_o_cupom", IN.resumo(_b(publicada)))
    r.check(IN.relacao(_b(PROMOTOM_114898), _b(FADA_18720_SEM_CODIGO)) == IN.COMPATIVEL
            and IN.provado_pelos_numeros(_b(PROMOTOM_114898), _b(FADA_18720_SEM_CODIGO)),
            "01.lista_114898_tem_o_100_999", IN.resumo(_b(PROMOTOM_114898)))
    # o escopo é a categoria DEPOIS do benefício; a chamada e a plataforma não
    r.check(IN.resumo(_b(PROMOTOM_115073)) == "v20/60", "01.chamada_nao_e_escopo",
            IN.resumo(_b(PROMOTOM_115073)))
    r.check(IN.resumo(_b(SAMUEL_119230_AUTO)) == "p30[automotiv]", "01.generico_sai",
            IN.resumo(_b(SAMUEL_119230_AUTO)))


def test_02_mesmo_beneficio_escrita_diferente_um_post(r):
    pares = (
        ("21_11", (PROMOTOM, PROMOTOM_115073, AMZ_CACA), (SAMUEL, SAMUEL_128846, AMZ_CACA)),
        ("prime_fada_samuel", (FADA, FADA_18194, PSP_PRIME), (SAMUEL, SAMUEL_124689, PSP_PRIME)),
        ("prime_fada_promotom", (FADA, FADA_18194, PSP_PRIME), (PROMOTOM, PROMOTOM_112589, PSP_PRIME)),
    )
    for rot, (ca, ta, ua), (cb, tb, ub) in pares:
        for ordem in ORDENS:
            a, b = _msg(ca, ta, "amazon", ua), _msg(cb, tb, "amazon", ub)
            n, out, _l = _cena((a, b), ordem)
            r.check(n == 1 and out[a.msg_id] == out[b.msg_id], f"02.{rot}.{ordem}", f"{n} {out}")


def test_03_higiene_colgate_continua_um_post(r):
    # Caso real (28/10 18:56–18:57): o mesmo cupom de 35% com limite de R$ 200,
    # uma fonte escreve a categoria, as outras a marca. O valor completo
    # igual vence a palavra diferente (fica dúvida: não separa).
    for ordem in ORDENS:
        ns = (_msg(PROMOTOM, PROMOTOM_112084, "mercadolivre", None),
              _msg(FADAPROMOS, FADAPROMOS_14128, "mercadolivre", None),
              _msg(SAMUEL, SAMUEL_123766, "mercadolivre", None))
        n, out, linhas = _cena(ns, ordem)
        r.check(n == 1 and len(set(out.values())) == 1, f"03.um_post.{ordem}", f"{n} {out}")
        r.check(not any("[VALOR_DIFERENTE]" in l for l in linhas), f"03.sem_veto.{ordem}",
                str(linhas))


def test_04_mesmo_percentual_limite_diferente_dois_posts(r):
    casos = (("pokemon_mesmo_nome", POKEMON_LIMITE_50, POKEMON_LIMITE_100, PSP_POKEMON),
             ("prime_sem_nome", FADA_18194, SAMUEL_124689_LIMITE_150, PSP_PRIME))
    for rot, ta, tb, url in casos:
        for fontes in ((FADA, SAMUEL), (FADA, FADA)):
            for ordem in ORDENS:
                a, b = _msg(fontes[0], ta, "amazon", url), _msg(fontes[1], tb, "amazon", url)
                n, out, _l = _cena((a, b), ordem)
                r.check(n == 2 and out[a.msg_id] != out[b.msg_id],
                        f"04.{rot}.{'mesma' if fontes[0] == fontes[1] else 'outra'}_fonte.{ordem}",
                        f"{n} {out} {identidades(a)} {identidades(b)}")


def test_05_mesmo_percentual_e_limite_piso_diferente_dois_posts(r):
    # O assinatura curta (`p:30-50`) não leva o piso e o nome é o mesmo: as
    # chaves dos dois são IGUAIS. Só a leitura numérica vê o piso declarado
    # diferente dos dois lados.
    a0, b0 = _msg(FADA, POKEMON_PISO_100, "amazon", PSP_POKEMON), _msg(SAMUEL, POKEMON_PISO_200, "amazon", PSP_POKEMON)
    r.check(set(identidades(a0)) & set(identidades(b0)), "05.chaves_em_comum",
            f"{identidades(a0)} {identidades(b0)}")
    for ordem in ORDENS:
        a, b = _msg(FADA, POKEMON_PISO_100, "amazon", PSP_POKEMON), _msg(SAMUEL, POKEMON_PISO_200, "amazon", PSP_POKEMON)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2 and out[a.msg_id] != out[b.msg_id], f"05.dois_posts.{ordem}", f"{n} {out}")
        r.check(any("[VALOR_DIFERENTE]" in l for l in linhas), f"05.veto_registrado.{ordem}",
                str(linhas))


def test_06_mesmo_valor_categoria_incompativel(r):
    for ordem in ORDENS:
        # Mercado Livre, Samuel 02/10 e 03/10: 20% em Lojas Oficiais × Entregas Full
        a = _msg(SAMUEL, SAMUEL_118965, "mercadolivre", None)
        b = _msg(FADA, SAMUEL_119050_FADA, "mercadolivre", None)
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 2, f"06.ml_lojas_oficiais_x_full.{ordem}", f"{n} {out}")
        # Mercado Livre sem nome de um lado: a Frente M quer JUNTAR (mesmo %,
        # outra fonte, rajada) — a categoria declarada diferente recusa
        a = _msg(SAMUEL, SAMUEL_118965, "mercadolivre", None)
        b = _msg(FADA, ML_FULL_SEM_NOME, "mercadolivre", None)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2 and any("lançamento recusado" in l for l in linhas),
                f"06.ml_frente_m_recusa.{ordem}", f"{n} {out} {linhas}")
        # Amazon, Mega Oferta Prime 05/10: sem nome, as chaves são as mesmas (p:30)
        a = _msg(SAMUEL, SAMUEL_119230_BELEZA, "amazon", PSP_BELEZA)
        b = _msg(PROMOTOM, SAMUEL_119230_AUTO, "amazon", PSP_AUTO)
        r.check(set(identidades(a)) == set(identidades(b)), f"06.mesmas_chaves.{ordem}",
                f"{identidades(a)} {identidades(b)}")
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2 and out[a.msg_id] != out[b.msg_id], f"06.beleza_x_automotivos.{ordem}",
                f"{n} {out}")
        r.check(any("[VALOR_DIFERENTE]" in l for l in linhas), f"06.veto.{ordem}", str(linhas))
        # controle: a MESMA categoria, outra fonte → um post
        a = _msg(SAMUEL, SAMUEL_119230_BELEZA, "amazon", PSP_BELEZA)
        b = _msg(PROMOTOM, PROMOTOM_110729_BELEZA, "amazon", PSP_BELEZA)
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 1, f"06.beleza_x_beleza.{ordem}", f"{n} {out}")


def test_07_dado_incompleto_nao_prova_igualdade(r):
    for ordem in ORDENS:
        # o mesmo R$ 40, um lado sem piso, OUTRA página: dois cupons reais
        a, b = _msg(SAMUEL, SAMUEL_126005, "amazon", PSP_MODA), _msg(FADA, FADA_18478, "amazon", PSP_40_299)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2, f"07.moda_x_40_299.{ordem}", f"{n} {out}")
        # Shopee Tech × Figurinhas (01/10 03:03–03:06): o mesmo R$ 100
        a, b = _msg(FADA, FADA_17526, "shopee", SHP_TECH), _msg(SAMUEL, SAMUEL_118710, "shopee", SHP_FIG)
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 2, f"07.tech_x_figurinhas.{ordem}", f"{n} {out}")
        # a ponte recusa: outra página
        a = _msg(FADA, FADA_18194, "amazon", PSP_PRIME)
        b = _msg(SAMUEL, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_MODA)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2 and not any("[NUMERO_ENCONTRO]" in l for l in linhas),
                f"07.outra_pagina.{ordem}", f"{n} {out} {linhas}")
        # a ponte recusa: a página serve outro cupom vivo (vitrine)
        x = _msg(PROMOTOM, PRIME_R20_100, "amazon", PSP_PRIME)
        a = _msg(FADA, FADA_18194, "amazon", PSP_PRIME)
        b = _msg(SAMUEL, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_PRIME)
        n, out, linhas = _cena((a, b), ordem, antes=(x,))
        r.check(n == 3 and out[a.msg_id] != out[b.msg_id], f"07.pagina_vitrine.{ordem}",
                f"{n} {out} {linhas}")
        # a ponte recusa: dúvida (composições diferentes), mesmo com a página única
        a = _msg(FADA, PRIME_LISTA_A, "amazon", PSP_PRIME)
        b = _msg(SAMUEL, PRIME_LISTA_B, "amazon", PSP_PRIME)
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 2, f"07.duvida_nao_junta.{ordem}", f"{n} {out}")
        # a ponte recusa: dúvida de UM cupom só (categorias que se cruzam
        # sem ser a mesma), mesmo na mesma página específica única
        a = _msg(FADA, CONSTRUCAO_114898, "amazon", PSP_PRIMEIRA)
        b = _msg(SAMUEL, REFORMA_CONSTRUCAO_LIMITE, "amazon", PSP_PRIMEIRA)
        n, out, linhas = _cena((a, b), ordem, encerrados=_evidencia(PSP_PRIMEIRA, EVID_CONSTRUCAO))
        r.check(n == 2 and IN.relacao(_b(CONSTRUCAO_114898), _b(REFORMA_CONSTRUCAO_LIMITE)) == IN.INCERTO,
                f"07.duvida_um_cupom_nao_junta.{ordem}", f"{n} {out} {linhas}")
        # a ponte recusa: a página serve DOIS posts vivos (cupons diferentes
        # da mesma campanha) — a mensagem cabe num deles, mas a página não
        # prova qual
        p1 = _msg(FADA, CINQUENTA_80, "amazon", PSP_PRIMEIRA)
        p2 = _msg(FADA, CINQUENTA_LIMITE_50, "amazon", PSP_PRIMEIRA)
        m = _msg(PROMOTOM, CINQUENTA_100, "amazon", PSP_PRIMEIRA)
        n, out, linhas = _cena((m,), "dir", antes=(p1, p2) if ordem != "inv" else (p2, p1),
                               encerrados=_evidencia(PSP_PRIMEIRA))
        r.check(n == 3 and len(set(out.values())) == 3, f"07.pagina_de_dois_vivos.{ordem}",
                f"{n} {out} {linhas}")
        # a ponte recusa: a mesma fonte (mensagem nova = liberação nova)
        a = _msg(FADA, FADA_18194, "amazon", PSP_PRIME)
        b = _msg(FADA, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_PRIME)
        n, out, _l = _cena((a, b), ordem, encerrados=_evidencia(PSP_PRIME, FADA_18194))
        r.check(n == 2, f"07.mesma_fonte.{ordem}", f"{n} {out}")
        # a ponte recusa: nomes que brigam (Moda × Beleza), mesma página
        a = _msg(SAMUEL, SAMUEL_126005, "amazon", PSP_MODA)
        b = _msg(FADA, FADA_18478_BELEZA, "amazon", PSP_MODA)
        n, out, _l = _cena((a, b), ordem, encerrados=_evidencia(PSP_MODA, MODA_40_299))
        r.check(n == 2, f"07.nomes_brigam.{ordem}", f"{n} {out}")


def test_08_niveis_de_detalhe_mesma_pagina_um_post(r):
    # A PSP da Prime 40%/300 com EVIDÊNCIA de página específica: o mesmo
    # cupom em duas ocasiões passadas (01 e 02/11). A dupla sem chave em
    # comum (um lado sem o limite) junta pela página.
    passado = (_msg(FUMOTOM, FADA_18194, "amazon", PSP_PRIME),
               _msg(PROMOTOM, PROMOTOM_112589, "amazon", PSP_PRIME))
    for ordem in ORDENS:
        a = _msg(FADA, FADA_18194, "amazon", PSP_PRIME)
        b = _msg(SAMUEL, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_PRIME)
        r.check(not set(identidades(a)) & set(identidades(b)), f"08.sem_chave_comum.{ordem}",
                f"{identidades(a)} {identidades(b)}")
        n, out, linhas = _cena((a, b), ordem, encerrados=passado)
        r.check(n == 1 and out[a.msg_id] == out[b.msg_id], f"08.um_post.{ordem}", f"{n} {out}")
        r.check(any("[NUMERO_ENCONTRO]" in l and "prova=pagina" in l for l in linhas),
                f"08.prova_pagina.{ordem}", str(linhas))
        # sem a evidência, a mesma página é DESCONHECIDA: não prova
        a = _msg(FADA, FADA_18194, "amazon", PSP_PRIME)
        b = _msg(SAMUEL, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_PRIME)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2 and not any("[NUMERO_ENCONTRO]" in l for l in linhas),
                f"08.sem_evidencia_nao_prova.{ordem}", f"{n} {out} {linhas}")


def test_14_ambiguidade_nao_escolhe(r):
    # Dois cupons de R$ 40 em Moda vivos (pisos diferentes, dois posts); a
    # mensagem que não diz o piso cabe nos dois: nenhum é escolhido.
    for ordem in ("dir", "inv"):
        # a mensagem leva à RAIZ (nunca contradiz): cabe nos dois → ninguém
        a = _msg(FADA, MODA_40_299, "amazon", PSP_40_299)
        b = _msg(SAMUEL, MODA_40_199, "amazon", PSP_MODA)
        m = _msg(PROMOTOM, MODA_40, "amazon", AMZ_RAIZ)
        n, out, linhas = _cena((m,), "dir", antes=(a, b) if ordem == "dir" else (b, a))
        r.check(n == 3 and len(set(out.values())) == 3, f"14.tres_posts.{ordem}", f"{n} {out}")
        r.check(any("[NUMERO_ENCONTRO_AMBIGUO]" in l for l in linhas), f"14.registra.{ordem}",
                str(linhas))
        # páginas DESCONHECIDAS (sem evidência): não divergem — a recusa é a
        # da ambiguidade
        a = _msg(FADA, MODA_40_299, "amazon", PSP_40_299)
        b = _msg(SAMUEL, MODA_40_199, "amazon", PSP_MODA)
        m = _msg(PROMOTOM, MODA_40, "amazon", PSP_POKEMON)
        n, out, linhas = _cena((m,), "dir", antes=(a, b) if ordem == "dir" else (b, a))
        r.check(n == 3 and any("[NUMERO_ENCONTRO_AMBIGUO]" in l for l in linhas)
                and not any("[NUMERO_PAGINA_DIFERENTE]" in l for l in linhas),
                f"14.desconhecidas_nao_divergem.{ordem}", f"{n} {out} {linhas}")
        # as três páginas ESPECÍFICAS (com evidência): os dois são recusados
        # pela página
        hist = (_evidencia(PSP_40_299, MODA_40_299) + _evidencia(PSP_MODA, MODA_40_199)
                + _evidencia(PSP_POKEMON, MODA_40_249))
        a = _msg(FADA, MODA_40_299, "amazon", PSP_40_299)
        b = _msg(SAMUEL, MODA_40_199, "amazon", PSP_MODA)
        m = _msg(PROMOTOM, MODA_40, "amazon", PSP_POKEMON)
        n, out, linhas = _cena((m,), "dir", antes=(a, b) if ordem == "dir" else (b, a),
                               encerrados=hist)
        r.check(n == 3 and sum("[NUMERO_PAGINA_DIFERENTE]" in l for l in linhas) == 2,
                f"14.especificas_diferentes_recusam.{ordem}", f"{n} {out} {linhas}")


def test_09_lista_pareia_cupom_a_cupom(r):
    for ordem in ORDENS:
        lista = _msg(PROMOTOM, PROMOTOM_110729, "amazon", PSP_BELEZA)
        item = _msg(SAMUEL, SAMUEL_119230_BELEZA, "amazon", PSP_BELEZA)
        n, out, _l = _cena((lista, item), ordem)
        r.check(n == 1, f"09.lista_contem_beleza.{ordem}", f"{n} {out}")
        lista = _msg(PROMOTOM, PROMOTOM_110729, "amazon", PSP_BELEZA)
        item = _msg(SAMUEL, SAMUEL_119230_AUTO, "amazon", PSP_AUTO)
        n, out, _l = _cena((lista, item), ordem)
        r.check(n == 1, f"09.lista_contem_automotivos.{ordem}", f"{n} {out}")
        lista = _msg(PROMOTOM, PROMOTOM_110729, "amazon", PSP_BELEZA)
        outro = _msg(SAMUEL, DECORACAO_50, "amazon", PSP_AUTO)
        n, out, _l = _cena((lista, outro), ordem)
        r.check(n == 2, f"09.decoracao_50_fora_da_lista.{ordem}", f"{n} {out}")


def test_10_codigo_declarado_mantem_a_identidade(r):
    for ordem in ORDENS:
        a = _msg(PROMOTOM, PROMOTOM_114233, "amazon", PSP_PRIME, codigos=["BLACK25OFF"])
        b = _msg(SAMUEL, OUTRO_CODIGO, "amazon", PSP_PRIME, codigos=["PRIME25OFF"])
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2, f"10.codigos_diferentes_mesmos_numeros.{ordem}", f"{n} {out}")
        r.check(not any("[NUMERO_ENCONTRO" in l for l in linhas), f"10.ponte_nao_olha.{ordem}",
                str(linhas))
    # post COM código que também carrega uma chave sem código: a ponte não o escolhe
    for ordem in ORDENS:
        cod = _msg(PROMOTOM, PROMOTOM_114233, "amazon", PSP_PRIME, codigos=["BLACK25OFF"])
        seco = _msg(SAMUEL, SEM_CODIGO_25, "amazon", PSP_PRIME)
        out = {}

        async def corpo(c, cod=cod, seco=seco, out=out):
            from database_conexao import _db
            for n in _evidencia(PSP_PRIME, SEM_CODIGO_25_40):   # página com evidência
                await E.pub(n)
                mid = E.principal_de(c, n)
                with _db() as db:
                    db.execute("UPDATE post_estado SET janela_fim=? WHERE msg_id_dest=?", (1.0, mid))
            await E.pub(cod)
            mid = E.principal_de(c, cod)
            familia.absorver(mid, ["amazon|cupb|black-friday"])
            await E.pub(seco)
            out["n"], out["a"], out["b"] = len(D._posts(c)) - 2, mid, E.principal_de(c, seco)
        E.cenario(corpo)
        r.check(out["n"] == 2 and out["a"] != out["b"], f"10.post_com_codigo_fora.{ordem}", str(out))
    # a ponte e o veto nunca julgam código
    r.check(familia.encontro_numerico(["amazon|cup|BLACK25OFF"], PROMOTOM_114233, PROMOTOM, 1) is None,
            "10.ponte_sem_codigo", "")
    r.check(familia._filtrar_valor([(1, 1)], ["amazon|cup|BLACK25OFF"], SEM_CODIGO_25_40) == [(1, 1)],
            "10.veto_sem_codigo", "")


def test_11_produto_e_live_nao_viram_cupom(r):
    for ordem in ORDENS:
        a = _msg(FADAPROMOS, FADAPROMOS_13434, "shopee", SHP_TV)
        b = _msg(FADA, FADA_17526, "shopee", SHP_TECH)
        r.check(not any("|cupb|" in k for k in identidades(a)), f"11.produto_sem_cupb.{ordem}",
                str(identidades(a)))
        n, out, _l = _cena((a, b), ordem)
        r.check(n == 2, f"11.tv_com_cupom_x_cupom_tech.{ordem}", f"{n} {out}")
    live = "shopee|url|https://live.shopee.com.br/share?from=live&session=123"
    r.check(familia.encontro_numerico(["shopee|cupb|v:100-999"], FADA_17526, FADA, 1,
                                      container=live) is None, "11.live_fora", "")
    r.check(familia.encontro_numerico(["amazon|B0X", "amazon|cupb|p:40"], SAMUEL_124689, FADA, 1)
            is None, "11.produto_fora", "")


def test_12_edicao_mantem_o_post(r):
    out = {}

    async def corpo(c):
        a = real(FADA, FADA_18194, "amazon", url=PSP_PRIME, msg_id=871201)
        await E.pub(a)
        out["antes"] = E.principal_de(c, a)
        b = real(FADA, FADA_18194.replace("limite R$ 300", "limite R$ 150"), "amazon",
                 url=PSP_PRIME, msg_id=871201)
        await E.pub(b, is_edit=True)
        out["depois"] = E.principal_de(c, b)
        out["posts"] = len(D._posts(c))
    E.cenario(corpo)
    r.check(out["antes"] == out["depois"] and out["posts"] == 1, "12.mesmo_post", str(out))


def test_13_sombra_e_frente_m(r):
    for ordem in ORDENS:
        a = _msg(FADA, CINQUENTA_80, "amazon", PSP_PRIMEIRA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_PRIMEIRA)
        n, out, linhas = _cena((a, b), ordem, modo="SOMBRA")
        r.check(n == 2, f"13.sombra_nao_junta.{ordem}", f"{n} {out}")
        r.check(any("[NUMERO_ENCONTRO_SOMBRA]" in l for l in linhas), f"13.sombra_registra.{ordem}",
                str(linhas))
    # Mercado Livre e Shopee: a Frente M é a autoridade do tempo — a ponte não entra
    from test_valor_completo import PROMOTOM_113824
    out = {}

    async def corpo(c):
        p = _msg(PROMOTOM, PROMOTOM_113824, "shopee", SHP_TECH)
        await E.pub(p)
        out["post"] = E.principal_de(c, p)
        out["ponte"] = familia.encontro_numerico(
            ["shopee|cupb|p:50"], "Cupom Shopee 50% OFF, Limite de R$ 20 OFF", FADA, 1,
            link=familia.chave_link("shopee", SHP_TECH))
    E.cenario(corpo)
    r.check(out["post"] and out["ponte"] is None, "13.shopee_com_post_vivo", str(out))
    r.check(familia.encontro_numerico(["shopee|cupb|p:50"], "Cupom Shopee 50% OFF", FADA, 1,
                                      link="shopee|link|https://shopee.com.br/m/x") is None,
            "13.shopee_fora", "")
    r.check(familia.encontro_numerico(["mercadolivre|cupb|p:20"], SAMUEL_118965, SAMUEL, 1) is None,
            "13.ml_fora", "")


def test_15_lista_longa_beneficio_depois_do_limite(r):
    """O veto do valor completo (chaves da janela de 300 letras) nunca
    transforma uma leitura INCOMPLETA em conflito confirmado: a lista
    nomeada tem `v:40-199` na janela e o R$ 100/999 depois dela; o avulso
    com o mesmo nome (`v:100-999`) é um cupom DA lista. Já o avulso que a
    lista não tem em lugar nenhum segue vetado."""
    a0 = _msg(PROMOTOM, LISTA_NOMEADA, "amazon", AMZ_BLACK)
    b0 = _msg(SAMUEL, AVULSO_NA_LISTA, "amazon", PSP_100_999)
    ka, kb = set(identidades(a0)), set(identidades(b0))
    r.check("amazon|cupb|v:40-199" in ka and "amazon|cupb|v:100-999" not in ka
            and ka & kb, "15.chaves_da_janela", f"{sorted(ka)} {sorted(kb)}")
    for ordem in ORDENS:
        a = _msg(PROMOTOM, LISTA_NOMEADA, "amazon", AMZ_BLACK)
        b = _msg(SAMUEL, AVULSO_NA_LISTA, "amazon", PSP_100_999)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 1 and out[a.msg_id] == out[b.msg_id], f"15.na_lista_um_post.{ordem}",
                f"{n} {out} {linhas}")
        r.check(not any("[VALOR_DIFERENTE]" in l for l in linhas)
                and any("[VALOR_NAO_CONFIRMADO]" in l for l in linhas),
                f"15.na_lista_veto_nao_confirmado.{ordem}", str(linhas))
        # veto legítimo: o R$ 50/300 não está em lugar nenhum da lista
        a = _msg(PROMOTOM, LISTA_NOMEADA, "amazon", AMZ_BLACK)
        x = _msg(FADA, AVULSO_FORA_DA_LISTA, "amazon", PSP_PRIME)
        n, out, linhas = _cena((a, x), ordem)
        r.check(n == 2 and out[a.msg_id] != out[x.msg_id], f"15.fora_da_lista_dois_posts.{ordem}",
                f"{n} {out}")
        r.check(any("[VALOR_DIFERENTE]" in l for l in linhas), f"15.fora_da_lista_veto.{ordem}",
                str(linhas))


def test_16_paginas_canonicas_na_ponte(r):
    """A página canônica entra na decisão da ponte: a mesma página (mesmo
    por links curtos diferentes) não diverge; páginas ESPECÍFICAS (com
    evidência) diferentes não juntam nem com a condição numérica igual;
    vitrine e raiz nunca provam sozinhas e nunca contradizem."""
    r.check(familia.pagina_canonica("amazon|link|" + PSP_PRIMEIRA_REF)
            == familia.pagina_canonica("amazon|link|" + PSP_PRIMEIRA)
            == "amazon.com.br/promotion/psp/A1PRIMEIRACOMPRA", "16.canonica", "")
    r.check(familia.pagina_canonica("amazon|link|" + AMZ_CACA)
            != familia.pagina_canonica("amazon|link|https://www.amazon.com.br/b?node=214025934011"),
            "16.node_e_pagina", "")
    hist_deals = (_msg(FUMOTOM, DEALS_20_60, "amazon", AMZ_DEALS),
                  _msg(FUMOTOM, DEALS_150_1499, "amazon", AMZ_DEALS))
    for ordem in ORDENS:
        # a) 50% acima de R$80 × o mesmo com limite R$50, MESMA página: junta pelo número
        a = _msg(FADA, CINQUENTA_80, "amazon", PSP_PRIMEIRA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_PRIMEIRA)
        r.check(not set(identidades(a)) & set(identidades(b)), f"16.sem_chave_comum.{ordem}",
                f"{identidades(a)} {identidades(b)}")
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 1 and out[a.msg_id] == out[b.msg_id]
                and any("[NUMERO_ENCONTRO]" in l and "prova=numeros" in l for l in linhas),
                f"16.mesma_pagina_junta_prova_numeros.{ordem}", f"{n} {out} {linhas}")
        # b) dois links curtos da MESMA página, as duas formas com evidência de
        #    específica: a forma canônica não as trata como divergentes
        hist = _evidencia(PSP_PRIMEIRA) + _evidencia(PSP_PRIMEIRA_REF)
        a = _msg(FADA, CINQUENTA_80, "amazon", PSP_PRIMEIRA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_PRIMEIRA_REF)
        n, out, linhas = _cena((a, b), ordem, encerrados=hist)
        r.check(n == 1 and not any("[NUMERO_PAGINA_DIFERENTE]" in l for l in linhas),
                f"16.mesma_pagina_outro_link.{ordem}", f"{n} {out} {linhas}")
        # c) páginas ESPECÍFICAS (com evidência) diferentes: não junta, nem com o piso igual
        hist = _evidencia(PSP_PRIMEIRA) + _evidencia(PSP_OUTRA)
        a = _msg(FADA, CINQUENTA_80, "amazon", PSP_PRIMEIRA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_OUTRA)
        n, out, linhas = _cena((a, b), ordem, encerrados=hist)
        r.check(n == 2 and any("[NUMERO_PAGINA_DIFERENTE]" in l for l in linhas)
                and not any("[NUMERO_ENCONTRO]" in l for l in linhas),
                f"16.paginas_especificas_diferentes.{ordem}", f"{n} {out} {linhas}")
        # d) vitrine (/deals já serviu cupons diferentes): não prova sozinha
        a = _msg(FADA, CINQUENTA_SECO, "amazon", AMZ_DEALS)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", AMZ_DEALS)
        n, out, linhas = _cena((a, b), ordem, encerrados=hist_deals)
        r.check(n == 2 and not any("[NUMERO_ENCONTRO]" in l for l in linhas),
                f"16.vitrine_nao_prova.{ordem}", f"{n} {out} {linhas}")
        # controle de d): a mesma dupla numa página ESPECÍFICA (com evidência) junta
        a = _msg(FADA, CINQUENTA_SECO, "amazon", PSP_PRIMEIRA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_PRIMEIRA)
        n, out, linhas = _cena((a, b), ordem, encerrados=_evidencia(PSP_PRIMEIRA))
        r.check(n == 1 and any("prova=pagina" in l for l in linhas),
                f"16.especifica_com_evidencia_prova.{ordem}", f"{n} {out} {linhas}")
        # e) raiz: não prova sozinha
        a = _msg(FADA, CINQUENTA_SECO, "amazon", AMZ_RAIZ)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", AMZ_RAIZ)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2 and not any("[NUMERO_ENCONTRO]" in l for l in linhas),
                f"16.raiz_nao_prova.{ordem}", f"{n} {out} {linhas}")
        # f) vitrine de um lado, específica do outro: não contradiz — o número prova
        a = _msg(FADA, CINQUENTA_80, "amazon", AMZ_DEALS)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_PRIMEIRA)
        n, out, linhas = _cena((a, b), ordem, encerrados=hist_deals + _evidencia(PSP_PRIMEIRA))
        r.check(n == 1 and any("prova=numeros" in l for l in linhas),
                f"16.vitrine_nao_contradiz.{ordem}", f"{n} {out} {linhas}")


def test_18_pagina_desconhecida(r):
    """Ausência de conflito observado não prova que a página é de um cupom
    só. Página sem evidência é DESCONHECIDA: nunca prova (PROVA_PAGINA) e
    nunca diverge de uma específica; só o número pode juntar."""
    # retrato das quatro classes (ocasiões passadas = posts encerrados)
    casos = (
        ("nova_sem_historico", PSP_NOVA, (), (), familia.DESCONHECIDA),
        ("um_post_historico", AMZ_DEALS, (_msg(FUMOTOM, DEALS_20_60, "amazon", AMZ_DEALS),),
         (), familia.DESCONHECIDA),
        ("um_encerrado_e_um_vivo_do_mesmo_cupom", PSP_NOVA,
         (_msg(FUMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_NOVA),),
         (_msg(SAMUEL, CINQUENTA_80, "amazon", PSP_NOVA),), familia.DESCONHECIDA),
        ("vitrine_comprovada", AMZ_DEALS, (_msg(FUMOTOM, DEALS_20_60, "amazon", AMZ_DEALS),
                                           _msg(SAMUEL, DEALS_150_1499, "amazon", AMZ_DEALS)),
         (), familia.VITRINE),
        ("vitrine_por_um_vivo_em_conflito", PSP_NOVA,
         (_msg(FUMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_NOVA),
          _msg(SAMUEL, CINQUENTA_80_LIMITE_50, "amazon", PSP_NOVA)),
         (_msg(FADA, DEALS_20_60, "amazon", PSP_NOVA),), familia.VITRINE),
        ("especifica_com_evidencia", PSP_PRIMEIRA, _evidencia(PSP_PRIMEIRA), (), familia.ESPECIFICA),
        ("lista_copiada_duas_vezes", AMZ_BLACK, _evidencia(AMZ_BLACK, PROMOTOM_114898), (),
         familia.DESCONHECIDA),
        ("historico_em_duvida", PSP_NOVA, (_msg(FUMOTOM, CONSTRUCAO_114898, "amazon", PSP_NOVA),
                                           _msg(SAMUEL, REFORMA_CONSTRUCAO_LIMITE, "amazon", PSP_NOVA)),
         (), familia.DESCONHECIDA),
        ("raiz", AMZ_RAIZ, (), (), familia.RAIZ),
    )
    for rot, url, encerrados, vivos, esperado in casos:
        got = _classe(url, encerrados, vivos)
        r.check(got == esperado, f"18.classe.{rot}", got)
    for ordem in ORDENS:
        # página nova: a mesma dupla que a página específica juntaria (16)
        # fica separada — a página desconhecida nunca prova sozinha
        a = _msg(FADA, CINQUENTA_SECO, "amazon", PSP_NOVA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_NOVA)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 2 and not any("[NUMERO_ENCONTRO]" in l for l in linhas),
                f"18.nova_nao_prova.{ordem}", f"{n} {out} {linhas}")
        # página geral com UM post histórico (do mesmo cupom): ainda desconhecida
        a = _msg(FADA, CINQUENTA_SECO, "amazon", AMZ_DEALS)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", AMZ_DEALS)
        n, out, linhas = _cena((a, b), ordem,
                               encerrados=(_msg(FUMOTOM, CINQUENTA_80_LIMITE_50, "amazon", AMZ_DEALS),))
        r.check(n == 2 and not any("[NUMERO_ENCONTRO]" in l for l in linhas),
                f"18.um_historico_nao_prova.{ordem}", f"{n} {out} {linhas}")
        # desconhecida × específica, números provados: não diverge — junta pelo número
        a = _msg(FADA, CINQUENTA_80, "amazon", PSP_NOVA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_PRIMEIRA)
        n, out, linhas = _cena((a, b), ordem, encerrados=_evidencia(PSP_PRIMEIRA))
        r.check(n == 1 and any("prova=numeros" in l for l in linhas)
                and not any("[NUMERO_PAGINA_DIFERENTE]" in l for l in linhas),
                f"18.desconhecida_x_especifica_numeros.{ordem}", f"{n} {out} {linhas}")
        # desconhecida × específica, números NÃO provados: nem prova, nem diverge
        a = _msg(FADA, CINQUENTA_SECO, "amazon", PSP_NOVA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_PRIMEIRA)
        n, out, linhas = _cena((a, b), ordem, encerrados=_evidencia(PSP_PRIMEIRA))
        r.check(n == 2 and not any("[NUMERO_ENCONTRO]" in l or "[NUMERO_PAGINA_DIFERENTE]" in l
                                   for l in linhas),
                f"18.desconhecida_x_especifica_sem_prova.{ordem}", f"{n} {out} {linhas}")
        # a mesma campanha em níveis de detalhe diferentes, na página nova:
        # o número prova (o piso declarado dos dois lados) — junta
        a = _msg(FADA, CINQUENTA_80, "amazon", PSP_NOVA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_NOVA)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 1 and any("prova=numeros" in l for l in linhas),
                f"18.niveis_de_detalhe_pelo_numero.{ordem}", f"{n} {out} {linhas}")
        # duas páginas desconhecidas diferentes, números provados: não divergem
        a = _msg(FADA, CINQUENTA_80, "amazon", PSP_NOVA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_OUTRA)
        n, out, linhas = _cena((a, b), ordem)
        r.check(n == 1 and not any("[NUMERO_PAGINA_DIFERENTE]" in l for l in linhas),
                f"18.desconhecidas_diferentes_nao_divergem.{ordem}", f"{n} {out} {linhas}")


def test_17_prova_numeros_lista_real(r):
    """A ponte pelo caminho de publicação, com prova=numeros, em textos
    reais: a lista "Cupons Amazon" do Promotom 114898 (20 cupons; o 1º link
    é /blackfriday/2) e o R$ 100/999 da Fada 18720 (sem o código), na PSP
    que a própria lista traz para esse cupom. Nenhuma chave em comum; a
    lista não tem página de campanha (são 20)."""
    # as duas páginas com EVIDÊNCIA de específicas (cupons avulsos e
    # completos, de duas fontes): se a LISTA tivesse "página de campanha", o
    # /blackfriday/2 divergiria da PSP do cupom
    hist = _evidencia(AMZ_BLACK, GANHE_100_999) + _evidencia(PSP_100_999, FADA_18720_SEM_CODIGO)
    for ordem in ORDENS:
        a = _msg(PROMOTOM, PROMOTOM_114898, "amazon", AMZ_BLACK)
        b = _msg(FADA, FADA_18720_SEM_CODIGO, "amazon", PSP_100_999)
        r.check(not set(identidades(a)) & set(identidades(b)), f"17.sem_chave_comum.{ordem}",
                f"{identidades(a)} {identidades(b)}")
        n, out, linhas = _cena((a, b), ordem, encerrados=hist)
        r.check(n == 1 and out[a.msg_id] == out[b.msg_id], f"17.um_post.{ordem}", f"{n} {out}")
        r.check(any("[NUMERO_ENCONTRO]" in l and "prova=numeros" in l for l in linhas)
                and not any("[NUMERO_PAGINA_DIFERENTE]" in l for l in linhas),
                f"17.prova_numeros.{ordem}", str(linhas))
        # o avulso que a lista NÃO tem (R$ 50/300), mesma PSP: não junta
        x = _msg(FADA, FADA_18720_SEM_CODIGO.replace("R$100 OFF acima de R$999",
                                                     "R$50 OFF acima de R$300"), "amazon", PSP_100_999)
        a = _msg(PROMOTOM, PROMOTOM_114898, "amazon", AMZ_BLACK)
        n, out, linhas = _cena((a, x), ordem)
        r.check(n == 2, f"17.fora_da_lista_nao_junta.{ordem}", f"{n} {out}")


def test_19_compatibilidade_nao_prova_pagina(r):
    """ESPECIFICA só com PROVA AFIRMATIVA: duas ocasiões passadas válidas,
    de fontes diferentes, cada uma UM cupom completo e todas o MESMO cupom
    pela régua estrita (identidade_numerica.mesmo_cupom_completo), sem
    nomes que brigam. Compatível, igual sem condição, mesma fonte, lista,
    post apagado ou fundido: DESCONHECIDA — e a página não prova."""
    F, Sa = FUMOTOM, SAMUEL
    # ── a régua (pura) ──
    r.check(IN.relacao(_b(FADA_18194), _b(SAMUEL_124689_SEM_LIMITE)) == IN.COMPATIVEL
            and not IN.mesmo_cupom_completo(_b(FADA_18194), _b(SAMUEL_124689_SEM_LIMITE)),
            "19.regua.40_teto_x_40_compativel_nao_e_mesmo", "")
    r.check(IN.provado_pelos_numeros(_b(CINQUENTA_80), _b(CINQUENTA_80_LIMITE_50))
            and not IN.mesmo_cupom_completo(_b(CINQUENTA_80), _b(CINQUENTA_80_LIMITE_50)),
            "19.regua.provado_nao_e_estrito", "")
    r.check(_b(CINQUENTA_SECO) == _b(CINQUENTA_SECO)
            and not IN.mesmo_cupom_completo(_b(CINQUENTA_SECO), _b(CINQUENTA_SECO)),
            "19.regua.igual_sem_condicao_nao_e_completo", "")
    r.check(not IN.mesmo_cupom_completo(_b(PROMOTOM_114898), _b(PROMOTOM_114898)),
            "19.regua.lista_nao_e_um_cupom", "")
    r.check(IN.mesmo_cupom_completo(_b(CINQUENTA_80_LIMITE_50), _b(CINQUENTA_80_LIMITE_50))
            and IN.mesmo_cupom_completo(_b(FADA_18194), _b(PROMOTOM_112589)),
            "19.regua.mesmo_cupom_completo", "")
    # ── a classe da página ──
    casos = (
        ("40_teto_x_40_sem_teto", PSP_PRIME, (_msg(F, FADA_18194, "amazon", PSP_PRIME),
                                              _msg(Sa, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_PRIME)),
         None, familia.DESCONHECIDA),
        ("condicao_a_mais_de_um_lado", PSP_NOVA, (_msg(F, CINQUENTA_80_LIMITE_50, "amazon", PSP_NOVA),
                                                  _msg(Sa, CINQUENTA_80, "amazon", PSP_NOVA)),
         None, familia.DESCONHECIDA),
        ("identicos_sem_condicao", PSP_NOVA, (_msg(F, CINQUENTA_SECO, "amazon", PSP_NOVA),
                                              _msg(Sa, CINQUENTA_SECO, "amazon", PSP_NOVA)),
         None, familia.DESCONHECIDA),
        ("identicos_mesma_fonte", PSP_NOVA, _evidencia(PSP_NOVA, fontes=(F, F)), None,
         familia.DESCONHECIDA),
        ("lista_copiada_duas_vezes", AMZ_BLACK, _evidencia(AMZ_BLACK, PROMOTOM_114898), None,
         familia.DESCONHECIDA),
        ("lista_de_cupons_completos_copiada", PSP_NOVA, _evidencia(PSP_NOVA, LISTA_COMPLETA), None,
         familia.DESCONHECIDA),
        ("um_sem_fonte_legado", PSP_NOVA, _evidencia(PSP_NOVA), {1: "sem_lider"},
         familia.DESCONHECIDA),
        ("mesmo_numero_escopos_diferentes", PSP_NOVA,
         (_msg(F, EVID_CONSTRUCAO, "amazon", PSP_NOVA),
          _msg(Sa, CINQUENTA_LIMITE_100_BELEZA, "amazon", PSP_NOVA)), None, familia.DESCONHECIDA),
        ("nomes_que_brigam", PSP_NOVA, (_msg(F, MODA_NOMEADO, "amazon", PSP_NOVA),
                                        _msg(Sa, CASA_NOMEADO, "amazon", PSP_NOVA)),
         None, familia.DESCONHECIDA),
        ("um_apagado_pelo_dono", PSP_NOVA, _evidencia(PSP_NOVA), {1: "apagado"}, familia.DESCONHECIDA),
        ("um_fundido", PSP_NOVA, _evidencia(PSP_NOVA), {0: "fundido"}, familia.DESCONHECIDA),
        ("especifica_valida", PSP_NOVA, _evidencia(PSP_NOVA), None, familia.ESPECIFICA),
        ("especifica_valida_tres_fontes", PSP_NOVA,
         _evidencia(PSP_NOVA, fontes=(F, Sa, PROMOTOM)), None, familia.ESPECIFICA),
        ("vitrine_beneficios_diferentes", AMZ_DEALS,
         (_msg(F, DEALS_20_60, "amazon", AMZ_DEALS), _msg(Sa, DEALS_150_1499, "amazon", AMZ_DEALS)),
         None, familia.VITRINE),
        ("nova_sem_historico", PSP_NOVA, (), None, familia.DESCONHECIDA),
        ("um_post_so", PSP_NOVA, (_msg(F, CINQUENTA_80_LIMITE_50, "amazon", PSP_NOVA),), None,
         familia.DESCONHECIDA),
    )
    for rot, url, enc, inval, esperado in casos:
        got = _classe(url, enc, invalidar=inval)
        r.check(got == esperado, f"19.classe.{rot}", got)
    r.check(_classe(PSP_NOVA, _evidencia(PSP_NOVA), vivos=(_msg(FADA, CINQUENTA_80, "amazon", PSP_NOVA),))
            == familia.ESPECIFICA, "19.classe.especifica_com_vivo_compativel", "")
    # ── na publicação: histórico SEM prova afirmativa nunca deixa a página
    # provar; com a prova, a mesma dupla junta pela página (controle) ──
    cenarios = (
        ("40_teto_x_40_sem_teto", PSP_PRIME,
         (_msg(F, FADA_18194, "amazon", PSP_PRIME), _msg(Sa, SAMUEL_124689_SEM_LIMITE, "amazon", PSP_PRIME)),
         None, FADA_18194, SAMUEL_124689_SEM_LIMITE, 2),
        ("identicos_sem_condicao", PSP_NOVA,
         (_msg(F, CINQUENTA_SECO, "amazon", PSP_NOVA), _msg(Sa, CINQUENTA_SECO, "amazon", PSP_NOVA)),
         None, CINQUENTA_SECO, CINQUENTA_80_LIMITE_50, 2),
        ("identicos_mesma_fonte", PSP_NOVA, _evidencia(PSP_NOVA, fontes=(F, F)), None,
         CINQUENTA_SECO, CINQUENTA_80_LIMITE_50, 2),
        ("lista_copiada_duas_vezes", AMZ_BLACK, _evidencia(AMZ_BLACK, PROMOTOM_114898), None,
         GANHE_100_999, CEM_SECO, 2),
        ("lista_de_cupons_completos_copiada", PSP_NOVA, _evidencia(PSP_NOVA, LISTA_COMPLETA), None,
         VINTE_SECO, VINTE_100, 2),
        ("um_apagado_pelo_dono", PSP_NOVA, _evidencia(PSP_NOVA), {1: "apagado"},
         CINQUENTA_SECO, CINQUENTA_80_LIMITE_50, 2),
        ("um_fundido", PSP_NOVA, _evidencia(PSP_NOVA), {0: "fundido"},
         CINQUENTA_SECO, CINQUENTA_80_LIMITE_50, 2),
        ("controle_especifica_valida", PSP_NOVA, _evidencia(PSP_NOVA), None,
         CINQUENTA_SECO, CINQUENTA_80_LIMITE_50, 1),
        ("controle_cupom_avulso_completo", PSP_NOVA, _evidencia(PSP_NOVA, VINTE_100), None,
         VINTE_SECO, VINTE_100, 1),
        ("controle_lista_com_evidencia_avulsa", AMZ_BLACK, _evidencia(AMZ_BLACK, GANHE_100_999), None,
         GANHE_100_999, CEM_SECO, 1),
    )
    for rot, url, enc, inval, ta, tb, esperado in cenarios:
        for ordem in ORDENS:
            a, b = _msg(FADA, ta, "amazon", url), _msg(PROMOTOM, tb, "amazon", url)
            n, out, linhas = _cena((a, b), ordem, encerrados=enc, invalidar=inval)
            if esperado == 2:
                ok = n == 2 and not any("[NUMERO_ENCONTRO]" in l for l in linhas)
            else:
                ok = n == 1 and any("prova=pagina" in l for l in linhas)
            r.check(ok, f"19.publica.{rot}.{ordem}", f"{n} {out} {linhas}")
    # ── duas ESPECÍFICAS comprovadas e diferentes divergem; DESCONHECIDA ×
    # ESPECÍFICA não divergem ──
    for ordem in ORDENS:
        a = _msg(FADA, CINQUENTA_80, "amazon", PSP_NOVA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_OUTRA)
        n, out, linhas = _cena((a, b), ordem, encerrados=_evidencia(PSP_NOVA) + _evidencia(PSP_OUTRA))
        r.check(n == 2 and any("[NUMERO_PAGINA_DIFERENTE]" in l for l in linhas),
                f"19.especificas_diferentes_divergem.{ordem}", f"{n} {out} {linhas}")
        a = _msg(FADA, CINQUENTA_80, "amazon", PSP_NOVA)
        b = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_OUTRA)
        n, out, linhas = _cena((a, b), ordem, encerrados=_evidencia(PSP_OUTRA)
                               + (_msg(FUMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_NOVA),
                                  _msg(SAMUEL, CINQUENTA_80, "amazon", PSP_NOVA)))
        r.check(n == 1 and not any("[NUMERO_PAGINA_DIFERENTE]" in l for l in linhas)
                and any("prova=numeros" in l for l in linhas),
                f"19.desconhecida_x_especifica_nao_divergem.{ordem}", f"{n} {out} {linhas}")


def _encerra(mid):
    from database_conexao import _db
    with _db() as db:
        db.execute("UPDATE post_estado SET janela_fim=? WHERE msg_id_dest=?", (1.0, mid))


def _post_x_trocado(c, out):
    """O post X nasce com o cupom A na página A, aprende a página A como
    âncora de POSSE, e a MESMA mensagem é editada para o cupom B na página
    B; depois o ciclo de X acaba. Devolve {X} (histórico)."""
    async def corpo():
        from database import db_exibida, db_get_post, db_ofertas_de_post
        fato_a = familia.chave_link("amazon", PSP_NOVA)
        fato_b = familia.chave_link("amazon", PSP_OUTRA)
        x1 = real(FUMOTOM, CINQUENTA_80_LIMITE_50, "amazon", url=PSP_NOVA, msg_id=872001)
        await E.pub(x1)
        X = E.principal_de(c, x1)
        out["_x"] = X
        out["pipeline_nao_poe_pagina_na_posse"] = fato_a not in db_ofertas_de_post(X)
        familia.absorver(X, [fato_a])         # a âncora da página A na posse
        x2 = real(FUMOTOM, VINTE_100, "amazon", url=PSP_OUTRA, msg_id=872001)
        await E.pub(x2, is_edit=True)         # o MESMO post: cupom B, página B
        exibe = db_exibida(X)
        out["mesmo_post"] = E.principal_de(c, x2) == X
        out["posse_guarda_a_pagina_A"] = fato_a in db_ofertas_de_post(X)
        out["exibe_B_e_nao_A"] = fato_b in exibe and fato_a not in exibe
        out["texto_agora_e_B"] = "R$ 20 OFF em R$ 100" in ((db_get_post(X) or {}).get("texto") or "")
        _encerra(X)
        return {X}
    return corpo()


def test_20_pagina_so_pelo_que_o_post_exibe(r):
    """Regressão: a classificação liga a página ao texto pelo que o post
    EXIBE (post_exibida), nunca pela posse (oferta_index), que guarda
    âncoras antigas quando o conteúdo muda. O post X exibiu o cupom A na
    página A e passou a exibir o cupom B na página B; a âncora da página A
    segue na posse de X. Um post de outra fonte com o cupom B na página A
    NÃO tem par: X nunca exibiu B em A."""
    fato_a = familia.chave_link("amazon", PSP_NOVA)
    out = {}

    async def corpo(c):
        await _post_x_trocado(c, out)
        y = real(SAMUEL, VINTE_100, "amazon", url=PSP_NOVA)       # outra fonte, B em A
        await E.pub(y)
        Y = E.principal_de(c, y)
        _encerra(Y)
        out["y_e_outro_post"] = Y is not None and Y != out["_x"]
        out["classe_A"] = familia.classe_da_pagina(fato_a, "amazon")
        z = real(PROMOTOM, VINTE_100, "amazon", url=PSP_NOVA)     # outra fonte EXIBE B em A
        await E.pub(z)
        _encerra(E.principal_de(c, z))
        out["classe_A_com_dois_que_exibem"] = familia.classe_da_pagina(fato_a, "amazon")
    E.cenario(corpo)
    for k in ("pipeline_nao_poe_pagina_na_posse", "mesmo_post", "posse_guarda_a_pagina_A",
              "exibe_B_e_nao_A", "texto_agora_e_B", "y_e_outro_post"):
        r.check(out.get(k) is True, f"20.preparo.{k}", str(out))
    r.check(out["classe_A"] == familia.DESCONHECIDA, "20.classe_A_sem_evidencia_falsa", out["classe_A"])
    r.check(out["classe_A_com_dois_que_exibem"] == familia.ESPECIFICA,
            "20.classe_A_positiva_quando_os_dois_exibem", out["classe_A_com_dois_que_exibem"])
    # na publicação: a dupla sem prova numérica NÃO junta pela página A; com
    # um segundo post que realmente exibe B em A, junta (prova=pagina)
    for ordem in ORDENS:
        async def prep(c, com_par=False):
            velhos = await _post_x_trocado(c, {})
            for fonte in ((SAMUEL, PROMOTOM) if com_par else (SAMUEL,)):
                n = real(fonte, VINTE_100, "amazon", url=PSP_NOVA)
                await E.pub(n)
                mid = E.principal_de(c, n)
                _encerra(mid)
                velhos.add(mid)
            return velhos
        a = _msg(FADA, VINTE_SECO, "amazon", PSP_NOVA)
        b = _msg(FUMOTOM, VINTE_100, "amazon", PSP_NOVA)
        n, out2, linhas = _cena((a, b), ordem, preparo=prep)
        r.check(n == 2 and not any("[NUMERO_ENCONTRO]" in l for l in linhas),
                f"20.publica.sem_evidencia_falsa.{ordem}", f"{n} {out2} {linhas}")
        a = _msg(FADA, VINTE_SECO, "amazon", PSP_NOVA)
        b = _msg(FUMOTOM, VINTE_100, "amazon", PSP_NOVA)
        n, out2, linhas = _cena((a, b), ordem, preparo=lambda c: prep(c, com_par=True))
        r.check(n == 1 and any("prova=pagina" in l for l in linhas),
                f"20.publica.controle_dois_que_exibem.{ordem}", f"{n} {out2} {linhas}")



def _cupom_com_evento(ordem, com_evento=True):
    """Forma o post do cupom (CINQUENTA_80_LIMITE_50 na PSP_PRIMEIRA) — com o
    evento da MESMA página (EVENTO_50_80), na `ordem` — e só DEPOIS publica a
    mensagem nova (CINQUENTA_80, outra fonte, outra página)."""
    h = _Captura()
    log_out.addHandler(h)
    out = {}
    cupom = _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_PRIMEIRA)
    evento = _msg(FUMOTOM, EVENTO_50_80, "amazon", PSP_PRIMEIRA)
    nova = _msg(FADA, CINQUENTA_80, "amazon", PSP_NOVA)

    async def corpo(c):
        from database import db_ofertas_de_post
        par = (((cupom, evento) if ordem != "inv" else (evento, cupom)) if com_evento
               else (cupom,))
        if ordem == "juntos":
            await asyncio.gather(*(E.pub(m) for m in par))
        else:
            for m in par:
                await E.pub(m)
        P = E.principal_de(c, cupom)
        out["um_post"] = P is not None and all(E.principal_de(c, m) == P for m in par)
        out["posse"] = sorted({k.split("|", 2)[1] for k in db_ofertas_de_post(P)})
        await E.pub(nova)
        out["nova_no_post"] = E.principal_de(c, nova) == P
        out["posts"] = len(D._posts(c))
    try:
        E.cenario(corpo)
    finally:
        log_out.removeHandler(h)
    return out, h.linhas


def test_21_ponte_so_escolhe_post_so_de_cupom(r):
    """A ponte numérica só escolhe post cuja identidade é SÓ cupom sem código.
    No replay do corpus real, o encontro por destino forma posts de cupom +
    página de evento (fadadoscupons/18478 + fumotom/48064: R$ 40/R$ 299 na
    PSP; fadadoscupons/18761 + promotom/115073: R$ 20/R$ 60 no Caça ao
    Tesouro): a posse tem `cupb` e `url`. Esse post tem também a identidade
    da página; a mensagem de outra fonte, em outra página, provada só pelos
    números, não entra nele. Sem o evento, a mesma dupla junta (prova=numeros)
    — a recusa é da guarda, não dos números."""
    nova, cupom = (_msg(FADA, CINQUENTA_80, "amazon", PSP_NOVA),
                   _msg(PROMOTOM, CINQUENTA_80_LIMITE_50, "amazon", PSP_PRIMEIRA))
    r.check(not set(identidades(nova)) & set(identidades(cupom)), "21.sem_chave_comum",
            f"{identidades(nova)} {identidades(cupom)}")
    for ordem in ORDENS:                  # ordem de FORMAÇÃO do post (cupom × evento)
        out, linhas = _cupom_com_evento(ordem)
        r.check(out.get("um_post") and out.get("posse") == ["cupb", "url"],
                f"21.post_de_cupom_e_pagina.{ordem}", str(out))
        r.check(out.get("nova_no_post") is False and out.get("posts") == 2
                and not any("[NUMERO_ENCONTRO" in l for l in linhas),
                f"21.ponte_nao_escolhe.{ordem}", f"{out} {linhas}")
        out, linhas = _cupom_com_evento(ordem, com_evento=False)
        r.check(out.get("posse") == ["cupb"] and out.get("nova_no_post") is True
                and out.get("posts") == 1
                and any("[NUMERO_ENCONTRO]" in l and "prova=numeros" in l for l in linhas),
                f"21.controle_so_cupom_junta.{ordem}", f"{out} {linhas}")


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom', 'fumotom', 'SamuelF3lipePromo',), texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "IDENTIDADE NUMÉRICA · o benefício decide; na dúvida, não funde"))
