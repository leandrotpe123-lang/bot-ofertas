"""
MESMA FONTE REPOSTOU — o grupo que manda DE NOVO o mesmo produto, com o
post vivo, é um momento novo da oferta: sai como post NOVO.

Regra do dono (23/11): a fonte não duplica a própria oferta. Se o mesmo
grupo publica de novo o link do mesmo produto, o preço mudou (caiu, subiu,
bugou) ou a própria fonte reforçou a oferta. Sem regra de preço — o
centavo muda de grupo para grupo. A única guarda é "nada mudou": se o
texto que iria ao ar é o MESMO que já está no ar, não abre post.

CORPUS REAL (t.me/s, texto fiel; replay 01/10–21/11: 34 reenvios da mesma
fonte com o post vivo — 14 com preço novo, 6 reforços, 12 cópias exatas,
2 listas):
  · promotom/114077 → 114084 (11/11): JBL PartyLight R$ 80 → R$ 76;
  · samuel/120066 → 120069 (09/10): Galaxy S25 Ultra R$ 4098 → R$ 3543;
  · samuel/119137 → 119156 (05/10): cadeira, cópia exata, 10 min depois;
  · samuel/127536 → 127559 (11/11): cupom Shopee BORACOMPRARAF "Esgotando";
  · forma de pudim (23/11): fumotom/51968 R$ 56 (post 40373) e
    samuel/129105 R$ 1 — OUTRA fonte: fora desta regra.

  01  preço novo da mesma fonte → post NOVO; o antigo fica no canal; a
      família vai para o novo (a outra fonte depois entra nele)
  02  queda de preço do Galaxy S25 (samuel) → post novo
  03  cópia exata da mesma fonte → NÃO abre post (DUP_SILENCIOSO)
  04  outra fonte (pudim: fumotom R$ 56 × samuel R$ 1) → a regra não vale
  05  edição da mesma mensagem → sincronização do líder, nunca post novo
  06  a mesma mensagem entregue de novo (recuperada já ligada) → nada
  07  cupom da mesma fonte → fora (o domínio do cupom decide)
  08  lista que cresce ou encolhe → regras de composição, nunca esta
  09  ordem inversa e simultâneo → dois posts, nas duas ordens
  10  impressao: links, caixa, espaços, emojis e pontuação não contam; o
      número conta
  11  cópia exata da mesma fonte com o post no texto de OUTRA fonte (a
      cadeira, 05/10: líder fumotom/35818; samuel/119137 → 119156) → nada
  12  centavos de outra fonte no ar (Toyster, 06/10: fadapromos R$ 13,83;
      fumotom/36528 → 36556 R$ 13, cópia) → nada
  13  reforço da própria fonte ("Isso tá mt bom!", promotom/112768 →
      112787) → post novo
  14  só pontuação/caixa mudou (PS5, fumotom/47646 → 47775) → nada
  15  memória perdida (reinício do processo) → a regra não dispara: vale o
      comportamento anterior

    python tests/test_mesma_fonte_repostou.py
"""
import asyncio
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_espelho_cupons as E                                 # noqa: E402
from test_cupom_sem_codigo import PROMOTOM, SAMUEL, msg         # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from config import GRUPO_DESTINO                                # noqa: E402
from logger import log_out                                      # noqa: E402
from pipeline import identidade                                 # noqa: E402
import globals as g                                             # noqa: E402
from pipeline.decisao import impressao                          # noqa: E402

FUMOTOM = -1003775401737
identidade._CHAT_USERNAME.update({FUMOTOM: "fumotom"})

# ── corpus real ───────────────────────────────────────────────────
JBL_URL = "https://www.amazon.com.br/dp/B0DDZF8KQJ"
JBL_80 = ("JBL PartyLight Stick Luz para Festa Portátil Preto | Resistente À Respingos\n\n"
          "R$ 80\n\nhttps://www.amazon.com.br/dp/B0DDZF8KQJ?tag=promotom05-20\n\n-Anúncio")
JBL_76 = JBL_80.replace("R$ 80", "R$ 76")                       # promotom/114084, 20 min depois
S25_URL = "https://www.amazon.com.br/dp/B0DSYJCY45"
S25_4098 = ("🔥 Celular Samsung Galaxy S25 Ultra 5G, 256GB, 12GB RAM, Câmera Quádrupla de "
            "200+50+10+50, Tela Grande de 6.9\", Titânio Preto\n\n💵 R$ 4098\n"
            "🎟 Resgate cupom do anúncio\nhttps://amzn.to/4wiG3XE\n\nanúncio")
S25_3543 = S25_4098.replace("R$ 4098", "R$ 3543").replace(
    "cupom do anúncio\n", "cupom do anúncio + Pix\n")           # samuel/120069
CADEIRA_URL = "https://www.amazon.com.br/dp/B0G2XQ64K5"
CADEIRA = ("🔥 Cadeira de escritório ergonômica com estofado de mesh (Cabide)\n\n💵 R$ 248\n"
           "https://amzn.to/4iIujdr\n\nanúncio")                # samuel/119137 = 119156
PUDIM_URL = "https://www.mercadolivre.com.br/4-formas-pequena-bolo-pudim/p/MLB29795850"
PUDIM_56 = ("4 Formas Pequena Bolo Pudim N 16 Furo No Meio Modelo Padaria\n\nR$ 56\n\n"
            "https://meli.la/2g5px1Z\n\n-Anúncio - Dica Whinkzx")  # fumotom/51968 (post 40373: R$ 56)
PUDIM_1 = PUDIM_56.replace("R$ 56", "R$ 1")                   # a 51968 editada às 15:39
PUDIM_1_SAMUEL = ("🔥 4 Formas Pequena Bolo Pudim N 16 Furo No Meio Modelo Padaria\n\n"
                  "💵 R$ 1\nhttps://meli.la/2rABn2W\n\nanúncio")  # samuel/129105
CUPOM_URL = "https://shopee.com.br/user/voucher-wallet"
CUPOM = ("🔥 Cupom Shopee\n\n🎟 R$ 30 OFF em R$ 129: BORACOMPRARAF\n\n⭐️ Resgate aqui:\n"
         "https://s.shopee.com.br/10stAzGFob\n\nanúncio")         # samuel/127536
CUPOM_ESGOTANDO = CUPOM.replace("Cupom Shopee\n", "Cupom Shopee Esgotando\n")  # samuel/127559
CAMPARI_URL = "https://www.amazon.com.br/dp/B0CPFJMNZB"
CADEIRA_FUMOTOM = ("Cadeira de escritório ergonômica com estofado de mesh (Cabide)\n\nR$ 248\n\n"
                   "https://www.amazon.com.br/dp/B0G2XQ64K5?tag=promotom05-20\n\n-Anúncio")  # 35818
FADAPROMOS = -1002389711530
identidade._CHAT_USERNAME.update({FADAPROMOS: "fadapromos"})
TOYSTER_URL = "https://amazon.com.br/dp/B0CY6VMR1T"
TOYSTER_FADAPROMOS = ("🔥 Toyster - Jogo Incógnito - Game Office\n\n✅ R$ 13,83\n\n"
                      "https://amazon.com.br/dp/B0CY6VMR1T?tag=010af3e-20")       # 13546
TOYSTER_FUMOTOM = ("Toyster - Jogo Incógnito - Game Office\n\nR$ 13\n\n"
                   "https://www.amazon.com.br/dp/B0CY6VMR1T?tag=promotom05-20\n\n-Anúncio")  # 36528=36556
AIRFRYER_URL = "https://www.amazon.com.br/dp/B0CRBGL2VY"
AIRFRYER = ("Fritadeira Air Fryer Britânia 5,5L 1500W BFR50 Redstone 127V\n\nR$ 103\n\n"
            "https://www.amazon.com.br/dp/B0CRBGL2VY?tag=promotom05-20\n\n-Anúncio")   # 112768
AIRFRYER_BOM = "Isso tá mt bom! " + AIRFRYER                                         # 112787
PS5_URL = "https://www.amazon.com.br/dp/B0FPGF9J2J"
PS5 = ("PlayStation 5 Slim Digital 825Gb Pacote Astro Bot e Gran Turismo 7\n\nR$ 3719\n\n"
       "https://www.amazon.com.br/dp/B0FPGF9J2J?tag=promotom05-20\n\n-Anúncio")        # 47646
PS5_SIMBOLO = ("PlayStation®5 Slim Digital 825GB – Pacote ASTRO BOT e Gran Turismo 7\n\nR$ 3719\n\n"
               "https://www.amazon.com.br/dp/B0FPGF9J2J?tag=promotom05-20\n\n-Anúncio")  # 47775


def _p(chat, texto, url, plat="amazon", msg_id=None, cupons=()):
    return msg(chat, texto, urls_longas=[url], plat=plat, msg_id=msg_id, cupons=list(cupons))


class _Captura(logging.Handler):
    def __init__(self):
        super().__init__()
        self.linhas = []

    def emit(self, rec):
        self.linhas.append(rec.getMessage())


def _cena(passos):
    """`passos`: lista de (mensagem, is_edit) ou de tuplas de mensagens
    (simultâneas). Devolve (posts no canal, {msg_id: post}, linhas, textos)."""
    h = _Captura()
    log_out.addHandler(h)
    out = {}

    async def corpo(c):
        todas = []
        for passo in passos:
            if passo == "reinicio":             # o processo reinicia: memória some
                g._TEXTO_ORIGEM.clear()
                continue
            if isinstance(passo, tuple) and passo and isinstance(passo[0], tuple):
                await asyncio.gather(*(E.pub(n, is_edit=ed) for n, ed in passo))
                todas += [n for n, _ed in passo]
            else:
                n, ed = passo
                await E.pub(n, is_edit=ed)
                todas.append(n)
        for n in todas:
            out[n.msg_id] = E.principal_de(c, n)
        canal = c.no_canal(GRUPO_DESTINO)
        out["_posts"] = len(canal)
        out["_textos"] = {i: m.message for i, m in canal.items()}
    try:
        E.cenario(corpo)
    finally:
        log_out.removeHandler(h)
    return out.pop("_posts"), out, h.linhas, out.pop("_textos")


def _marca(linhas):
    return [l for l in linhas if "MESMA_FONTE_REPOSTOU" in l]


# ══════════════════════════════════════════════════════════════════
def test_01_preco_novo_mesma_fonte_post_novo(r):
    a = _p(PROMOTOM, JBL_80, JBL_URL)
    b = _p(PROMOTOM, JBL_76, JBL_URL)
    outra = _p(SAMUEL, "🔥 JBL PartyLight Stick\n\n💵 R$ 76\nhttps://amzn.to/x\n\nanúncio", JBL_URL)
    n, out, linhas, textos = _cena([(a, False), (b, False), (outra, False)])
    r.check(n == 2 and out[a.msg_id] != out[b.msg_id], "01.dois_posts", f"{n} {out}")
    r.check(any("supersede=" in l for l in _marca(linhas)), "01.marca_no_log", str(linhas))
    r.check(any("R$ 80" in t for t in textos.values())
            and any("R$ 76" in t for t in textos.values()), "01.antigo_fica_e_novo_sai",
            str(textos))
    r.check(out[outra.msg_id] == out[b.msg_id], "01.familia_vai_para_o_novo", str(out))


def test_02_queda_de_preco_galaxy_s25(r):
    a = _p(SAMUEL, S25_4098, S25_URL)
    b = _p(SAMUEL, S25_3543, S25_URL)
    n, out, linhas, textos = _cena([(a, False), (b, False)])
    r.check(n == 2 and out[a.msg_id] != out[b.msg_id] and _marca(linhas),
            "02.dois_posts", f"{n} {out} {linhas[-6:]}")
    r.check(any("R$ 3543" in t for t in textos.values()), "02.preco_novo_no_ar", str(textos))


def test_03_copia_exata_nao_abre_post(r):
    a = _p(SAMUEL, CADEIRA, CADEIRA_URL)
    b = _p(SAMUEL, CADEIRA, CADEIRA_URL)
    n, out, linhas, _t = _cena([(a, False), (b, False)])
    r.check(n == 1 and out[a.msg_id] == out[b.msg_id] and not _marca(linhas),
            "03.um_post", f"{n} {out}")
    r.check(any("DUP_SILENCIOSO" in l for l in linhas), "03.regra_de_sempre", str(linhas[-6:]))


def test_04_outra_fonte_fora(r):
    # forma de pudim, 23/11: o post 40373 (fumotom, R$ 56) e o R$ 1 do
    # samuel — fontes diferentes: esta regra não vale (segue a de sempre)
    a = _p(FUMOTOM, PUDIM_56, PUDIM_URL, plat="mercadolivre")
    b = _p(SAMUEL, PUDIM_1_SAMUEL, PUDIM_URL, plat="mercadolivre")
    n, out, linhas, _t = _cena([(a, False), (b, False)])
    r.check(n == 1 and out[a.msg_id] == out[b.msg_id] and not _marca(linhas),
            "04.outra_fonte_um_post", f"{n} {out}")


def test_05_edicao_sincroniza(r):
    a = _p(FUMOTOM, PUDIM_56, PUDIM_URL, plat="mercadolivre", msg_id=51968)
    a2 = _p(FUMOTOM, PUDIM_1, PUDIM_URL, plat="mercadolivre", msg_id=51968)
    n, out, linhas, textos = _cena([(a, False), (a2, True)])
    r.check(n == 1 and not _marca(linhas), "05.edicao_nao_abre_post", f"{n} {out}")
    r.check(any("SINCRONIZACAO" in l for l in linhas)
            and any("R$ 1" in t and "R$ 56" not in t for t in textos.values()),
            "05.lider_espelhado", f"{textos} {linhas[-6:]}")


def test_06_mesma_mensagem_de_novo(r):
    a = _p(PROMOTOM, JBL_80, JBL_URL, msg_id=114077)
    de_novo = _p(PROMOTOM, JBL_76, JBL_URL, msg_id=114077)   # a recuperada, já ligada
    n, out, linhas, _t = _cena([(a, False), (de_novo, False)])
    r.check(n == 1 and not _marca(linhas), "06.nada", f"{n} {out}")


def test_07_cupom_da_mesma_fonte_fora(r):
    a = _p(SAMUEL, CUPOM, CUPOM_URL, plat="shopee", cupons=["BORACOMPRARAF"])
    b = _p(SAMUEL, CUPOM_ESGOTANDO, CUPOM_URL, plat="shopee", cupons=["BORACOMPRARAF"])
    n, out, linhas, _t = _cena([(a, False), (b, False)])
    r.check(not _marca(linhas) and out[a.msg_id] == out[b.msg_id], "07.cupom_fora",
            f"{n} {out}")


def test_08_lista_nao_e_o_mesmo_produto(r):
    lista = msg(PROMOTOM, "Ofertas Amazon\n\nJBL PartyLight R$ 76\nhttps://a/1\n\n"
                "Campari 748ml R$ 78\nhttps://a/2", urls_longas=[JBL_URL, CAMPARI_URL],
                plat="amazon")
    for rot, passos in (("cresce", lambda: [(_p(PROMOTOM, JBL_80, JBL_URL), False),
                                            (lista, False)]),
                        ("encolhe", lambda: [(lista, False),
                                             (_p(PROMOTOM, JBL_76, JBL_URL), False)])):
        n, out, linhas, _t = _cena(passos())
        r.check(not _marca(linhas) and n == 1, f"08.{rot}", f"{n} {out} {linhas[-4:]}")


def test_09_ordem_inversa_e_simultaneo(r):
    for ordem in ("dir", "inv", "juntos"):
        a, b = _p(PROMOTOM, JBL_80, JBL_URL), _p(PROMOTOM, JBL_76, JBL_URL)
        if ordem == "juntos":
            passos = [((a, False), (b, False))]
        else:
            passos = [(a, False), (b, False)] if ordem == "dir" else [(b, False), (a, False)]
        n, out, linhas, _t = _cena(passos)
        novos = [l for l in _marca(linhas) if "supersede=" in l]
        r.check(n == 2 and out[a.msg_id] != out[b.msg_id] and len(novos) == 1,
                f"09.dois_posts.{ordem}", f"{n} {out} {_marca(linhas)}")


def test_10_impressao(r):
    r.check(impressao("🔥 X\n\nR$ 80\nhttps://a/1") == impressao("🔥 x  \nR$ 80\n https://b/2"),
            "10.link_caixa_espaco_nao_contam", "")
    r.check(impressao("🔥 X\n\nR$ 80\nhttps://a/1") != impressao("🔥 X\n\nR$ 76\nhttps://a/1"),
            "10.numero_conta", "")
    r.check(impressao(PS5) == impressao(PS5_SIMBOLO), "10.pontuacao_nao_conta", "")
    r.check(impressao("R$ 0") != impressao("R$ 0,01"), "10.centavo_da_mesma_fonte_conta", "")


def test_11_copia_exata_com_outra_fonte_no_ar(r):
    lider = _p(FUMOTOM, CADEIRA_FUMOTOM, CADEIRA_URL)
    a = _p(SAMUEL, CADEIRA, CADEIRA_URL)
    b = _p(SAMUEL, CADEIRA, CADEIRA_URL)
    n, out, linhas, _t = _cena([(lider, False), (a, False), (b, False)])
    r.check(n == 1 and len({out[lider.msg_id], out[a.msg_id], out[b.msg_id]}) == 1
            and not _marca(linhas), "11.um_post", f"{n} {out}")


def test_12_centavos_de_outra_fonte_no_ar(r):
    lider = _p(FADAPROMOS, TOYSTER_FADAPROMOS, TOYSTER_URL)
    a = _p(FUMOTOM, TOYSTER_FUMOTOM, TOYSTER_URL)
    b = _p(FUMOTOM, TOYSTER_FUMOTOM, TOYSTER_URL)
    n, out, linhas, _t = _cena([(lider, False), (a, False), (b, False)])
    r.check(n == 1 and not _marca(linhas), "12.um_post", f"{n} {out}")


def test_13_reforco_da_propria_fonte(r):
    a = _p(PROMOTOM, AIRFRYER, AIRFRYER_URL)
    b = _p(PROMOTOM, AIRFRYER_BOM, AIRFRYER_URL)
    n, out, linhas, _t = _cena([(a, False), (b, False)])
    r.check(n == 2 and out[a.msg_id] != out[b.msg_id] and _marca(linhas),
            "13.post_novo", f"{n} {out}")


def test_14_so_pontuacao_mudou(r):
    a = _p(FUMOTOM, PS5, PS5_URL)
    b = _p(FUMOTOM, PS5_SIMBOLO, PS5_URL)
    n, out, linhas, _t = _cena([(a, False), (b, False)])
    r.check(n == 1 and not _marca(linhas), "14.um_post", f"{n} {out}")


def test_15_memoria_perdida_volta_ao_anterior(r):
    a = _p(PROMOTOM, JBL_80, JBL_URL)
    b = _p(PROMOTOM, JBL_76, JBL_URL)
    n, out, linhas, _t = _cena([(a, False), "reinicio", (b, False)])
    r.check(n == 1 and out[a.msg_id] == out[b.msg_id] and not _marca(linhas),
            "15.comportamento_anterior", f"{n} {out}")


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "MESMA FONTE REPOSTOU · o grupo não duplica a própria oferta"))
