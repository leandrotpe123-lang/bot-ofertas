"""
CURADORIA — o COMENTÁRIO positivo do Nerd Ofertas é aval; a EDIÇÃO de post
antigo dele não é. Pelo caminho REAL da curadoria (o andaime de
tests/test_curadoria.py: Telethon real, processar/_pipeline/portão/
publicação reais, banco real temporário).

Decisão do Léo (17/12/2026): "nós vamos pegar os comentários dele… precinho,
bom preço, vai esgotar… e detectando que passou esses produtos nos outros
grupos, aí pode soltar também" — "só não pode passar o negócio do grupo
dele". O comentário vem "embaixo do post" (SOLTO, logo abaixo) ou "puxa pro
lado e marca aquele post" (RESPOSTA).

CASOS REAIS (prévia pública t.me/s/nerdofertas, 12/12 → 17/12/2026, 320
mensagens, 7 respostas):
  160206 → 160205  "precinho"                        (sinal)
  160269 → 160268  "PREÇÃO"                          (sinal)
  160133           "corre", 8 s depois de 160132     (solto, sinal)
  160303 → 160301  "Também tem essa https://link.amazon/B0c1B8vJy"
  160229 → 155389  "https://nerdofertas.com/oferta/26621/…" (o site dele)
EDIÇÃO EM LOTE de posts antigos (logs de produção, 15–17/12/2026):
  52093 de 30/11/2024 ("Monitor Gamer UltraGear LG 24" a R$ 449") virou
  aval em 16/12 às 20:32; 44203 de 20/07/2024 ("Fonte Gamdias 650W") em
  17/12 à 01:32; 56154–56234 de 28/02/2025 relidos em 10 s em 15/12.

  01  RESPOSTA "precinho" ao post do Nerd cujo aval já passou da janela: o
      comentário é aval com a data DELE e solta a segurada do Promotom do
      MESMO produto — um post só; nada do Nerd vai ao canal
  02  SOLTO que nomeia o produto ("Precin nos monitores"): o post do lote
      (comentario_sinal.alvo_solto) — a segurada sai
  03  SOLTO "corre" logo abaixo do post: o imediatamente anterior; o aval do
      comentário entra no banco com a data dele
  04  RECUSADOS (sem aval, a segurada fica): convite do grupo (link t.me ou
      texto), @, "Esgotou", "Não tá barato"; e com link de oferta ou do
      site dele (casos reais) é OFERTA, como nas fontes — nunca sinal
  05  sem rede: o comentário não identifica nada (os produtos vêm do banco)
      e nunca entra no funil de publicação
  06  comentário sobre post do Nerd SEM produto vigiado não é aval
  07  resposta a mensagem de OUTRO chat não é aval
  08  o mesmo comentário pelo handler e pela varredura: um aval só; a
      EDIÇÃO do comentário não é sinal novo
  09  EDIÇÃO de post antigo não é aval (caso real 52093 de 2024): nem
      identifica (sem rede); 24 h é o limite — 23h55 ainda vale (a edição
      do mesmo dia, como o teste 58), 24h05 não
  10  curadoria DESLIGADA: o comentário não faz nada

    python tests/test_curadoria_sinal_nerd.py
"""
import asyncio
import datetime as dt
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_curadoria as tc                                     # noqa: E402  (andaime)
from _harness_e5 import rodar                                   # noqa: E402
from database_conexao import _db                                # noqa: E402
from telethon.tl import types                                   # noqa: E402

from pipeline import curadoria                                  # noqa: E402

NERD = tc.CHAT["nerdofertas"]
MON_NERD = "➡️ Monitor Samsung ViewFinity S5 34\" UWQHD 100Hz\n\n✅ R$ 1.599 😱😱"
MON_PROMO = "Monitor Samsung ViewFinity S5 34 UWQHD VA 100Hz\n\nR$ 1599"


def comentario(mid, texto, *, responde=None, idade_s=2.0, peer=None, editada=False):
    """Mensagem do Nerd que é comentário: SOLTO (sem resposta) ou RESPOSTA a
    `responde` (do próprio canal, ou do chat `peer`)."""
    m = tc.mensagem("nerdofertas", mid, texto, idade_s=idade_s, editada=editada)
    if responde:
        m.reply_to = types.MessageReplyHeader(reply_to_msg_id=responde,
                                              reply_to_peer_id=peer)
    return m


def envelhecer_nerd(mid, segundos):
    """O aval do post do Nerd ficou para trás: as linhas dele no banco têm
    `segundos` (a memória curta segue com a data do Telegram)."""
    t = time.time() - segundos
    with _db() as db:
        db.execute("UPDATE curadoria_aval SET ts=? WHERE fonte=? AND msg_id=?", (t, NERD, mid))
        db.execute("UPDATE curadoria_chave SET ts_entrada=? WHERE chat=? AND msg_id=?",
                   (t, NERD, mid))


class _Conta:
    """Conta as chamadas a curadoria._identificar (a rede da leitura)."""
    def __init__(self):
        self.n = 0

    def __enter__(self):
        self.real = curadoria._identificar

        async def contar(links):
            self.n += 1
            return await self.real(links)
        curadoria._identificar = contar
        return self

    def __exit__(self, *a):
        curadoria._identificar = self.real
        return False


async def _post_do_nerd_velho(mundo, asin, texto=MON_NERD, velho_s=20 * 60):
    """O Nerd posta o produto (lido e gravado como aval na hora) e o tempo
    passa: o aval dele fica fora da janela de quem chegar agora."""
    mid = await tc.nerd(mundo, texto, tc.amz(asin), pelo_handler=True)
    envelhecer_nerd(mid, velho_s)
    return mid


def _sem_texto_do_nerd(mundo, *textos):
    return all(t not in (c or "") for _, c in mundo.criados for t in textos)


# ══════════════════════════════════════════════════════════════════
def test_01_resposta_precinho_solta_a_segurada(r):
    s = {}

    async def corpo(mundo):
        mid_n = await _post_do_nerd_velho(mundo, "B0SINAL001")
        p = await tc.chega(mundo, "promotom", MON_PROMO, tc.amz("B0SINAL001"))
        s["antes"] = (tc.retida("promotom", p), len(tc.posts(mundo)))
        com = tc.novo_id()
        with tc._Logs() as logs:
            await tc.pelo_handler(mundo, comentario(com, "precinho", responde=mid_n))
        s["depois"] = (tc.retida("promotom", p), len(tc.posts(mundo)))
        s["aval"] = [c for c, _ in tc.avais_de(com)]
        s["log"] = logs.tem("[CURADORIA_SINAL_DO_AVALISTA]")
        s["limpo"] = _sem_texto_do_nerd(mundo, "precinho", "😱")
    tc.cenario(corpo)
    r.check(s["antes"] == ("retida", 0), "01.sem_aval_na_janela_segura", str(s["antes"]))
    r.check(s["depois"] == ("liberada", 1), "01.comentario_solta_um_post", str(s["depois"]))
    r.check(s["aval"] == ["amazon|B0SINAL001"], "01.aval_com_o_produto_do_post", str(s["aval"]))
    r.check(len(s["log"]) == 1 and "marcado" in s["log"][0], "01.log", str(s["log"]))
    r.check(s["limpo"], "01.nada_do_nerd_no_canal")


def test_02_solto_que_nomeia_o_produto(r):
    s = {}

    async def corpo(mundo):
        mid_n = await _post_do_nerd_velho(mundo, "B0SINAL002", velho_s=6 * 60)
        p = await tc.chega(mundo, "promotom", MON_PROMO, tc.amz("B0SINAL002"))
        s["antes"] = tc.retida("promotom", p)
        com = tc.novo_id()
        with tc._Logs() as logs:
            await tc.pelo_handler(mundo, comentario(com, "Precin nos monitores"))
        s["depois"] = (tc.retida("promotom", p), len(tc.posts(mundo)))
        s["log"] = logs.tem("[CURADORIA_SINAL_DO_AVALISTA]")
        s["mid_n"] = mid_n
    tc.cenario(corpo)
    r.check(s["antes"] == "retida", "02.segura", str(s["antes"]))
    r.check(s["depois"] == ("liberada", 1), "02.solto_solta", str(s["depois"]))
    r.check(len(s["log"]) == 1 and "lote" in s["log"][0]
            and f"alvos=[{s['mid_n']}]" in s["log"][0], "02.alvo_pelo_lote", str(s["log"]))


def test_03_solto_corre_logo_abaixo(r):
    s = {}

    async def corpo(mundo):
        mid_n = await tc.nerd(mundo, MON_NERD, tc.amz("B0SINAL003"), pelo_handler=True)
        com = tc.novo_id()
        antes = time.time()
        with tc._Logs() as logs:
            await tc.pelo_handler(mundo, comentario(com, "corre"))
        s["aval"] = tc.avais_de(com)
        s["antes"] = antes
        s["log"] = logs.tem("[CURADORIA_SINAL_DO_AVALISTA]")
        s["mid_n"] = mid_n
    tc.cenario(corpo)
    r.check([c for c, _ in s["aval"]] == ["amazon|B0SINAL003"], "03.aval_do_comentario",
            str(s["aval"]))
    r.check(all(abs(t - s["antes"]) < 30 for _, t in s["aval"]), "03.com_a_data_do_comentario",
            str(s["aval"]))
    r.check(len(s["log"]) == 1 and "imediato" in s["log"][0]
            and f"alvos=[{s['mid_n']}]" in s["log"][0], "03.alvo_imediato", str(s["log"]))


# Com link de oferta é OFERTA, não comentário (como nas fontes): vai pela
# leitura de post — não é hardware, nada acontece; nunca é sinal.
COM_LINK = [
    "Também tem essa https://link.amazon/B0c1B8vJy",                          # real 160303
    "https://nerdofertas.com/oferta/26621/almofadas-gratis-na-cama-inbox",    # real 160229
    "precinho https://link.amazon/B0c1B8vJy",
]
RECUSADOS = [
    ("Entra no grupo t.me/nerdofertasvip que lá sai primeiro", "link"),
    ("Entrem no nosso grupo VIP que lá sai primeiro", "grupo_falando_de_si"),
    ("@nerdofertas precinho", "arroba"),
    ("Esgotou", "nao_e_positivo"),
    ("Não tá barato", "sinal_negado"),
]


def test_04_recusados_nao_soltam(r):
    s = {}

    async def corpo(mundo):
        mid_n = await _post_do_nerd_velho(mundo, "B0SINAL004")
        p = await tc.chega(mundo, "promotom", MON_PROMO, tc.amz("B0SINAL004"))
        s["coms"] = []
        with tc._Logs() as logs:
            for texto, _ in RECUSADOS:
                com = tc.novo_id()
                s["coms"].append(com)
                await tc.pelo_handler(mundo, comentario(com, texto, responde=mid_n))
            for texto in COM_LINK:
                com = tc.novo_id()
                s["coms"].append(com)
                await tc.pelo_handler(mundo, comentario(com, texto, responde=mid_n))
        s["sinais"] = logs.tem("[CURADORIA_SINAL_DO_AVALISTA]")
        s["depois"] = (tc.retida("promotom", p), len(tc.posts(mundo)))
        s["avais"] = [tc.avais_de(c) for c in s["coms"]]
        s["recusas"] = logs.tem("[CURADORIA_SINAL_RECUSADO]")
        s["limpo"] = _sem_texto_do_nerd(mundo, "nerdofertas.com", "link.amazon", "grupo VIP")
    tc.cenario(corpo)
    r.check(s["depois"] == ("retida", 0), "04.segurada_fica", str(s["depois"]))
    r.check(all(a == [] for a in s["avais"]), "04.nenhum_aval", str(s["avais"]))
    for (texto, motivo), linha in zip(RECUSADOS, s["recusas"]):
        r.check(f"motivo={motivo}" in linha, f"04.motivo.{motivo}", linha)
    r.check(len(s["recusas"]) == len(RECUSADOS), "04.cada_um_no_log", str(s["recusas"]))
    r.check(s["sinais"] == [], "04.com_link_e_oferta_nunca_sinal", str(s["sinais"]))
    r.check(s["limpo"], "04.nada_do_nerd_no_canal")


def test_05_sem_rede_e_fora_do_funil(r):
    s = {}

    async def corpo(mundo):
        mid_n = await _post_do_nerd_velho(mundo, "B0SINAL005")
        p = await tc.chega(mundo, "promotom", MON_PROMO, tc.amz("B0SINAL005"))
        despachados = []
        real = curadoria._estado["despachar"]

        async def despachar(ev, *a, **k):
            despachados.append(int(getattr(ev, "chat_id", 0) or 0))
            return await real(ev, *a, **k)
        curadoria._estado["despachar"] = despachar
        try:
            with _Conta() as conta:
                await tc.pelo_handler(mundo, comentario(tc.novo_id(), "PREÇÃO", responde=mid_n))
        finally:
            curadoria._estado["despachar"] = real
        s["rede"] = conta.n
        s["despachados"] = despachados
        s["estado"] = tc.retida("promotom", p)
    tc.cenario(corpo)
    r.check(s["rede"] == 0, "05.nenhuma_identificacao", str(s["rede"]))
    r.check(s["estado"] == "liberada", "05.soltou", str(s["estado"]))
    r.check(s["despachados"] and all(c == tc.PEER["promotom"] for c in s["despachados"]),
            "05.so_a_segurada_da_fonte_entra_no_funil", str(s["despachados"]))


def test_06_post_do_nerd_sem_produto_vigiado(r):
    s = {}

    async def corpo(mundo):
        mid_n = await tc.nerd(mundo, "➡️ Air Fryer Mondial 4L\n\n✅ R$ 199 😱😱",
                              tc.amz("B0SINAL006"), pelo_handler=True)
        com = tc.novo_id()
        with tc._Logs() as logs:
            await tc.pelo_handler(mundo, comentario(com, "precinho", responde=mid_n))
        s["aval"] = tc.avais_de(com)
        s["log"] = logs.tem("[CURADORIA_SINAL_SEM_PRODUTO]")
    tc.cenario(corpo)
    r.check(s["aval"] == [], "06.sem_aval", str(s["aval"]))
    r.check(len(s["log"]) == 1, "06.log_sem_produto", str(s["log"]))


def test_07_resposta_de_outro_chat(r):
    s = {}

    async def corpo(mundo):
        mid_n = await _post_do_nerd_velho(mundo, "B0SINAL007")
        p = await tc.chega(mundo, "promotom", MON_PROMO, tc.amz("B0SINAL007"))
        com = tc.novo_id()
        await tc.pelo_handler(mundo, comentario(com, "precinho", responde=mid_n,
                                                peer=types.PeerChannel(1700000999)))
        s["r"] = (tc.avais_de(com), tc.retida("promotom", p))
    tc.cenario(corpo)
    r.check(s["r"] == ([], "retida"), "07.outro_chat_nao_e_aval", str(s["r"]))


def test_08_um_aval_so_e_edicao_nao_e_sinal(r):
    s = {}

    async def corpo(mundo):
        mid_n = await _post_do_nerd_velho(mundo, "B0SINAL008")
        com = tc.novo_id()
        m = comentario(com, "precinho", responde=mid_n)
        await tc.pelo_handler(mundo, m)
        await tc.pelo_handler(mundo, m)                                   # update repetido
        await curadoria._observar_aval(tc.PEER["nerdofertas"], m, autoritativa=True,
                                       origem="varredura")
        await tc.drenar()
        s["uma"] = tc.avais_de(com)
        ed = comentario(com, "precinho demais, corre", responde=mid_n, editada=True)
        with tc._Logs() as logs:
            await tc.pelo_handler(mundo, ed, editada=True)
        s["editada"] = tc.avais_de(com)
        s["log"] = logs.tem("[CURADORIA_SINAL_DO_AVALISTA]")
    tc.cenario(corpo)
    r.check(len(s["uma"]) == 1, "08.um_aval", str(s["uma"]))
    r.check(s["editada"] == s["uma"] and s["log"] == [], "08.edicao_nao_e_sinal",
            str((s["editada"], s["log"])))


def test_09_edicao_de_post_antigo_nao_e_aval(r):
    s = {}
    DIA = 24 * 3600

    async def corpo(mundo):
        p = await tc.chega(mundo, "promotom", MON_PROMO, tc.amz("B0VELHO001"))
        # caso real: 52093 de 30/11/2024, editado em 16/12/2026
        velho = tc.novo_id()
        m = tc.versao_nerd(velho, "#MercadoLivre\n🖥 Monitor Gamer 100Hz UltraGear LG 24\" "
                           "Full HD IPS\n\n✅ Preço: R$ 449",
                           {"https://nerd.teste/velho/1": tc.amz("B0VELHO001")},
                           idade_s=381 * DIA, edit_idade_s=0)
        with _Conta() as conta, tc._Logs() as logs:
            await tc.pelo_handler(mundo, m, editada=True)
        s["velho"] = (tc.avais_de(velho), conta.n, tc.retida("promotom", p),
                      len(logs.tem("[CURADORIA_AVAL_EDICAO_ANTIGA]")))
        # o limite: 24h05 não vale; 23h55 vale (edição do mesmo dia)
        q = await tc.chega(mundo, "fumotom", MON_PROMO, tc.amz("B0VELHO002"))
        passou = tc.novo_id()
        await tc.pelo_handler(mundo, tc.versao_nerd(
            passou, MON_NERD, {"https://nerd.teste/velho/2": tc.amz("B0VELHO002")},
            idade_s=DIA + 300, edit_idade_s=0), editada=True)
        s["24h05"] = (tc.avais_de(passou), tc.retida("fumotom", q))
        dentro = tc.novo_id()
        await tc.pelo_handler(mundo, tc.versao_nerd(
            dentro, MON_NERD, {"https://nerd.teste/velho/3": tc.amz("B0VELHO002")},
            idade_s=DIA - 300, edit_idade_s=0), editada=True)
        s["23h55"] = ([c for c, _ in tc.avais_de(dentro)], tc.retida("fumotom", q))
    tc.cenario(corpo)
    r.check(s["velho"] == ([], 0, "retida", 1), "09.post_de_2024_editado_nao_e_aval",
            str(s["velho"]))
    r.check(s["24h05"] == ([], "retida"), "09.24h05_nao_vale", str(s["24h05"]))
    r.check(s["23h55"] == (["amazon|B0VELHO002"], "liberada"), "09.23h55_vale",
            str(s["23h55"]))


def test_10_desligada_nao_faz_nada(r):
    s = {}

    async def corpo(mundo):
        com = tc.novo_id()
        with tc._Logs() as logs:
            await curadoria._observar_aval(tc.PEER["nerdofertas"],
                                           comentario(com, "precinho", responde=123))
        s["r"] = (tc.avais_de(com), logs.tem("[CURADORIA_SINAL"))
    tc.cenario(corpo, modo="DESLIGADO")
    r.check(s["r"] == ([], []), "10.desligada", str(s["r"]))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CURADORIA · comentário do Nerd é aval · edição antiga não é"))
