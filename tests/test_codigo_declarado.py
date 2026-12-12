"""
CÓDIGO DECLARADO — cupom sem crase × o mesmo código que outra fonte declarou.

Caso real (20/11, 22:22 BRT; logs da Railway e prévia pública):
  Promotom 114979 (22:22:12) "Cupom Amazon Primeira Compra ⏎ 50% OFF em
    R$ 80, limite de R$ 50 OFF: TORCIDA50" SEM crase (codes=0) →
    `amazon|cupb|primeira_compra` → post 39773.
  Samuel 128677 (22:22:17) o mesmo cupom COM crase → `amazon|cup|
    TORCIDA50` → post 39774.  Fada 18739 (22:25, com crase) → 39774.
  O Promotom pôs a crase 1h04m depois: EDIT_ANTIGO, ignorada. O cupom
  ficou DUPLICADO no canal até o dono apagar o 39773 (03:01).

Regra (familia.encontro_por_codigo): sem crase continua NÃO sendo cupom
(utils.cupom, doutrina de evidência); o código escrito em posição de
item ("<valor>…: COD") vira só um FATO exibido (`cupt|`). O encontro
exige, junto: o código DECLARADO (crase) por outra fonte num post vivo,
o mesmo código ESCRITO do outro lado, benefício igual, só cupom da mesma
plataforma, nenhum código em conflito, outra fonte e candidato único.

Falsas crases REAIS do corpus (as fontes marcam palavra como código):
`MAIS` (Fumotom 48172), `SIGA` (Fumotom 50213), `PRODUTOS` (Samuel
127188), `GARANTIDO` (Fumotom 48985).

  01  retrato: chaves, fatos escritos, falsas crases sem fato
  02  20/11 nas 6 ordens: 1 post só
  03  benefício diferente, mesmo código: separados (2 ordens)
  04  código em conflito: separados (2 ordens)
  05  produto que escreve o código nunca entra (2 ordens)
  06  falsas crases reais: nunca juntam
  07  mesma fonte: a regra não junta
  08  contrato direto: dois candidatos → nenhum; apagado pelo dono → nenhum
  09  post que aprendeu produto nunca é escolhido
  10  dois códigos ESCRITOS × post de um só: separados, nas duas ordens e
      simultâneos; os mesmos dois códigos dos dois lados: um post
  11  integração com a identidade numérica: a ponte pelo número/página
      nunca junta códigos escritos diferentes; sem código, junta

    python tests/test_codigo_declarado.py
"""
import itertools
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_espelho_cupons as E                                 # noqa: E402
import test_encontro_por_destino as D                           # noqa: E402
from test_cupom_sem_codigo import FADA, PROMOTOM, SAMUEL, msg   # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from database import db_exibida, db_set_delete_status          # noqa: E402
from pipeline import familia                                    # noqa: E402
from pipeline.identidade_oferta import identidades              # noqa: E402

FUMOTOM = -1003775401737
PSP = "https://www.amazon.com.br/promotion/psp/A1PRIMEIRACOMPRA"

# ── corpus real (prévia pública; formatação conferida no HTML) ───
PROMOTOM_114979 = ("Cupom Amazon Primeira Compra\n\n50% OFF em R$ 80, limite de R$ 50 "
                   "OFF: TORCIDA50\n\n-Resgate aqui: https://amzn.to/4vYE0Ie")
SAMUEL_128677 = ("🔥 Cupom Amazon Primeira Compra\n\n🎟 50% OFF em R$ 80, limite de R$ 50 "
                 "OFF: TORCIDA50\n\n⭐️ Teste aqui:\nhttps://amzn.to/4mgvnU7\n\nanúncio")
FADA_18739 = ("🚨 Cupom Amazon APP Primeira Compra\n\n🎟 50% OFF acima de R$80, limite "
              "R$50: TORCIDA50\n\n✅ Resgate aqui:\nhttps://amzn.to/4sdA6sw")


def real(chat, texto, crase=(), url=PSP, plat="amazon"):
    """Como a normalização entrega; `crase` = os trechos que a FONTE
    marcou como código (T0). Sem crase → nenhum cupom."""
    return D.real(chat, texto, url=url, plat=plat, codigos=list(crase) or None)


def _20_11():
    return {"promotom": real(PROMOTOM, PROMOTOM_114979),
            "samuel": real(SAMUEL, SAMUEL_128677, crase=["TORCIDA50"]),
            "fada": real(FADA, FADA_18739, crase=["TORCIDA50"])}


def _rodar(ns):
    c, out = D._rodar(list(ns))
    return {i: m.message for i, m in D._posts(c).items()}, out


# ══════════════════════════════════════════════════════════════════
def test_01_retrato(r):
    ns = _20_11()
    # A propriedade é "sem crase não é código": nenhuma chave `cup|`, e o
    # cupom continua sendo o de nome. Outras chaves de cupom sem código
    # (ex.: o valor completo `p:50-50`, frente do valor completo) não mudam
    # o que este teste prova.
    ids_p = identidades(ns["promotom"])
    r.check("amazon|cupb|primeira_compra" in ids_p
            and all(k.split("|")[1] == "cupb" for k in ids_p),
            "01.promotom_sem_crase_nao_e_codigo", str(ids_p))
    for k in ("samuel", "fada"):
        r.check(identidades(ns[k]) == ["amazon|cup|TORCIDA50"], f"01.{k}_codigo",
                str(identidades(ns[k])))
    fatos = {k: familia.codigos_no_texto(identidades(n), n.texto_analise, n.cupons)
             for k, n in ns.items()}
    r.check(fatos == {"promotom": ["amazon|cupt|TORCIDA50"], "samuel": [], "fada": []},
            "01.so_o_sem_crase_tem_fato_escrito", str(fatos))
    # o fato nunca é âncora: nenhuma mensagem o emite nas ofertas
    r.check(not any(familia.eh_chave_codigo_no_texto(k)
                    for n in ns.values() for k in identidades(n)),
            "01.fato_nunca_e_ancora")


def test_02_20_11_todas_as_ordens(r):
    falhas = []
    for ordem in itertools.permutations(("promotom", "samuel", "fada")):
        ns = _20_11()
        posts, out = _rodar(ns[k] for k in ordem)
        dest = {out[ns[k].msg_id] for k in ordem}
        if not (len(posts) == 1 and len(dest) == 1
                and all("TORCIDA50" in t for t in posts.values())):
            falhas.append((ordem, posts, out))
    r.check(not falhas, "02.seis_ordens_um_post", str(falhas[:2]))


def test_03_beneficio_diferente_separa(r):
    outro = PROMOTOM_114979.replace("50% OFF em R$ 80", "30% OFF em R$ 80")
    for nome, ordem in (("sem_crase_antes", ("p", "s")), ("crase_antes", ("s", "p"))):
        ns = {"p": real(PROMOTOM, outro), "s": real(SAMUEL, SAMUEL_128677, crase=["TORCIDA50"])}
        posts, out = _rodar(ns[k] for k in ordem)
        r.check(len(posts) == 2 and out[ns["p"].msg_id] != out[ns["s"].msg_id],
                f"03.{nome}.dois_posts", f"{posts} {out}")


def test_04_codigo_em_conflito_separa(r):
    # o lado com crase declara um SEGUNDO código que o outro não menciona
    dois = SAMUEL_128677.replace(
        "OFF: TORCIDA50", "OFF: TORCIDA50\n🎟 R$ 20 OFF em R$ 100: OUTRO20")
    for nome, ordem in (("sem_crase_antes", ("p", "s")), ("crase_antes", ("s", "p"))):
        ns = {"p": real(PROMOTOM, PROMOTOM_114979),
              "s": real(SAMUEL, dois, crase=["TORCIDA50", "OUTRO20"])}
        posts, out = _rodar(ns[k] for k in ordem)
        r.check(len(posts) == 2 and out[ns["p"].msg_id] != out[ns["s"].msg_id],
                f"04.{nome}.dois_posts", f"{posts} {out}")


def test_05_produto_que_escreve_o_codigo_nunca_entra(r):
    produto = ("Echo Dot 5ª geração\n\nR$ 299\n50% OFF em R$ 80, limite de R$ 50 OFF: "
               "TORCIDA50\n\nhttps://amzn.to/x")
    url_produto = "https://www.amazon.com.br/dp/B09B8V1LZ3"
    for nome, ordem in (("produto_antes", ("p", "s")), ("cupom_antes", ("s", "p"))):
        ns = {"p": real(PROMOTOM, produto, url=url_produto),
              "s": real(SAMUEL, SAMUEL_128677, crase=["TORCIDA50"])}
        r.check(familia.codigos_no_texto(identidades(ns["p"]), ns["p"].texto_analise,
                                         ns["p"].cupons) == [],
                f"05.{nome}.produto_sem_fato", str(identidades(ns["p"])))
        posts, out = _rodar(ns[k] for k in ordem)
        r.check(len(posts) == 2 and out[ns["p"].msg_id] != out[ns["s"].msg_id],
                f"05.{nome}.dois_posts", f"{posts} {out}")


def test_06_falsas_crases_reais_nunca_juntam(r):
    # A fonte marcou PALAVRA como código: o post "declara" MAIS / PRODUTOS.
    # O outro lado escreve a palavra, mas fora de posição de código, ou
    # nem é cupom: nenhum fato escrito, nenhum encontro.
    casos = [
        ("mais", real(FUMOTOM, "Cupom Amazon 10% OFF em R$ 100: MAIS\n\nhttps://amzn.to/a",
                      crase=["MAIS"]),
         real(PROMOTOM, "Amazon Fire TV Stick 4K (modelo mais recente), streaming em 4K "
                        "simplificado\n\nR$ 299\n\nhttps://amzn.to/b",
              url="https://www.amazon.com.br/dp/B0CQMRKRV5")),
        ("produtos", real(SAMUEL, "🔥 Cupom Amazon 10% OFF em R$ 100: PRODUTOS\n\nhttps://amzn.to/c",
                          crase=["PRODUTOS"]),
         real(FUMOTOM, "Cupom Amazon em produtos selecionados - R$50 OFF\n\n-CUPOM: MAGA50"
                       "\n\nhttps://amzn.to/d")),
    ]
    for nome, declara, escreve in casos:
        r.check(familia.codigos_no_texto(identidades(escreve), escreve.texto_analise,
                                         escreve.cupons) == [],
                f"06.{nome}.sem_fato_escrito", escreve.texto_analise[:60])
        for ordem in ((declara, escreve), (escreve, declara)):
            posts, out = _rodar(ordem)
            r.check(out[declara.msg_id] != out[escreve.msg_id],
                    f"06.{nome}.separados", f"{posts} {out}")


def test_07_mesma_fonte_a_regra_nao_junta(r):
    ns = {"a": real(SAMUEL, SAMUEL_128677.replace("⭐️ Teste aqui", "Resgate")),
          "b": real(SAMUEL, SAMUEL_128677, crase=["TORCIDA50"])}
    out_log = {}
    c, out = D._rodar([ns["a"], ns["b"]])
    out_log["posts"] = len(D._posts(c))
    r.check(out[ns["a"].msg_id] != out[ns["b"].msg_id], "07.mesma_fonte_separados",
            f"{out_log} {out}")


def _copia_do_post(m1: int) -> int:
    """Um SEGUNDO post vivo idêntico ao m1 (estado e exibição), sem
    origem — o caminho normal nunca o cria (a chave `cupb` do mesmo cupom
    é uma só); serve para provar a guarda de ambiguidade isolada."""
    from test_cupom_sem_codigo import _db
    m2 = m1 + 500
    with _db() as db:
        cols = [r[1] for r in db.execute("PRAGMA table_info(post_estado)").fetchall()]
        sel = ", ".join("?" if c == "msg_id_dest" else c for c in cols)
        db.execute(f"INSERT INTO post_estado ({', '.join(cols)}) SELECT {sel} "
                   f"FROM post_estado WHERE msg_id_dest=?", (m2, m1))
        db.execute("INSERT INTO post_exibida (msg_id_dest, identity, ts) "
                   "SELECT ?, identity, ts FROM post_exibida WHERE msg_id_dest=?", (m2, m1))
    return m2


def test_08_contrato_direto(r):
    out = {}

    async def corpo(c):
        p1 = real(PROMOTOM, PROMOTOM_114979)
        await E.pub(p1)
        m1 = E.principal_de(c, p1)
        m2 = _copia_do_post(m1)
        s = real(SAMUEL, SAMUEL_128677, crase=["TORCIDA50"])
        ofs = identidades(s)
        out["dois_candidatos"] = familia.encontro_por_codigo(
            ofs, [], s.texto_analise, s.chat, s.msg_id)
        db_set_delete_status(m2, "apagado")
        out["um_apagado"] = (familia.encontro_por_codigo(
            ofs, [], s.texto_analise, s.chat, s.msg_id), m1)
        out["fato_exibido"] = any(familia.eh_chave_codigo_no_texto(k)
                                  for k in db_exibida(m1))
        out["com_destino"] = familia.encontro_por_codigo(
            ofs, [], s.texto_analise, s.chat, s.msg_id, destinos=("lista:x",))
        out["mesma_fonte"] = familia.encontro_por_codigo(
            ofs, [], s.texto_analise, PROMOTOM, s.msg_id)
    E.cenario(corpo)
    r.check(out["dois_candidatos"] is None, "08.dois_candidatos_nenhum", str(out))
    r.check(out["um_apagado"][0] == out["um_apagado"][1], "08.apagado_nao_conta", str(out))
    r.check(out["fato_exibido"], "08.post_exibe_o_fato", str(out))
    r.check(out["com_destino"] is None, "08.destino_fora_da_regra", str(out))
    r.check(out["mesma_fonte"] is None, "08.mesma_fonte_fora", str(out))


def test_09_post_que_aprendeu_produto_nunca_e_escolhido(r):
    """A trava do lado do POST: um post de cupom que passou a ter âncora de
    produto (aprendida) deixa de ser só cupom — nunca é escolhido, nem com
    o código escrito e o benefício igual."""
    out = {}

    async def corpo(c):
        p1 = real(PROMOTOM, PROMOTOM_114979)
        await E.pub(p1)
        m1 = E.principal_de(c, p1)
        s = real(SAMUEL, SAMUEL_128677, crase=["TORCIDA50"])
        ofs = identidades(s)
        out["antes"] = familia.encontro_por_codigo(ofs, [], s.texto_analise, s.chat, s.msg_id)
        familia.absorver(m1, ["amazon|B09B8V1LZ3"])
        out["depois"] = familia.encontro_por_codigo(ofs, [], s.texto_analise, s.chat, s.msg_id)
        out["m1"] = m1
    E.cenario(corpo)
    r.check(out["antes"] == out["m1"], "09.so_cupom_e_escolhido", str(out))
    r.check(out["depois"] is None, "09.com_produto_nunca", str(out))


def test_10_dois_codigos_escritos_nao_entram_em_post_de_um(r):
    """A mensagem sem crase que escreve DOIS códigos não é o cupom do post
    que declara só um deles (o segundo sumiria dentro dele) — e o post da
    lista de dois não acolhe o cupom avulso de um: o resultado não depende
    da ordem. Com os MESMOS dois códigos dos dois lados, é o mesmo cupom."""
    dois_sem_crase = PROMOTOM_114979.replace(
        "OFF: TORCIDA50", "OFF: TORCIDA50\n\nR$ 20 OFF em R$ 100: OUTRO20")
    dois_com_crase = SAMUEL_128677.replace(
        "OFF: TORCIDA50", "OFF: TORCIDA50\n🎟 R$ 20 OFF em R$ 100: OUTRO20")
    import asyncio
    for nome, ordem in (("crase_antes", ("s", "p")), ("sem_crase_antes", ("p", "s")),
                        ("juntos", None)):
        ns = {"p": real(PROMOTOM, dois_sem_crase),
              "s": real(SAMUEL, SAMUEL_128677, crase=["TORCIDA50"])}
        fatos = familia.codigos_no_texto(identidades(ns["p"]), ns["p"].texto_analise,
                                         ns["p"].cupons)
        r.check(sorted(fatos) == ["amazon|cupt|OUTRO20", "amazon|cupt|TORCIDA50"],
                f"10.{nome}.dois_fatos_escritos", str(fatos))
        if ordem is None:
            c, out = D._rodar([ns["p"], ns["s"]], juntos=True)
            posts = D._posts(c)
        else:
            posts, out = _rodar(ns[k] for k in ordem)
        r.check(len(posts) == 2 and out[ns["p"].msg_id] != out[ns["s"].msg_id],
                f"10.{nome}.dois_posts", f"{len(posts)} {out}")
        # controle: os MESMOS dois códigos dos dois lados → um post
        ns = {"p": real(PROMOTOM, dois_sem_crase),
              "s": real(SAMUEL, dois_com_crase, crase=["TORCIDA50", "OUTRO20"])}
        if ordem is None:
            c, out = D._rodar([ns["p"], ns["s"]], juntos=True)
            posts = D._posts(c)
        else:
            posts, out = _rodar(ns[k] for k in ordem)
        r.check(len(posts) == 1 and out[ns["p"].msg_id] == out[ns["s"].msg_id],
                f"10.{nome}.mesmos_dois_um_post", f"{len(posts)} {out}")


def test_11_ponte_numerica_respeita_o_codigo_escrito(r):
    """A identidade numérica junta o mesmo cupom em outro nível de detalhe
    (aqui pela MESMA página de campanha, única e com EVIDÊNCIA de
    específica: o mesmo cupom em duas ocasiões passadas). Com códigos
    ESCRITOS diferentes (sem crase), são cupons diferentes — o código
    mencionado é identidade. Sem código nenhum, a mesma dupla junta
    (controle)."""
    seco = "Cupom Amazon APP\n\nR$ 20 OFF: ABCVINTE20\n\n-Resgate aqui: https://amzn.to/4vYE0Ie"
    piso = "🔥 Cupom Amazon APP\n\n🎟 R$ 20 OFF em R$ 100: XYZVINTE20\n\nhttps://amzn.to/4mgvnU7"
    casos = (("codigos_diferentes", seco, piso, 2),
             ("mesmo_codigo", seco, piso.replace("XYZVINTE20", "ABCVINTE20"), 1),
             ("sem_codigo", seco.replace(": ABCVINTE20", ""), piso.replace(": XYZVINTE20", ""), 1))
    evidencia = "Cupom Amazon APP\n\nR$ 20 OFF em R$ 100\n\n-Resgate aqui: https://amzn.to/ev"

    async def passado(c):
        from database_conexao import _db
        for fonte in (FUMOTOM, FADA):           # duas ocasiões PASSADAS
            n = real(fonte, evidencia)
            await E.pub(n)
            mid = E.principal_de(c, n)          # (fora do _db: mutex não reentrante)
            with _db() as db:
                db.execute("UPDATE post_estado SET janela_fim=? WHERE msg_id_dest=?", (1.0, mid))

    for rot, ta, tb, esperado in casos:
        for nome, ordem in (("a_antes", ("a", "b")), ("b_antes", ("b", "a")), ("juntos", None)):
            ns = {"a": real(PROMOTOM, ta), "b": real(SAMUEL, tb)}
            seq = [ns["a"], ns["b"]] if ordem is None else [ns[k] for k in ordem]
            c, out = D._rodar(seq, antes=passado, juntos=ordem is None)
            posts = {i: m for i, m in D._posts(c).items()
                     if "amzn.to/ev" not in (getattr(m, "message", "") or "")}
            mesmo = out[ns["a"].msg_id] == out[ns["b"].msg_id]
            r.check(len(posts) == esperado and mesmo == (esperado == 1),
                    f"11.{rot}.{nome}", f"{len(posts)} {out}")


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom', 'fumotom', 'SamuelF3lipePromo',), texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "CÓDIGO DECLARADO · cupom sem crase × código de outra fonte"))
