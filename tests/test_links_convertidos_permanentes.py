"""
LINKS CONVERTIDOS — guardados no banco SEM PRAZO; só os convertidos.

Pedido do dono (29/11/2026): o link já convertido para ele fica guardado
no banco para sempre, para ser reaproveitado sem chamar a API de novo;
limpar é decisão dele, feita por ele. E só o CONVERTIDO entra: link que
sai como chegou não é guardado.

CASO REAL (produção, 29/11/2026, deploy 26d6eae6): a varredura de 5 em
5 minutos (main._health_check → database_manutencao.db_limpar) apagava
de links_cache o link convertido sem uso há 30 dias (config.
TTL_LINK_INATIVO). Entre as varreduras de 17:36:03 e 17:41:03 UTC a
tabela caiu de `💚 links=16939` para `💚 links=16936` sem nenhum descarte
de entrada inválida no intervalo — e com uma conversão Amazon nova às
17:40:19 (SiteStripe 200), que só soma linhas.

NÃO CONVERTIDO GUARDADO: a Shopee gravava o repasse direto
(flapremios.com.br, publicado como chegou) como "link → ele mesmo".
O que vai ao grupo NÃO muda — o flapremios segue saindo como chegou
(decisão do dono, 29/11); só o registro inútil some. Com o cache sem
prazo, um registro assim ficaria para sempre.

QUEM SABE O QUE É CONVERSÃO É A PLATAFORMA: o link fixo do dono que
chega de uma fonte sai igual ao que chegou e É dele — é guardado. Uma
regra genérica ("publicada igual à recebida não grava") o confundiria
com o repasse; por isso a garantia é o inventário fechado (teste 03).

A Amazon com cookie morto (SiteStripe falha) publica a longa e NÃO
grava nada: provado em tests/test_amazon_cache_so_short.py (a, b, i).

  01  convertido com 8, 31, 61, 400 e 3650 dias sem uso: fica no banco
      depois da varredura e é servido do banco
  02  a varredura segue limpando as outras tabelas (post_estado de 31
      dias sai) e o encurtador próprio (short_links) fica
  03  inventário FECHADO de quem grava no cache: cada ponto grava o que
      é do dono (conversão ou link fixo dele); nenhum grava a própria
      entrada; ninguém grava por fora do mediador (utils.cache_links)
  04  flapremios: sai igual a antes (como chegou, sem rede) e não é
      guardado — a Shopee nem pede para gravar
  05  a leitura marca o último uso (dado para a limpeza manual do dono)
  06  caminho real do normalizador: convertido de 400 dias, depois da
      varredura, é servido sem expansão e sem API

    python tests/test_links_convertidos_permanentes.py
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_shopee_expansao import (_Rede, _com_rede, _limpar_memoria,  # noqa: E402
                                  _so_cache_banco, PRODUTO_LIMPO)
from _harness_e5 import rodar                                   # noqa: E402
from database_conexao import _db                                # noqa: E402
from database_manutencao import db_limpar                       # noqa: E402
from pipeline import normalizacao_links                         # noqa: E402
from plataformas.contrato import Afiliacao                      # noqa: E402
from plataformas.shopee import afiliacao as shp                 # noqa: E402
from utils.cache_links import consultar_link, registrar_link     # noqa: E402
from utils.urls import _cache_key                               # noqa: E402

DIA = 86400
FONTE = "https://s.shopee.com.br/FonteX"          # link curto que a fonte mandou
NOSSO = "https://s.shopee.com.br/NossoY"          # o convertido para o dono
FLA = "https://flapremios.com.br/premio/abc123"


def _proibida(u):
    return AssertionError(f"rede proibida: {u}")


def _gravar(url, idade_dias, publicada=NOSSO):
    """Convertido gravado pelo caminho de sempre, com o último uso no passado."""
    registrar_link(url, Afiliacao(publicada, PRODUTO_LIMPO), "shopee")
    with _db() as db:
        db.execute("UPDATE links_cache SET ts=? WHERE url_orig=?",
                   (time.time() - idade_dias * DIA, _cache_key(url)))


def _linha(url):
    with _db() as db:
        return db.execute("SELECT url_conv, url_canon, plat, ts FROM links_cache "
                          "WHERE url_orig=?", (_cache_key(url),)).fetchone()


def _sem_rede(fluxo):
    rede = _Rede(_proibida, api=_proibida)
    return _com_rede(rede, fluxo), rede


def test_01_convertido_nao_expira(r):
    idades = (8, 31, 61, 400, 3650)

    async def fluxo():
        for d in idades:
            _gravar(f"{FONTE}{d}", d, f"{NOSSO}{d}")
        db_limpar()
        return {d: (_linha(f"{FONTE}{d}"), _so_cache_banco(f"{FONTE}{d}")) for d in idades}
    res, rede = _sem_rede(fluxo)
    for d in idades:
        linha, servido = res[d]
        r.check(linha is not None and linha[0] == f"{NOSSO}{d}",
                f"01.{d}_dias_fica_no_banco", str(linha))
        r.check(getattr(servido, "publicada", None) == f"{NOSSO}{d}"
                and getattr(servido, "canonica", None) == PRODUTO_LIMPO,
                f"01.{d}_dias_servido", str(servido))
    r.check(rede.chamadas_api == [] and rede.chamadas_exp == [], "01.zero_rede")


def test_02_varredura_segue_nas_outras_tabelas(r):
    agora = time.time()

    async def fluxo():
        _gravar(FONTE + "V", 400)
        with _db() as db:
            db.execute("INSERT INTO post_estado(msg_id_dest, ts) VALUES(?,?)",
                       (991001, agora - 31 * DIA))
            db.execute("INSERT INTO post_estado(msg_id_dest, ts) VALUES(?,?)",
                       (991002, agora - 1 * DIA))
            db.execute("INSERT INTO short_links(code, url, ts) VALUES(?,?,?)",
                       ("velho1", NOSSO, agora - 400 * DIA))
        db_limpar()
        with _db() as db:
            posts = sorted(m for (m,) in db.execute(
                "SELECT msg_id_dest FROM post_estado WHERE msg_id_dest IN (991001, 991002)"))
            curto = db.execute("SELECT url FROM short_links WHERE code='velho1'").fetchone()
        return posts, curto, _linha(FONTE + "V")
    (posts, curto, link), _rede = _sem_rede(fluxo)
    r.check(posts == [991002], "02.post_estado_de_31_dias_sai", str(posts))
    r.check(curto is not None and curto[0] == NOSSO, "02.short_links_fica", str(curto))
    r.check(link is not None, "02.link_convertido_fica", str(link))


# Inventário FECHADO dos pontos que gravam no cache de links — cada um
# grava o que é do dono. Ponto novo, ou que muda o que grava, deixa este
# teste vermelho: entra aqui só com o motivo escrito.
#   (arquivo, função, o que grava): quantas vezes
_GRAVACOES = {
    # Amazon: só o short oficial com a nossa tag (afiliacao_vigente)
    ("plataformas/amazon.py", "_encurtar_identidade", "guardado"): 1,
    ("plataformas/amazon.py", "_encurtar_identidade", "resultado"): 2,
    ("plataformas/amazon.py", "afilia", "guardado"): 1,
    # Magalu: a longa com o nosso slug, depois das guardas de vazamento
    ("plataformas/magalu.py", "afilia", "afiliada"): 1,
    # Mercado Livre: o que o createLink devolveu, sob a URL recebida e sob o
    # destino; o nosso /sec/; o reparo da canônica de uma entrada que já era
    # nossa; o reuso pelo destino (a conversão da API para o MESMO alvo),
    # gravado sob o link novo
    ("plataformas/mercadolivre/afiliacao.py", "afilia", "afiliacao"): 2,
    ("plataformas/mercadolivre/afiliacao.py", "afilia", "afiliacao_sec"): 1,
    ("plataformas/mercadolivre/afiliacao.py", "_reparar", "reparada"): 1,
    ("plataformas/mercadolivre/afiliacao.py", "_por_destino", "reusada"): 1,
    # Shopee: link fixo do dono (carteira/carrinho, 2x), o da API (na
    # origem e no destino) e o reuso por destino de link feito pela API
    ("plataformas/shopee/afiliacao.py", "afilia", "resultado"): 4,
    ("plataformas/shopee/afiliacao.py", "afilia", "fixo"): 1,
}
_MEDIADOR = "utils/cache_links.py"


def _chamadas(nome_funcao):
    """(arquivo, função que chama, args) de cada chamada a `nome_funcao`
    no código de produção (fora de tests/ e testes_ml/)."""
    import ast
    import pathlib
    raiz = pathlib.Path(__file__).resolve().parent.parent
    achadas = []
    for arq in sorted(raiz.rglob("*.py")):
        rel = arq.relative_to(raiz).as_posix()
        if rel.startswith(("tests/", "testes_ml/", ".")) or "/." in rel:
            continue
        arvore = ast.parse(arq.read_text(encoding="utf-8"))
        pais = {f: no for no in ast.walk(arvore) for f in ast.iter_child_nodes(no)}
        for no in ast.walk(arvore):
            if not isinstance(no, ast.Call):
                continue
            alvo = getattr(no.func, "id", None) or getattr(no.func, "attr", None)
            if alvo != nome_funcao:
                continue
            dono = no
            while dono in pais and not isinstance(dono, (ast.FunctionDef, ast.AsyncFunctionDef)):
                dono = pais[dono]
            achadas.append((rel, getattr(dono, "name", "<modulo>"),
                            [ast.unparse(a) for a in no.args]))
    return achadas


def test_03_inventario_fechado_de_gravacao(r):
    from collections import Counter
    chamadas = _chamadas("registrar_link")
    fora = [c for c in chamadas if c[0] != _MEDIADOR]
    achado = Counter((arq, fn, args[1] if len(args) > 1 else "?") for arq, fn, args in fora)
    r.check(achado == Counter(_GRAVACOES), "03.inventario_exato",
            f"a mais: {dict(achado - Counter(_GRAVACOES))} | "
            f"a menos: {dict(Counter(_GRAVACOES) - achado)}")
    # Nunca "o link como chegou": o que se grava não é a própria entrada.
    iguais = [c for c in fora if len(c[2]) > 1 and c[2][0] == c[2][1]]
    r.check(iguais == [], "03.nunca_grava_a_entrada_como_conversao", str(iguais))
    # Ninguém grava por fora do mediador (banco ou memória direto).
    for baixo in ("db_set_link", "_set_final"):
        donos = sorted({arq for arq, _fn, _a in _chamadas(baixo)})
        r.check(donos == [_MEDIADOR], f"03.{baixo}_so_pelo_mediador", str(donos))


def test_04_flapremios_sai_igual_e_nao_e_guardado(r):
    pedidos = []
    real = shp.registrar_link

    def espia(url, afiliacao, plataforma):
        pedidos.append((url, afiliacao))
        return real(url, afiliacao, plataforma)

    async def fluxo():
        shp.registrar_link = espia
        try:
            saida = await shp.afilia(FLA, None)
        finally:
            shp.registrar_link = real
        _limpar_memoria()
        return saida, _linha(FLA), consultar_link(FLA)
    (saida, linha, servido), rede = _sem_rede(fluxo)
    r.check(saida == FLA, "04.sai_como_chegou", str(saida))
    r.check(rede.chamadas_api == [] and rede.chamadas_exp == [], "04.zero_rede",
            f"{rede.chamadas_api} {rede.chamadas_exp}")
    r.check(pedidos == [], "04.shopee_nao_pede_para_gravar", str(pedidos))
    r.check(linha is None and servido is None, "04.nada_no_banco", f"{linha} {servido}")


def test_05_leitura_marca_ultimo_uso(r):
    async def fluxo():
        _gravar(FONTE + "U", 400)
        antes = _linha(FONTE + "U")
        _limpar_memoria()
        consultar_link(FONTE + "U")
        return antes, _linha(FONTE + "U")
    (antes, depois), _rede = _sem_rede(fluxo)
    agora = time.time()
    r.check(antes is not None and antes[3] < agora - 399 * DIA, "05.gravado_com_400_dias",
            str(antes))
    r.check(depois is not None and depois[3] > agora - 60, "05.leitura_renova_o_ultimo_uso",
            str(depois))


def test_06_normalizador_serve_o_antigo_sem_rede(r):
    async def fluxo():
        _gravar(FONTE + "N", 400)
        db_limpar()
        _limpar_memoria()
        return await normalizacao_links._normalizar_um(FONTE + "N", None)
    (orig, conv, ident), rede = _sem_rede(fluxo)
    r.check(getattr(conv, "publicada", None) == NOSSO and ident == "shopee",
            "06.servido_do_banco", f"{conv} {ident}")
    r.check(rede.chamadas_api == [] and rede.chamadas_exp == [], "06.zero_rede",
            f"{rede.chamadas_api} {rede.chamadas_exp}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "LINKS CONVERTIDOS · sem prazo, só convertidos"))
