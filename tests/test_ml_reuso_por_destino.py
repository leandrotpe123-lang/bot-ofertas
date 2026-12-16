"""
MERCADO LIVRE — a conversão é guardada e reaproveitada pelo DESTINO
canônico, não só pelo link como chegou (como a Shopee e a Amazon).

CASO REAL (produção, 12–13/12/2026): o createLink foi chamado TRÊS vezes
para o mesmo destino, vindo por links diferentes, e devolveu as três vezes
o MESMO link — `🛒 ML afiliado | https://meli.la/1xRJ3jb` às 23:40:43,
03:00:13 e 22:28:20 (e meli.la/2rVaMub, 1RomiJW e 11MM58p, duas vezes
cada). O cache só guardava pela URL RECEBIDA: o mesmo destino por outro
link (outra vitrine, outro meli.la) ia de novo à API.

A chave é o `alvo` sanitizado — exatamente o que vai ao createLink e o que
fica como canônica. Variação e vendedor fazem parte dele: destino
diferente nunca reaproveita (o pior caso é o de antes: a API).

  01  CASO REAL: três links diferentes para o mesmo destino → UM createLink;
      as três saídas são a mesma Afiliacao (publicada da API, canônica =
      alvo); o banco guarda a conversão sob o destino
  02  telemetria e marca de afiliado alheio no destino descoberto não mudam
      a chave: o alvo sanitizado é o mesmo → reaproveita; a API recebeu o
      alvo limpo
  03  destino diferente NUNCA reaproveita: outra variação (searchVariation),
      outro item, catálogo × item, outra listagem → um createLink cada,
      publicadas distintas
  04  sem credencial (sessão expirada ou ausente): o destino já convertido
      por outro link é reaproveitado sem tocar a sessão nem a API; destino
      nunca convertido → AUSENTE, como antes
  05  reinício do processo (memória vazia): o reaproveitamento vem do banco
  06  o link novo servido pelo destino fica gravado sob ele mesmo: a
      passagem seguinte desse link nem resolve o destino
  07  entrada sob a chave do destino que NÃO é reaproveitada (vai à API):
      canônica de outro destino; publicada que não é link curto da API
      (o nosso /sec/, a própria URL do produto); formato antigo (string)
  08  log de observabilidade: `🛒 ML reaproveitado pelo destino`
  09  a consulta pelo destino que falha (exceção) não derruba a afiliação:
      segue para a API, como antes, e `afilia` não levanta

    python tests/test_ml_reuso_por_destino.py
"""
import asyncio
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _harness_e5 as harness                                   # noqa: E402

harness.preparar()

import cache_urls                                               # noqa: E402
import globals as g                                             # noqa: E402
import plataformas                                              # noqa: E402
from database import _init_db                                   # noqa: E402
from database_conexao import _db                                # noqa: E402
from plataformas.contrato import AUSENTE, Afiliacao              # noqa: E402
from plataformas.mercadolivre import afiliacao as ml            # noqa: E402
from plataformas.mercadolivre import afiliado as ml_afiliado    # noqa: E402
from plataformas.mercadolivre import cliente as ml_cliente      # noqa: E402
from plataformas.mercadolivre import links as ml_links          # noqa: E402
from plataformas.mercadolivre import sessao as ml_sessao        # noqa: E402
from utils.cache_links import registrar_link                    # noqa: E402
from utils.urls import _cache_key                               # noqa: E402

plataformas.inicializar()
_init_db()

_SEQ = iter(range(1, 10 ** 6))


def _n():
    return next(_SEQ)


def _produto(n, query=""):
    return f"https://www.mercadolivre.com.br/produto-{n}/p/MLB{6100000000 + n}{query}"


def _meli(rotulo):
    return f"https://meli.la/Fonte{rotulo}"


def _vitrine(rotulo):
    return f"https://www.mercadolivre.com.br/social/fonte{rotulo}?ref=R{rotulo}"


class _Troca:
    """Troca atributos e devolve no fim (monkeypatch da casa, sem pytest)."""
    def __init__(self, *trocas):
        self.trocas, self.antes = trocas, []

    def __enter__(self):
        for alvo, nome, valor in self.trocas:
            self.antes.append((alvo, nome, getattr(alvo, nome)))
            setattr(alvo, nome, valor)
        return self

    def __exit__(self, *exc):
        for alvo, nome, valor in reversed(self.antes):
            setattr(alvo, nome, valor)
        return False


class _Captura(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.linhas = []

    def emit(self, record):
        self.linhas.append(record.getMessage())

    def __enter__(self):
        logging.getLogger("NORMAL").addHandler(self)
        return self

    def __exit__(self, *exc):
        logging.getLogger("NORMAL").removeHandler(self)
        return False


class _Mundo:
    """A rede do ML para `afilia`: link recebido → destino descoberto (o
    `_resolver_alvo` de verdade expande o meli.la e lê a vitrine; aqui o
    mapa diz aonde cada link leva) e o createLink, que devolve o MESMO
    meli.la para o mesmo alvo — como a produção mostrou (1xRJ3jb 3x)."""

    def __init__(self, sessao_ok=True, expirada=False):
        self.destinos = {}
        self.resolvidos = []
        self.enviados = []
        self.sessao_tocada = []
        self.sessao_ok = sessao_ok
        self.expirada = expirada

    async def _resolver_alvo(self, url, sessao_http):
        self.resolvidos.append(url)
        return self.destinos.get(url)

    async def _criar_link(self, alvo, credencial, geracao=0, sessao_http=None):
        self.enviados.append(alvo)
        codigo = abs(hash(alvo)) % 10 ** 7
        return ml_cliente.LinkAfiliado(
            publicada=f"https://meli.la/N{codigo}",
            canonica="https://www.mercadolivre.com.br/social/nosso?ref=x",
            tag="nosso")

    def _disponivel(self):
        self.sessao_tocada.append("disponivel")
        return self.sessao_ok

    def _carregar(self):
        self.sessao_tocada.append("carregar")
        return ml_sessao.Credencial(cookie="c", csrf="x")

    def trocas(self):
        return _Troca((ml, "_resolver_alvo", self._resolver_alvo),
                      (ml_cliente, "criar_link", self._criar_link),
                      (ml_afiliado, "configurado", lambda: True),
                      (ml_sessao, "disponivel", self._disponivel),
                      (ml_sessao, "expirada", lambda: self.expirada),
                      (ml_sessao, "carregar", self._carregar),
                      (ml_sessao, "geracao", lambda: 0))

    def afilia(self, url):
        async def principal():
            g._init_globals()
            return await ml.afilia(url, None)
        with self.trocas():
            return asyncio.run(principal())


def _limpar_memoria():
    with cache_urls._cache_lock:
        cache_urls._final_cache.clear()
        cache_urls._raw_cache.clear()


def _linha(url):
    with _db() as db:
        return db.execute(
            "SELECT url_conv, url_canon, plat FROM links_cache WHERE url_orig=?",
            (_cache_key(url),)).fetchone()


def _resumo(res):
    if res is AUSENTE:
        return "AUSENTE"
    if isinstance(res, Afiliacao):
        return (res.publicada, res.canonica)
    return repr(res)


# ══════════════════════════════════════════════════════════════════
def test_01_caso_real_mesmo_destino_links_diferentes(r):
    n = _n()
    destino = _produto(n)
    m = _Mundo()
    recebidos = [_meli(f"{n}a"), _meli(f"{n}b"), _vitrine(f"{n}c")]
    for u in recebidos:
        m.destinos[u] = destino
    saidas = [m.afilia(u) for u in recebidos]
    r.check(m.enviados == [destino], "01.um_so_createlink", m.enviados)
    r.check(all(isinstance(s, Afiliacao) for s in saidas), "01.tres_convertidos",
            [_resumo(s) for s in saidas])
    r.check(len({_resumo(s) for s in saidas}) == 1, "01.mesma_afiliacao",
            [_resumo(s) for s in saidas])
    primeira = saidas[0]
    r.check(primeira.publicada.startswith("https://meli.la/N")
            and primeira.canonica == destino, "01.publicada_da_api_canonica_alvo",
            _resumo(primeira))
    r.check(_linha(destino) == (primeira.publicada, destino, "mercadolivre"),
            "01.banco_guarda_sob_o_destino", _linha(destino))
    for u in recebidos:
        r.check(_linha(u) == (primeira.publicada, destino, "mercadolivre"),
                f"01.banco_guarda_sob_o_recebido.{u[-2:]}", _linha(u))


def test_02_telemetria_e_afiliado_alheio_nao_mudam_a_chave(r):
    n = _n()
    limpo = _produto(n, "?searchVariation=900")
    sujo = _produto(n, f"?searchVariation=900&tracking_id=t{n}&polycard_client=affiliates"
                       f"&matt_word=outroafiliado&matt_tool=1234&sid=x")
    m = _Mundo()
    m.destinos[_meli(f"{n}a")] = sujo
    m.destinos[_meli(f"{n}b")] = limpo
    a = m.afilia(_meli(f"{n}a"))
    b = m.afilia(_meli(f"{n}b"))
    r.check(m.enviados == [ml_links.sanitizar(sujo)], "02.um_createlink_com_alvo_limpo",
            m.enviados)
    r.check(ml_links.sanitizar(sujo) == limpo, "02.sanitizado_igual_ao_limpo",
            ml_links.sanitizar(sujo))
    r.check(_resumo(a) == _resumo(b) and isinstance(b, Afiliacao), "02.reaproveitado",
            (_resumo(a), _resumo(b)))
    r.check(not ml_links.tem_identidade_externa(b.canonica), "02.canonica_sem_afiliado_alheio",
            b.canonica)


def test_03_destino_diferente_nunca_reaproveita(r):
    n = _n()
    base = _produto(n)
    destinos = [
        base,
        _produto(n, "?searchVariation=111"),                    # outra variação
        _produto(n, "?searchVariation=222"),                    # outra variação
        f"https://produto.mercadolivre.com.br/MLB-{7100000000 + n}-produto-_JM",  # item
        f"https://produto.mercadolivre.com.br/MLB-{7200000000 + n}-produto-_JM",  # outro item
        f"https://lista.mercadolivre.com.br/_Container_c{n}?coupon_campaign_id=1{n}",
        f"https://lista.mercadolivre.com.br/_Container_c{n}?coupon_campaign_id=2{n}",
    ]
    m = _Mundo()
    saidas = []
    for i, d in enumerate(destinos):
        u = _meli(f"{n}x{i}")
        m.destinos[u] = d
        saidas.append(m.afilia(u))
    r.check(m.enviados == destinos, "03.um_createlink_por_destino", m.enviados)
    publicadas = [s.publicada for s in saidas if isinstance(s, Afiliacao)]
    r.check(len(publicadas) == len(destinos) and len(set(publicadas)) == len(destinos),
            "03.publicadas_distintas", publicadas)
    r.check([s.canonica for s in saidas] == destinos, "03.canonica_e_o_proprio_destino",
            [s.canonica for s in saidas])


def test_04_sem_credencial_reaproveita_o_ja_convertido(r):
    n = _n()
    destino = _produto(n)
    novo = _produto(n, "?searchVariation=5")
    m = _Mundo()
    m.destinos[_meli(f"{n}a")] = destino
    convertido = m.afilia(_meli(f"{n}a"))
    for expirada, rotulo in ((True, "expirada"), (False, "ausente")):
        m2 = _Mundo(sessao_ok=False, expirada=expirada)
        m2.destinos[_meli(f"{n}b{rotulo}")] = destino
        m2.destinos[_meli(f"{n}c{rotulo}")] = novo
        b = m2.afilia(_meli(f"{n}b{rotulo}"))
        r.check(_resumo(b) == _resumo(convertido), f"04.{rotulo}.reaproveita_sem_api",
                (_resumo(b), _resumo(convertido)))
        r.check(m2.enviados == [], f"04.{rotulo}.nenhum_createlink", m2.enviados)
        r.check(m2.sessao_tocada == [], f"04.{rotulo}.sessao_intocada", m2.sessao_tocada)
        c = m2.afilia(_meli(f"{n}c{rotulo}"))
        r.check(c is AUSENTE and m2.enviados == [], f"04.{rotulo}.nunca_convertido_ausente",
                (_resumo(c), m2.enviados))


def test_05_reinicio_vem_do_banco(r):
    n = _n()
    destino = _produto(n)
    m = _Mundo()
    m.destinos[_meli(f"{n}a")] = destino
    m.destinos[_meli(f"{n}b")] = destino
    a = m.afilia(_meli(f"{n}a"))
    _limpar_memoria()
    b = m.afilia(_meli(f"{n}b"))
    r.check(m.enviados == [destino], "05.um_createlink", m.enviados)
    r.check(_resumo(a) == _resumo(b), "05.mesma_afiliacao_depois_do_reinicio",
            (_resumo(a), _resumo(b)))


def test_06_link_novo_fica_gravado_sob_ele_mesmo(r):
    n = _n()
    destino = _produto(n)
    m = _Mundo()
    m.destinos[_meli(f"{n}a")] = destino
    m.destinos[_meli(f"{n}b")] = destino
    m.afilia(_meli(f"{n}a"))
    m.afilia(_meli(f"{n}b"))
    antes = list(m.resolvidos)
    _limpar_memoria()
    c = m.afilia(_meli(f"{n}b"))
    r.check(m.resolvidos == antes, "06.nem_resolve_o_destino", m.resolvidos[len(antes):])
    r.check(isinstance(c, Afiliacao) and c.canonica == destino and m.enviados == [destino],
            "06.servido_pelo_recebido", (_resumo(c), m.enviados))


def test_07_entrada_que_nao_serve_vai_a_api(r):
    casos = {
        "canonica_de_outro_destino": lambda d: Afiliacao(
            "https://meli.la/OUTRO1", _produto(999999, "?searchVariation=1")),
        "publicada_sec_proprio": lambda d: Afiliacao(
            "https://www.mercadolivre.com/sec/NOSSO1", d),
        "publicada_e_o_proprio_destino": lambda d: Afiliacao(d, d),
        "formato_antigo_string": lambda d: "https://meli.la/ANTIGO1",
    }
    for nome, entrada in casos.items():
        n = _n()
        destino = _produto(n)
        registrar_link(destino, entrada(destino), "mercadolivre")
        m = _Mundo()
        m.destinos[_meli(f"{n}a")] = destino
        res = m.afilia(_meli(f"{n}a"))
        r.check(m.enviados == [destino], f"07.{nome}.vai_a_api", m.enviados)
        r.check(isinstance(res, Afiliacao) and res.publicada.startswith("https://meli.la/N")
                and res.canonica == destino, f"07.{nome}.sai_a_conversao_nova", _resumo(res))
        r.check(_linha(destino)[:2] == (res.publicada, destino),
                f"07.{nome}.destino_passa_a_guardar_a_nova", _linha(destino))


def test_08_log_do_reaproveitamento(r):
    n = _n()
    destino = _produto(n)
    m = _Mundo()
    m.destinos[_meli(f"{n}a")] = destino
    m.destinos[_meli(f"{n}b")] = destino
    with _Captura() as cap:
        a = m.afilia(_meli(f"{n}a"))
        m.afilia(_meli(f"{n}b"))
    reus = [l for l in cap.linhas if "ML reaproveitado pelo destino" in l]
    afil = [l for l in cap.linhas if "ML afiliado" in l]
    r.check(len(reus) == 1 and a.publicada in reus[0], "08.uma_linha_de_reuso", cap.linhas)
    r.check(len(afil) == 1, "08.uma_linha_de_createlink", afil)


def test_09_consulta_pelo_destino_que_falha_segue_para_a_api(r):
    n = _n()
    destino = _produto(n)
    m = _Mundo()
    m.destinos[_meli(f"{n}a")] = destino
    original = ml.consultar_link

    def consultar(url):
        if url == destino:
            raise RuntimeError("banco fora")
        return original(url)
    try:
        with _Troca((ml, "consultar_link", consultar)):
            res = m.afilia(_meli(f"{n}a"))
        erro = None
    except Exception as e:                              # noqa: BLE001
        res, erro = None, e
    r.check(erro is None, "09.afilia_nao_levanta", repr(erro))
    r.check(isinstance(res, Afiliacao) and res.canonica == destino and m.enviados == [destino],
            "09.segue_para_a_api", (_resumo(res) if res is not None else None, m.enviados))

if __name__ == "__main__":
    sys.exit(harness.rodar(globals(), "MERCADO LIVRE · REUSO PELO DESTINO CANÔNICO"))
