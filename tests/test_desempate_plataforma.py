"""
DESEMPATE DA PLATAFORMA — no empate, vence a plataforma do PRIMEIRO link.

Caso real (logs da Railway, 11/12/2026 22:59 UTC): a Promotom mandou, no
mesmo modelo — 1 link meli.la (Mercado Livre) e depois 1 link s.shopee —,
as mensagens 117443, 117445, 117446 e 117447. A 117443 saiu
plat=MERCADOLIVRE; as outras três saíram SHOPEE → `shopee|cupb|p:30`, e os
posts 46721, 46726 e 46730 não casaram com o post do Mercado Livre.

Causa: `plat_dom = max(set(plats), key=plats.count)`. Com uma ocorrência
de cada, o empate era decidido pela ordem de iteração do `set` de str, que
depende do PYTHONHASHSEED — muda a cada processo (cada deploy/restart).
Correção: `max(plats, key=plats.count)` — `plats` vem na ordem dos links
do texto (links_de → particionar_links → gather, que preserva a ordem), e
o `max` devolve o PRIMEIRO dos empatados.

  01  normalizar() real (afiliação simulada, sem rede) do modelo da 117445:
      ML primeiro → mercadolivre; Shopee primeiro → shopee; maioria vence
  02  determinístico: o mesmo normalizar() em subprocessos com
      PYTHONHASHSEED diferentes dá sempre mercadolivre

    python tests/test_desempate_plataforma.py
"""
import asyncio
import os
import subprocess
import sys
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import preparar, rodar, RAIZ  # noqa: E402

preparar()

try:
    import yarl  # noqa: F401
except ImportError:
    _yarl = types.ModuleType("yarl")

    class _URL(str):
        def __new__(cls, valor="", **_kw):
            return str.__new__(cls, valor)
    _yarl.URL = _URL
    sys.modules["yarl"] = _yarl

import plataformas                                              # noqa: E402
from pipeline import normalizacao                               # noqa: E402
from pipeline.ingestao import MensagemBruta, links_de           # noqa: E402

plataformas.inicializar()

PROMOTOM = "-1001825680721"
ML, SHP = "https://meli.la/1M4yad2", "https://s.shopee.com.br/6fjYWOYxbE"
SHP2 = "https://s.shopee.com.br/7xYzAbCdEf"
# A afiliação (rede) simulada: a URL longa e a plataforma de cada link.
AFILIADO = {
    ML: ("https://www.mercadolivre.com.br/social/promotom?forceInApp=true",
         "mercadolivre"),
    SHP: ("https://shopee.com.br/m/frete-gratis?mmp_pid=an_1", "shopee"),
    SHP2: ("https://shopee.com.br/m/cupom-de-desconto?mmp_pid=an_1", "shopee"),
}


def texto_117445(primeiro=ML, segundo=SHP):
    """O modelo da 117443–117447 (trecho registrado no log)."""
    rot = {ML: "•30% OFF Mercado Livre", SHP: "•Frete Grátis Shopee",
           SHP2: "•Cupons Shopee"}
    return ("Próximos Cupons, resgate agora e use meia-noite\n\n"
            f"{rot[primeiro]}\n{primeiro}\n\n{rot[segundo]}\n{segundo}")


async def _resolver(converter, msg_id=0, texto=""):
    mapa, plats = {}, []
    for u in converter:
        if u in AFILIADO:
            mapa[u] = AFILIADO[u][0]
            plats.append(AFILIADO[u][1])
    return mapa, dict(mapa), plats


def normalizar(texto, msg_id=117445):
    real = normalizacao.resolver_e_afiliar
    normalizacao.resolver_e_afiliar = _resolver
    try:
        bruta = MensagemBruta(msg_id=msg_id, chat=PROMOTOM, texto=texto,
                              links=links_de(texto), tem_midia=False,
                              media_obj=None, code_entities=[])
        return asyncio.run(normalizacao.normalizar(bruta))
    finally:
        normalizacao.resolver_e_afiliar = real


def test_01_primeiro_link_desempata_maioria_vence(r):
    n = normalizar(texto_117445())
    r.check(n is not None and n.plat == "mercadolivre", "01.ml_primeiro",
            getattr(n, "plat", None))
    n = normalizar(texto_117445(SHP, ML))
    r.check(n is not None and n.plat == "shopee", "01.shopee_primeiro",
            getattr(n, "plat", None))
    tres = texto_117445() + "\n\n•Cupons Shopee\n" + SHP2
    n = normalizar(tres)
    r.check(n is not None and n.plat == "shopee", "01.maioria_vence",
            getattr(n, "plat", None))


def test_02_deterministico_entre_processos(r):
    """A ordem de um set de str muda com o PYTHONHASHSEED: o desempate não
    pode depender dela. Cada semente é um processo novo, como um deploy."""
    vistos = {}
    for semente in range(12):
        env = dict(os.environ, PYTHONHASHSEED=str(semente))
        p = subprocess.run([sys.executable, os.path.abspath(__file__), "--sonda"],
                           cwd=RAIZ, env=env, capture_output=True, text=True,
                           timeout=120)
        linha = [x for x in p.stdout.splitlines() if x.startswith("PLAT=")]
        vistos[semente] = linha[-1][5:] if p.returncode == 0 and linha else (
            f"erro rc={p.returncode} {p.stderr[-200:]}")
    r.check(set(vistos.values()) == {"mercadolivre"}, "02.sempre_mercadolivre",
            str(vistos))


if __name__ == "__main__":
    if sys.argv[1:] == ["--sonda"]:
        n = normalizar(texto_117445())
        print(f"PLAT={getattr(n, 'plat', None)}")
        sys.exit(0)
    sys.exit(rodar(globals(), "DESEMPATE DA PLATAFORMA · o primeiro link decide o empate"))
