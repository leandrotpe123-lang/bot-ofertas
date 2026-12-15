"""
CAMINHOS DO _pipeline — a ordem das camadas, o que cada descarte para e o
log de cada um, para mensagem NOVA e para EDIÇÃO.

De onde veio: a matriz dos caminhos vivia em tests/test_eventos_entrada.py
(F01/R01), que conferia o funil pelos eventos da proveniência. A
proveniência saiu do worker; a medição diferencial por mutação mostrou
que só aquela matriz via, por exemplo, a deduplicação passar a rodar na
EDIÇÃO e não na mensagem nova (`if not is_edit:` invertido). A régua
agora é direta: as camadas são trocadas por falsas que registram cada
chamada, e o log do funil é gravado.

Pelo caminho REAL de pipeline.orchestrator_pipeline._pipeline; só as
camadas (ingestão, normalização, enriquecimento, portão de fontes, portão
da curadoria, deduplicação, montagem, publicação) e o log são falsos.

  01  cada caminho de descarte para no ponto certo, com o log de sempre
      (ERRO_INGESTAO, ORIGEM_APAGADA, JA_PROCESSADO, ORIGEM_JA_PUBLICADA,
      ERRO_NORMALIZAR, NORMALIZACAO_VAZIA, FONTES, CURADORIA, DEDUP,
      ERRO_DEDUP, ERRO_MONTAR) e a CONCLUSAO chega a enviar com
      is_edit=False; o portão de fontes vem ANTES da curadoria e da
      deduplicação; fonte SÓ IMAGEM pula a deduplicação e vai à publicação
  02  EDIÇÃO: sem idempotência, sem origem-já-publicada, sem deduplicação;
      enriquecer_edicao; o portão de fontes vale; chega a enviar com
      is_edit=True
  03  NORMALIZACAO_VAZIA com pedido transitório agenda a próxima nova
      passagem da série; sem pedido, conclui a série (pipeline.reinjecao);
      erro na normalização, nenhum dos dois
  04  a reinjeção da curadoria (prova no banco) pula a idempotência

    python tests/test_pipeline_caminhos.py
"""
from __future__ import annotations

import asyncio
import os
import sys
import types as _pytypes

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import preparar, rodar  # noqa: E402

preparar()

import globals as g                                              # noqa: E402
import transitorio                                               # noqa: E402
from pipeline import orchestrator_pipeline as op                 # noqa: E402

g._init_globals()

CHAT = "-1001825680721"
LINKS = ["https://amzn.to/a1", "https://amzn.to/b2"]


class _Bruta:
    def __init__(self, chat, mid):
        self.chat, self.mid, self.links, self.texto = chat, mid, list(LINKS), "texto da fonte"


class _Norm:
    def __init__(self, chat, mid):
        self.chat, self.mid = chat, mid


class _Enr(str):
    """Enriquecimento falso: compara como o texto de sempre e traz as
    âncoras que o portão de fontes lê."""
    ofertas = ("shopee|cup|CAMINHO",)


class Camadas:
    """Cada chamada fica registrada; `caminho` escolhe onde o funil para."""

    def __init__(self, caminho, *, reinjecao_curadoria=False, pedido=None):
        self.caminho, self.chamadas = caminho, []
        self.reinjecao_curadoria, self.pedido = reinjecao_curadoria, pedido

    async def ingerir(self, ev):
        self.chamadas.append(("ingerir", ev.message.id))
        if self.caminho == "ERRO_INGESTAO":
            raise ValueError("ingestão quebrou")
        return _Bruta(str(ev.chat_id), ev.message.id)

    def apagada(self, chat, mid):
        self.chamadas.append(("apagada", chat, mid))
        return self.caminho == "ORIGEM_APAGADA"

    def reinjecao(self, ev):
        self.chamadas.append(("curadoria.reinjecao", ev.message.id))
        return self.reinjecao_curadoria

    async def checar_e_marcar(self, chave):
        self.chamadas.append(("checar_e_marcar", chave))
        return self.caminho == "JA_PROCESSADO"

    def destino_vivo(self, chat, mid):
        self.chamadas.append(("destino_vivo", chat, mid))
        return 4242 if self.caminho == "ORIGEM_JA_PUBLICADA" else None

    async def normalizar(self, bruta):
        self.chamadas.append(("normalizar", bruta.mid))
        if self.caminho == "ERRO_NORMALIZAR":
            raise ValueError("normalização quebrou")
        if self.pedido:                   # um link (ou todos) não converteu por motivo transitório
            transitorio.pedir(self.pedido)
        if self.caminho == "NORMALIZACAO_VAZIA":
            return None
        return _Norm(bruta.chat, bruta.mid)

    def enriquecer(self, norm):
        self.chamadas.append(("enriquecer", norm.mid))
        return _Enr(f"ENR:{norm.mid}")

    def enriquecer_edicao(self, norm):
        self.chamadas.append(("enriquecer_edicao", norm.mid))
        return _Enr(f"ENR_EDICAO:{norm.mid}")

    def fontes_portao(self, norm, ofertas, msg_id):
        self.chamadas.append(("fontes.portao", norm.mid, tuple(ofertas), msg_id))
        return self.caminho != "FONTES"

    def so_imagem(self, chat):
        self.chamadas.append(("fontes.so_imagem", chat))
        return self.caminho == "SO_IMAGEM"

    def portao(self, norm, enr, is_edit, mensagem, texto, via):
        self.chamadas.append(("portao", enr, is_edit, texto, via))
        return self.caminho != "CURADORIA"

    async def deve_enviar(self, enr):
        self.chamadas.append(("deve_enviar", enr))
        if self.caminho == "ERRO_DEDUP":
            raise ValueError("dedup quebrou")
        return self.caminho != "DEDUP"

    async def montar(self, norm):
        self.chamadas.append(("montar", norm.mid))
        if self.caminho == "ERRO_MONTAR":
            raise ValueError("montagem quebrou")
        return f"MONTADA:{norm.mid}"

    async def enviar(self, montada, norm=None, enr=None, is_edit=False):
        self.chamadas.append(("enviar", montada, enr, is_edit))

    def agendar(self, chat, mid, motivo):
        self.chamadas.append(("reinjecao.agendar", chat, mid, motivo))

    def concluir(self, chat, mid):
        self.chamadas.append(("reinjecao.concluir", chat, mid))


class Log:
    def __init__(self):
        self.linhas = []

    def info(self, msg, *a, **k):
        self.linhas.append(("info", str(msg)))

    def warning(self, msg, *a, **k):
        self.linhas.append(("warning", str(msg)))

    def error(self, msg, *a, **k):
        self.linhas.append(("error", str(msg)))

    def debug(self, msg, *a, **k):
        self.linhas.append(("debug", str(msg)))


def executar(caminho, mid, *, is_edit=False, via=None, **kw):
    cam, log = Camadas(caminho, **kw), Log()
    nomes = ("ingerir", "origem_apagada", "checar_e_marcar", "destino_vivo_de_origem",
             "normalizar", "enriquecer", "enriquecer_edicao", "fontes", "curadoria",
             "deve_enviar_async", "montar", "enviar", "reinjecao", "log_sys")
    orig = {n: getattr(op, n) for n in nomes}
    op.ingerir = cam.ingerir
    op.origem_apagada = _pytypes.SimpleNamespace(apagada=cam.apagada)
    op.checar_e_marcar = cam.checar_e_marcar
    op.destino_vivo_de_origem = cam.destino_vivo
    op.normalizar = cam.normalizar
    op.enriquecer, op.enriquecer_edicao = cam.enriquecer, cam.enriquecer_edicao
    op.fontes = _pytypes.SimpleNamespace(portao=cam.fontes_portao, so_imagem=cam.so_imagem)
    op.curadoria = _pytypes.SimpleNamespace(portao=cam.portao, reinjecao=cam.reinjecao)
    op.deve_enviar_async, op.montar, op.enviar = cam.deve_enviar, cam.montar, cam.enviar
    op.reinjecao = _pytypes.SimpleNamespace(agendar=cam.agendar, concluir=cam.concluir)
    op.log_sys = log
    buf, w = set(g._buf), g._w_ativos
    g._buf.clear()
    g._w_ativos = 0
    msg = _pytypes.SimpleNamespace(id=mid)
    evento = _pytypes.SimpleNamespace(chat_id=int(CHAT), message=msg)
    if via is not None:
        evento.via = via
    try:
        asyncio.run(op._pipeline(evento, is_edit))
    finally:
        for n, v in orig.items():
            setattr(op, n, v)
        g._buf.update(buf)
        g._w_ativos = w
    return cam.chamadas, log.linhas


def _descarte(mid, motivo, chat=CHAT):
    return ("info", f"🧭 TL | id={mid} chat={chat} | DESCARTE | motivo={motivo}")


def _entrou(mid, edit=False):
    return ("info", f"{'✏️' if edit else '📩'} @{CHAT} | id={mid} | q=0 w=0")


# A sequência da mensagem NOVA até cada ponto (o prefixo comum).
def _novo_ate(mid, ponto):
    seq = [("ingerir", mid), ("apagada", CHAT, mid), ("curadoria.reinjecao", mid),
           ("checar_e_marcar", f"{CHAT}:{mid}"), ("destino_vivo", CHAT, mid),
           ("normalizar", mid),
           # sem pedido transitório: a série de novas passagens acabou
           ("reinjecao.concluir", CHAT, mid),
           ("enriquecer", mid),
           ("fontes.portao", mid, _Enr.ofertas, mid),
           ("portao", f"ENR:{mid}", False, "texto da fonte", None),
           ("fontes.so_imagem", CHAT),
           ("deve_enviar", f"ENR:{mid}"), ("montar", mid),
           ("enviar", f"MONTADA:{mid}", f"ENR:{mid}", False)]
    if ponto == "so_imagem":            # SÓ IMAGEM: sem deduplicação
        return seq[:11] + seq[12:]
    fim = {"ingerir": 1, "apagada": 2, "checar_e_marcar": 4, "destino_vivo": 5,
           "normalizar": 6, "vazia": 7, "fontes": 9, "portao": 10, "deve_enviar": 12,
           "montar": 13, "enviar": 14}[ponto]
    return seq[:fim]


def test_01_caminhos_da_mensagem_nova(r):
    casos = {
        "ERRO_INGESTAO": ("ingerir", [("error", "❌ ingestao: ingestão quebrou")]),
        "ORIGEM_APAGADA": ("apagada", [None]),
        "JA_PROCESSADO": ("checar_e_marcar", [None]),
        "ORIGEM_JA_PUBLICADA": ("destino_vivo", [None]),
        "ERRO_NORMALIZAR": ("normalizar", ["entrou", ("error", "❌ normalizar: normalização quebrou")]),
        "NORMALIZACAO_VAZIA": ("vazia", ["entrou", None]),
        "FONTES": ("fontes", ["entrou"]),
        "CURADORIA": ("portao", ["entrou"]),
        "DEDUP": ("deve_enviar", ["entrou", None]),
        "ERRO_DEDUP": ("deve_enviar", ["entrou", ("error", "❌ deve_enviar: dedup quebrou")]),
        "ERRO_MONTAR": ("montar", ["entrou", ("error", "❌ montar: montagem quebrou")]),
        "CONCLUSAO": ("enviar", ["entrou"]),
        "SO_IMAGEM": ("so_imagem", ["entrou"]),
    }
    for i, (caminho, (ponto, log_esperado)) in enumerate(casos.items()):
        mid = 7000 + i
        chamadas, linhas = executar(caminho, mid)
        r.check(chamadas == _novo_ate(mid, ponto), f"01.{caminho}.para_no_ponto",
                f"{chamadas}")
        esperado = []
        for x in log_esperado:
            if x == "entrou":
                esperado.append(_entrou(mid))
            elif x is None:
                motivo = caminho + (" dest=4242" if caminho == "ORIGEM_JA_PUBLICADA" else "")
                esperado.append(_descarte(mid, motivo))
            else:
                esperado.append(x)
        r.check(linhas == esperado, f"01.{caminho}.log_de_sempre", f"{linhas}")


def test_02_edicao_sem_idempotencia_sem_dedup(r):
    for i, caminho in enumerate(("CONCLUSAO", "DEDUP", "ERRO_DEDUP", "JA_PROCESSADO",
                                 "ORIGEM_JA_PUBLICADA", "SO_IMAGEM", "FONTES")):
        mid = 7100 + i
        chamadas, linhas = executar(caminho, mid, is_edit=True)
        esperado = [("ingerir", mid), ("apagada", CHAT, mid), ("normalizar", mid),
                    ("reinjecao.concluir", CHAT, mid), ("enriquecer_edicao", mid),
                    ("fontes.portao", mid, _Enr.ofertas, mid),
                    ("portao", f"ENR_EDICAO:{mid}", True, "texto da fonte", None),
                    ("montar", mid), ("enviar", f"MONTADA:{mid}", f"ENR_EDICAO:{mid}", True)]
        if caminho == "FONTES":           # a edição barrada para no portão de fontes
            esperado = esperado[:6]
        r.check(chamadas == esperado, f"02.{caminho}.edicao_vai_a_publicacao", f"{chamadas}")
        r.check(linhas == [_entrou(mid, edit=True)], f"02.{caminho}.log", f"{linhas}")


def test_03_normalizacao_vazia_e_o_pedido_transitorio(r):
    chamadas, _ = executar("NORMALIZACAO_VAZIA", 7200, pedido="nao_visto")
    r.check(chamadas[-1] == ("reinjecao.agendar", CHAT, 7200, "nao_visto")
            and sum(c[0] == "reinjecao.agendar" for c in chamadas) == 1
            and not any(c[0] == "reinjecao.concluir" for c in chamadas),
            "03.com_pedido_agenda_uma", f"{chamadas}")
    chamadas, _ = executar("NORMALIZACAO_VAZIA", 7201)
    r.check(not any(c[0] == "reinjecao.agendar" for c in chamadas)
            and chamadas[-1] == ("reinjecao.concluir", CHAT, 7201), "03.sem_pedido_conclui",
            f"{chamadas}")
    chamadas, _ = executar("NORMALIZACAO_VAZIA", 7202, pedido="motivo_fora_da_lista")
    r.check(not any(c[0] == "reinjecao.agendar" for c in chamadas)
            and chamadas[-1] == ("reinjecao.concluir", CHAT, 7202),
            "03.motivo_fora_da_lista_conclui", f"{chamadas}")
    # a normalização quebrou: nem agenda nem conclui (não se sabe o motivo)
    chamadas, _ = executar("ERRO_NORMALIZAR", 7203, pedido="nao_visto")
    r.check(not any(c[0].startswith("reinjecao.") for c in chamadas),
            "03.erro_na_normalizacao_nada", f"{chamadas}")


def test_05_parte_dos_links_com_pedido_transitorio(r):
    """Produção 14/12/2026, Fada 19515: dois links, um converteu e a lista
    do ML não abria ainda (vitrine_sem_item). A mensagem SEGUE com o que
    converteu e ganha a nova passagem — que pode trazer a lista e editar o
    post. Sem pedido, a série acaba (concluir) e o resto não muda."""
    chamadas, _ = executar("CONCLUSAO", 7400, pedido="vitrine_sem_item")
    esperado = _novo_ate(7400, "enviar")
    esperado[esperado.index(("reinjecao.concluir", CHAT, 7400))] = (
        "reinjecao.agendar", CHAT, 7400, "vitrine_sem_item")
    r.check(chamadas == esperado, "05.segue_e_agenda_uma", f"{chamadas}")
    chamadas, _ = executar("CONCLUSAO", 7401, is_edit=True, pedido="vitrine_sem_item")
    r.check(chamadas.count(("reinjecao.agendar", CHAT, 7401, "vitrine_sem_item")) == 1
            and chamadas[-1][0] == "enviar", "05.edicao_tambem", f"{chamadas}")
    chamadas, _ = executar("CONCLUSAO", 7402)
    r.check(chamadas == _novo_ate(7402, "enviar"), "05.sem_pedido_nada_muda", f"{chamadas}")
    chamadas, _ = executar("CONCLUSAO", 7403, pedido="motivo_fora_da_lista")
    r.check(chamadas == _novo_ate(7403, "enviar"), "05.motivo_fora_da_lista_nada",
            f"{chamadas}")


def test_04_reinjecao_da_curadoria_pula_a_idempotencia(r):
    chamadas, _ = executar("JA_PROCESSADO", 7300, reinjecao_curadoria=True, via="CURADORIA")
    r.check(("checar_e_marcar", f"{CHAT}:7300") not in chamadas
            and chamadas[-1] == ("enviar", "MONTADA:7300", "ENR:7300", False),
            "04.nao_marca_e_publica", f"{chamadas}")
    r.check(("portao", "ENR:7300", False, "texto da fonte", "CURADORIA") in chamadas,
            "04.portao_recebe_a_via", f"{chamadas}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "PIPELINE · caminhos, ordem das camadas e log"))
