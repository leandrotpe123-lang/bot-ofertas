"""
REINJEÇÃO TRANSITÓRIA — a conversão de uma mensagem falhou por um motivo
que passa sozinho: novas passagens ESCALONADAS pelo ponto de entrada de
sempre, até converter (uma SÉRIE por mensagem).

POR QUE EXISTE (produção, 27–28/11/2026): a lista própria do Mercado
Livre não publicava enquanto o ML não refletia o que o bot acabou de
fazer, e a mensagem morria como NORMALIZACAO_VAZIA. Às 00:17:06 a
Promotom 116418 foi descartada com "não vistos na lista pública"; às
02:22 os mesmos itens seguiam fora da página 45 s depois da inclusão e
apareceram até 02:23:36 (COMPLETA 6/6). A espera dentro da passagem
(lista_propria) cobre o atraso curto; o longo precisa de outra passagem,
e ela só vinha se a fonte editasse a mensagem.

POR QUE É UMA SÉRIE (produção, 15/12/2026, Fada dos Cupons 19526 → post
47340): a Fada EDITA a mesma mensagem acrescentando um cupom e uma lista
recém-criada a cada edição. A lista do 5RMELI não abriu às 12:00:04 e abriu
às 12:00:07; a ÚNICA nova passagem da mensagem rodou às 12:01:05, com tudo
certo. Às 12:04:50 entrou o VALEPROMOS, lista nova que não abria —
"já foi reinjetada uma vez: não repete" — e o cupom ficou sem link. Lista
nova medida no mesmo dia: abriu em ≤ 3 s (19526) e ≤ 1 s (19530).

COMO — o mesmo caminho de pipeline.sucessao e pipeline.completude
(CLAUDE.md §3: nunca um segundo caminho de escrita):
  1. o pipeline pede (`agendar`) quando a conversão declarou motivo
     transitório (`transitorio`) — a mensagem terminou sem link convertido,
     ou com PARTE dos links (a que converteu segue agora; a nova passagem
     pode trazer o que faltou e editar o post) — e avisa (`concluir`)
     quando a passagem terminou SEM motivo transitório: a série acaba e a
     passagem agendada, se houver, é cancelada;
  2. depois da espera da vez (_ESPERAS_S), a mensagem é BUSCADA DE NOVO na
     fonte, por id — a versão atual (com as edições da fonte); se não existe
     mais, a série acaba;
  3. ela entra no `processar` como EventoRecuperado(via TRANSITORIA) e
     EDIÇÃO: a idempotência de mensagem nova já a marcou, e a trava de
     edição vale pela vida da oferta. Dali é a pipeline de sempre —
     família, decisão, publicação, com todas as travas: sem post da
     oferta, a decisão publica (SEM_ESTADO); com post, segue as regras de
     edição de quem não é líder. Se falhar de novo, ela mesma pede a
     próxima passagem da série.

A TENTATIVA EM VOO (revisão do !57): a tentativa é da série do agendamento
até ser ENTREGUE à lane — espera, busca na fonte e entrega. Durante todo
esse tempo:
  - `concluir` a cancela, também no meio da busca; se a biblioteca engolir o
    cancelamento, a tentativa vê, ao voltar da busca, que não é mais a da
    série, e não entrega nada;
  - `agendar` não abre outra (uma por vez) nem gasta tentativa.
Só na entrega ela deixa de ser a agendada — sem await até a lane: a
própria passagem reinjetada, se falhar de novo, pede a próxima.
A VERSÃO: a lane da origem processa na ordem de ADMISSÃO
(orchestrator_fila). Toda admissão registra a versão da mensagem
(`admitida`: edit_date, ou date). A busca que volta com uma versão MAIS
VELHA que uma já admitida — a edição natural chegou enquanto a busca
estava no ar — não é entregue: na lane, ela rodaria DEPOIS da mais nova e
o post voltaria para trás. A série segue (a próxima tentativa busca de
novo).

LIMITES:
  - uma passagem agendada por vez, por mensagem: a falha que chega com a
    passagem já agendada ou em voo (outra edição da fonte) não agenda outra
    nem gasta tentativa;
  - a série tem len(_ESPERAS_S) passagens e cabe na vida da oferta
    (vida_oferta.VIDA_OFERTA_S): esgotada, desiste — a edição natural da
    fonte continua valendo, e a que converter encerra a série;
  - a série da CONVERSÃO (motivos de transitorio.MOTIVOS) é a que `concluir`
    encerra. Outro pedido (a lista do Samuel que chegou antes do post,
    "so_imagem_lista", pipeline.publicacao) tem série própria, que só
    termina esgotada ou quando a passagem não pede mais: a passagem dela
    CONVERTE (concluir) e ainda não acha o post — se concluir a zerasse, ela
    se reagendaria para sempre;
  - por processo, nada em disco: um reinício esquece a série — a passagem
    natural seguinte (edição da fonte) continua valendo. Memória limitada
    (_MAX_LEMBRADAS séries; _MAX_VERSOES versões admitidas);
  - não instalado (testes, processo sem cliente) ou encerrando: nada;
  - como EDIÇÃO, a passagem não cruza o que é só de mensagem nova — a
    trava de flood de reativação (deduplicacao: a única recusa de lá) e
    a memória de cupom do enriquecimento —, igual à edição natural da
    fonte de uma mensagem nunca publicada. Publicar, editar ou ignorar
    segue com a publicação, pela identidade.

A tarefa nasce com contexto VAZIO: não herda a execução nem o pedido da
passagem que falhou — a reinjetada abre a própria execução no
`processar`, como a recuperada.

Dependências INJETADAS em `instalar` (cliente, fontes, ponto de entrada):
este módulo não importa o orquestrador.
"""
from __future__ import annotations

import asyncio
import contextvars
from collections import OrderedDict
from typing import Callable, Optional

import globals as g
import transitorio
from logger import log_sys
from pipeline.completude import EventoRecuperado
from pipeline.identidade import username_de

__all__ = ["VIA", "instalar", "agendar", "concluir", "em_curso", "admitida"]

VIA = "TRANSITORIA"

# Espera antes de CADA nova passagem da série: as passagens saem 15 s, 1 min,
# 3 min, 8 min, 18 min e 38 min depois da falha. A primeira logo: a lista nova
# do ML abriu em ≤ 3 s (Fada 19526, 15/12/2026) e ≤ 1 s (19530). As seguintes
# espaçando, para o atraso longo: o item da lista própria que apareceu até
# 95 s depois da inclusão (28/11 02:22) e o que ninguém mediu (o VALEPROMOS,
# que nunca foi tentado de novo). A última cabe na vida da oferta
# (vida_oferta.VIDA_OFERTA_S, 1 h) — depois dela o post não edita.
_ESPERAS_S = (15.0, 45.0, 120.0, 300.0, 600.0, 1200.0)

_MAX_LEMBRADAS = 2048
_MAX_VERSOES = 4096

# A série da conversão (transitorio.MOTIVOS) — a que `concluir` encerra.
_CONVERSAO = "conversao"

# O sono da série; os testes o trocam para controlar o tempo.
_dormir = asyncio.sleep


class _Serie:
    """As novas passagens de UMA mensagem: quantas já foram agendadas e a
    que está em voo — esperando, buscando na fonte ou entregando (None =
    nenhuma)."""
    __slots__ = ("tentativas", "tarefa", "desistiu")

    def __init__(self) -> None:
        self.tentativas = 0
        self.tarefa: Optional[asyncio.Task] = None
        self.desistiu = False


_estado: dict = {"cliente": None, "entidades": {}, "despachar": None}
_SERIES: "OrderedDict[tuple, _Serie]" = OrderedDict()   # (chat, msg, família) → série
_ADMITIDAS: "OrderedDict[tuple, float]" = OrderedDict()  # (chat, msg) → versão mais nova
_TAREFAS: set = set()


def instalar(cliente, fontes, despachar: Callable) -> None:
    """Uma vez por processo. `fontes`: as entidades monitoradas (ou um
    dict id → entidade); `despachar(evento, is_edit=)`: o ponto de
    entrada da pipeline."""
    if isinstance(fontes, dict):
        entidades = dict(fontes)
    else:
        from telethon.utils import get_peer_id
        entidades = {get_peer_id(e): e for e in fontes}
    _estado.update(cliente=cliente, entidades=entidades, despachar=despachar)


def _resetar_para_teste() -> None:
    for t in list(_TAREFAS):
        t.cancel()
    _TAREFAS.clear()
    _SERIES.clear()
    _ADMITIDAS.clear()
    _estado.update(cliente=None, entidades={}, despachar=None)


def _versao(mensagem) -> Optional[float]:
    """A versão da mensagem: a data da última edição, ou a da criação.
    None quando não há (o chamador não compara)."""
    try:
        quando = getattr(mensagem, "edit_date", None) or getattr(mensagem, "date", None)
        return quando.timestamp() if quando is not None else None
    except Exception:                                   # noqa: BLE001
        return None


def admitida(event) -> None:
    """A ADMISSÃO de um evento na lane da origem (orchestrator_fila, logo
    depois de criar a task — a lane processa nessa ordem): guarda a versão
    mais nova admitida da mensagem. Nunca levanta."""
    try:
        v = _versao(event.message)
        if v is None:
            return
        chave = (str(event.chat_id), int(event.message.id))
        if v > _ADMITIDAS.get(chave, float("-inf")):
            _ADMITIDAS[chave] = v
        _ADMITIDAS.move_to_end(chave)
        while len(_ADMITIDAS) > _MAX_VERSOES:
            _ADMITIDAS.popitem(last=False)
    except Exception:                                   # noqa: BLE001
        pass


def _mais_velha(chat: str, msg_id: int, mensagem) -> bool:
    """A versão buscada é mais velha que uma já admitida para a lane?"""
    v, vista = _versao(mensagem), _ADMITIDAS.get((str(chat), int(msg_id)))
    return v is not None and vista is not None and v < vista


def _familia(motivo: str) -> str:
    return _CONVERSAO if motivo in transitorio.MOTIVOS else str(motivo)


def _serie(chave: tuple) -> _Serie:
    """A série da chave (criada se não há), a mais recente por último."""
    serie = _SERIES.get(chave)
    if serie is None:
        serie = _SERIES[chave] = _Serie()
    _SERIES.move_to_end(chave)
    while len(_SERIES) > _MAX_LEMBRADAS:
        _SERIES.popitem(last=False)
    return serie


def _nome(chat: str) -> str:
    u = username_de(chat)
    return f"@{u}" if u else chat


def agendar(chat, msg_id: int, motivo: str) -> bool:
    """A passagem desta mensagem falhou por `motivo`: agenda a PRÓXIMA nova
    passagem da série. True = agendada; False = não (não instalado,
    encerrando, uma já agendada, ou a série esgotada)."""
    if _estado["cliente"] is None or g._encerrando:
        return False
    chave = (str(chat), int(msg_id), _familia(motivo))
    serie = _serie(chave)
    nome, total = _nome(chave[0]), len(_ESPERAS_S)
    if serie.tarefa is not None:
        log_sys.info(f"🔁 [REINJECAO] {nome} id={msg_id} — falhou de novo ({motivo}): "
                     f"a nova passagem {serie.tentativas}/{total} já está agendada")
        return False
    if serie.tentativas >= total:
        if not serie.desistiu:
            serie.desistiu = True
            log_sys.warning(f"🔁 [REINJECAO] {nome} id={msg_id} — falhou de novo ({motivo}) "
                            f"depois de {total} novas passagens: desiste")
        return False
    espera = _ESPERAS_S[serie.tentativas]
    serie.tentativas += 1
    tarefa = asyncio.get_running_loop().create_task(
        _reinjetar(chave, motivo, espera), context=contextvars.Context())
    serie.tarefa = tarefa
    _TAREFAS.add(tarefa)
    tarefa.add_done_callback(_TAREFAS.discard)
    log_sys.info(f"🔁 [REINJECAO] {nome} id={msg_id} — conversão transitória ({motivo}): "
                 f"nova passagem {serie.tentativas}/{total} em {espera:.0f}s")
    return True


def concluir(chat, msg_id: int) -> None:
    """A passagem desta mensagem terminou SEM motivo transitório: a série
    da conversão acaba, e a passagem agendada (se há) é cancelada. A série
    de outro pedido (so_imagem_lista) não é tocada."""
    serie = _SERIES.pop((str(chat), int(msg_id), _CONVERSAO), None)
    if serie is None:
        return
    if serie.tarefa is not None:
        serie.tarefa.cancel()
    log_sys.info(f"🔁 [REINJECAO] {_nome(str(chat))} id={msg_id} — converteu: fim da série "
                 f"({serie.tentativas} nova(s) passagem(ns))")


def em_curso(chat, msg_id: int) -> bool:
    """Há uma nova passagem da série da CONVERSÃO desta mensagem agendada ou
    em voo — esperando, buscando na fonte ou entregando? (Caso 47696: a
    publicação não decide com a identidade que sobrou de uma conversão
    incompleta quando outra passagem, com o link que faltou, JÁ vem.) Lê
    o estado da série; não agenda nem cancela nada. False sem série, com a
    série esgotada ou concluída, e fora do processo instalado."""
    serie = _SERIES.get((str(chat), int(msg_id), _CONVERSAO))
    return serie is not None and serie.tarefa is not None


def _em_voo(chave: tuple) -> Optional[_Serie]:
    """A série desta chave, se a tarefa corrente ainda é a tentativa dela;
    None se a série acabou (concluir) ou já é de outra tentativa."""
    serie = _SERIES.get(chave)
    if serie is not None and serie.tarefa is asyncio.current_task():
        return serie
    return None


def _soltar(chave: tuple) -> None:
    """A tentativa corrente deixa de ser a agendada da série."""
    serie = _em_voo(chave)
    if serie is not None:
        serie.tarefa = None


async def _reinjetar(chave: tuple, motivo: str, espera: float) -> None:
    """Espera, busca a versão atual na fonte e a ENTREGA ao ponto de entrada.
    Até a entrega a tentativa é a da série (concluir a cancela; agendar não
    abre outra)."""
    chat, msg_id, _familia_ = chave
    await _dormir(espera)
    if g._encerrando:
        _soltar(chave)
        return
    try:
        ent = _estado["entidades"].get(int(chat))
        if ent is None:
            log_sys.warning(f"🔁 [REINJECAO] {_nome(chat)} id={msg_id} — fonte não monitorada: "
                            f"nada reinjetado")
            if _em_voo(chave) is not None:
                _SERIES.pop(chave, None)
            return
        msgs = await _estado["cliente"].get_messages(ent, ids=[msg_id])
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        # A busca falhou, a conversão não: a série segue (gasta a vez).
        log_sys.error(f"❌ [REINJECAO] {_nome(chat)} id={msg_id}: busca na fonte "
                      f"{type(e).__name__}: {e}")
        if _em_voo(chave) is not None:
            _soltar(chave)
            agendar(chat, msg_id, motivo)
        return
    # Daqui até a entrega não há await: nada se intercala.
    serie = _em_voo(chave)
    if serie is None:
        log_sys.info(f"🔁 [REINJECAO] {_nome(chat)} id={msg_id} — a série acabou durante a "
                     f"busca: nada reinjetado")
        return
    m = (msgs or [None])[0]
    if m is None or getattr(m, "action", None) is not None:
        log_sys.info(f"🔁 [REINJECAO] {_nome(chat)} id={msg_id} — não existe mais na "
                     f"fonte: nada reinjetado")
        _SERIES.pop(chave, None)
        return
    serie.tarefa = None                 # entregue: a passagem pede a próxima, se falhar
    if _mais_velha(chat, msg_id, m):
        # Uma edição mais nova já foi admitida: esta versão rodaria DEPOIS dela.
        log_sys.info(f"🔁 [REINJECAO] {_nome(chat)} id={msg_id} — a versão buscada é mais "
                     f"velha que a já admitida: não reinjeta, a série segue")
        agendar(chat, msg_id, motivo)
        return
    log_sys.info(f"🔁 [REINJECAO] {_nome(chat)} id={msg_id} — reinjetada ({motivo}) "
                 f"{serie.tentativas}/{len(_ESPERAS_S)}")
    try:
        await _estado["despachar"](EventoRecuperado(m, via=VIA), is_edit=True)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_sys.error(f"❌ [REINJECAO] {_nome(chat)} id={msg_id}: {type(e).__name__}: {e}")
