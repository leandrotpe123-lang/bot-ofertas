"""
Canal de cupons — cupom e campanha saem nos DOIS canais (a linha da Fada).

[Canais, 15/12/2026] O POST NOVO NÃO TEM MAIS CÓPIA: o da linha da Fada
VIVE só no canal de cupons e o resto só no principal (pipeline.canais;
decisão do dono: "no meu canal de promoção só vai passar produto"). Este
módulo segue mantendo as cópias que JÁ existem — os posts que nasceram
nos dois canais antes da separação (`tem_copia`), até o fim da vida
deles — e é a autoridade da NATUREZA do post (`canal_da_natureza`, pela
mesma classificação de sempre, `_eh_do_canal`). Quem publica e edita só o
chama para o post com cópia (pipeline.publicacao_aplicadores).

Responsabilidade ÚNICA: publicar no canal de cupons (CANAL_CUPONS),
junto com o canal principal, todo post na LINHA DA FADA DOS CUPONS
(`_eh_do_canal`) — cupom com ou sem código, campanha da loja (PSP e
página de evento da Amazon, página /m/ da Shopee), lista, cashback e
texto de anúncio — e manter as duas mensagens iguais depois. Produto não
passa (nem produto com cupom), e o que a Fada não solta também não: live,
vitrine/busca, site fora de loja (pedidos do dono, 29 e 30/11/2026).
Antes: só composição de CUPOM (resolucao_identidade.eh_identidade_cupom),
e a campanha ficava só no principal (Fada dos Cupons 19170, PSP, 29/11).
  - não decide nada: texto, mídia, família e score continuam decididos
    UMA vez, sob os locks de sempre; o canal de cupons recebe a MESMA
    operação, com o mesmo texto e a mesma imagem;
  - não toca identidade, família, convergência nem locks;
  - não adquire o _SEM_ENVIO: cada operação no Telegram passa por
    saida.operar (vaga, FloodWait e reconexão são de pipeline.saida);
  - não loga — só a medição (⏱ [ENVIO_MS] da publicação e ⏱ [EDICAO_MS]
    das edições, pelo medicao_edicao: destino, operação, ms, resultado;
    nada de texto, link ou código).

SEM um esperar o outro:
  - publicação SEM mídia: o envio ao canal de cupons é disparado no
    mesmo instante do envio ao principal, pela MESMA rotina de saída
    (saida._enviar_msg_no_sem), e o principal nunca o aguarda;
  - publicação COM mídia (publicar_depois): o principal sai SOZINHO e a
    cópia começa assim que ele sai — a foto JÁ PUBLICADA vai por
    referência (sem novo upload, sem baixar de novo). Nunca dois envios de
    mídia do mesmo post ao mesmo tempo: em produção (02–23/10/2026), os
    dois SendMedia simultâneos com a mesma imagem faziam um deles receber
    FLOOD_WAIT de ~10 s, dormido em silêncio pelo Telethon
    (flood_sleep_threshold), que ainda adia todo SendMedia seguinte do
    processo até o prazo — o principal atrasava 10 s em 37 de 343 cupons
    com foto e posts de produto ficavam presos junto. A cópia sai alguns
    décimos de segundo depois do principal; o principal não a aguarda;
  - edição SEM troca de mídia (evolução, sincronização do líder): a
    mesma edição sai nos dois canais em paralelo
    (saida._editar_inner_no_sem);
  - edição COM troca de mídia (upgrade de mídia, evolução ou líder com
    imagem nova): o principal edita SOZINHO e a do canal de cupons vem
    depois (conteudo), copiando a foto que ficou no ar por referência —
    em produção (23–27/10/2026, 18 vezes, TODAS em troca de mídia de
    cupom), as duas edições simultâneas com a mesma imagem deram
    ⏳ EditMessageRequest seg=10, e o Telethon ainda adiou a edição de
    outros posts até o prazo (27/10 12:01:46: o upgrade do produto 31661
    esperou 6 s pela cópia do cupom 31658).

ORDEM POR POST: toda operação do canal de cupons de um post entra numa
fila própria daquele post (_cadeia) no momento em que o aplicador a pede
— sob o lock do post, na mesma ordem das operações do principal — e só
começa quando a anterior daquele post terminar. Posts diferentes não
esperam um ao outro.

A MAIS NOVA VALE: a reconciliação lê o principal na hora em que roda, nunca
o que valia quando foi pedida. Se, quando ela chega a vez, já há um pedido
mais novo do mesmo post atrás dela na fila, ela não faz nada (obsoleta) e
o mais novo faz por ela — herdando o "a mídia mudou". Nenhuma edição velha
é aplicada depois de uma mais nova ser pedida.

FALHA: do principal (ok=False) → reconcilia pelo que está no ar (a edição
pode ter entrado e só a resposta se perdido). Do canal de cupons, duas
provas distintas, nunca uma pela outra:
  · APAGADA — o worker apagou a cópia: só pts_count > 0 na resposta do
    delete (saida.exclusao_provada, a mesma regra da substituição do
    principal). Só com ela a cópia é refeita (apagar + copiar) ou o vínculo
    sai;
  · AUSENTE — a cópia sumiu sem prova de que foi o worker (o dono a apagou
    à mão, ou — no delete que responde pts 0 — o reenvio do próprio delete):
    o Telegram não a acha (MessageIdInvalid na edição, ou o delete
    respondeu sem apagar nada) E a leitura por id confirma. A cópia NÃO é
    recriada — apagado fica apagado, como o post do principal (frente M) —
    e o vínculo vira AUSENTE: não é tratado como cópia saudável e nenhuma
    operação seguinte daquele post toca o canal de cupons.
    Quando o AVISO de exclusão do Telegram chega (o dono apagou a cópia),
    o post sai do principal também (pipeline.post_apagado.copias_apagadas,
    a mesma decisão de quando ele apaga lá): `copia_apagada` diz de qual
    post era a cópia. O que o PRÓPRIO worker apaga aqui (_apagar_copia,
    _apagar_mensagem) fica EM CURSO na memória do começo ao fim
    (_delete_em_curso) e tem a intenção GRAVADA NO BANCO (espelho_apagando,
    com geração nova a cada tentativa) antes do delete: nunca conta como do
    dono — nem no meio, nem depois de uma queda entre o delete e o banco.
    Sem a intenção gravada, o worker não apaga. A intenção que fica
    PENDENTE (queda antes do delete, delete sem resposta) é conferida pela
    leitura — na hora, ou a cada ciclo da conferência (reconciliar_intencoes,
    que nunca toca um delete em curso nem grava resultado obsoleto): a
    cópia ainda no ar → a intenção sai e a exclusão do dono, depois, conta.
    A cópia que some DURANTE o delete do worker (pts 0) não tem autoria
    provável — o dono ou o reenvio do próprio delete: nada sai do principal.
Sem nenhuma das duas provas (delete ou leitura falhou, ou respondeu 0 com a
cópia ainda lá): nada de segunda mensagem e o vínculo FICA como estava — a
falha sobe e a próxima operação do post tenta de novo. Nunca uma mensagem no
canal de cupons sem vínculo, por este módulo, nos caminhos de edição,
reconciliação e remoção (publicação: ver _apagar_mensagem).

CONFERÊNCIA (depois que o principal termina, nunca antes): se o canal
de cupons não saiu igual ao principal — falhou, FloodWait longo, só um
dos dois trocou a mídia, o principal falhou ou degradou para texto —
a mensagem de lá é refeita copiando o que está no ar no principal
(texto cru + entidades, mídia por referência). O mesmo vale para o que
não pode ser simultâneo: substituição apagar+reenviar (a mensagem do
canal de cupons segue o id novo), fusão (sai junto, depois do principal),
post que passou a ser cupom (ganha a mensagem) ou deixou de ser (perde).
A classificação lê post_exibida (o que o post mostra, nunca memória).
Falha do canal de cupons nunca afeta o principal.

LIGADO por CANAL_CUPONS (ex.: FullPromotionCupons, @FullPromotionCupons
ou -100…). Ausente/vazia (ou igual ao canal principal): DESLIGADO — tudo
aqui é no-op e nenhuma task é criada (comportamento idêntico ao de antes).
"""
from __future__ import annotations

import asyncio
import contextlib
import contextvars
import io
import itertools
import os
import time
from typing import Optional
from urllib.parse import parse_qs, urlparse

from telethon.errors import (FloodWaitError, MessageIdInvalidError,
                             MessageNotModifiedError)

import medicao_edicao
from config import GRUPO_DESTINO
from logger import log_sys
from database import (db_espelho_apagando, db_espelho_apagando_geracoes,
                      db_espelho_apagou, db_espelho_ausentar,
                      db_espelho_del, db_espelho_geracao, db_espelho_get,
                      db_espelho_mover, db_espelho_nao_apagou, db_espelho_set,
                      db_espelho_sumiu, db_exibida)
from pipeline import canais, familia, saida
from pipeline.resolucao_identidade import eh_identidade_cupom

__all__ = ["canal_configurado", "iniciar", "encerrar", "vai_para_cupons",
           "canal_da_natureza", "tem_copia",
           "publicar_junto", "publicar_depois", "vincular",
           "abortar", "edicao_junto", "conferir", "conteudo", "substituido",
           "removido", "responder", "canal", "copia_apagada",
           "reconciliar_intencoes"]

_VARIAVEL = "CANAL_CUPONS"
_SEPARADOS = "CANAIS_SEPARADOS"   # 0/false/off/não: o modo anterior (cópia) — pipeline.canais
_DRENO_S = 5.0            # no shutdown, espera o que está em curso até isto

_canal = None             # canal de cupons (str/int)
_aberto = False           # False = desligado (ou encerrado): tudo é no-op
_cadeia: dict = {}        # msg_id_dest -> última operação daquele post
_tarefas: set = set()     # toda operação em curso (para o shutdown)
_pedidos: dict = {}       # msg_id_dest -> (versão da reconciliação mais nova, mídia mudou)
_versoes = itertools.count(1)
_AUSENTE = 0              # vínculo de cópia AUSENTE (ver FALHA): nunca recriada nem tocada
_EM_CURSO: dict = {}      # msg_id da cópia -> deletes do worker EM CURSO (a conferência não toca; o aviso não é do dono)
_LOTE_INTENCOES = 100     # ids por pergunta ao Telegram (o teto da chamada)
_CONFIRMAR_S = 2.0        # pausa entre as duas perguntas da conferência
_CURSOR_INTENCOES = {"apos": None}   # onde a conferência parou (FloodWait): a próxima começa depois


class CopiaNoAr(Exception):
    """O delete respondeu sem provar a exclusão e a leitura ainda acha a
    cópia: ela continua publicada — nada de segunda mensagem, vínculo fica."""


def canal_configurado():
    """Canal de cupons configurado (username sem @ ou id numérico), ou
    None quando desligado."""
    bruto = (os.environ.get(_VARIAVEL) or "").strip()
    if not bruto:
        return None
    if bruto.lstrip("-").isdigit():
        return int(bruto)
    return bruto.lstrip("@") or None


def canal():
    """O canal de cupons em uso (como em CANAL_CUPONS), ou None quando
    desligado."""
    return _canal if _aberto else None


@contextlib.contextmanager
def _delete_em_curso(msg_id: int):
    """Marca, do começo ao fim, um delete do worker no canal de cupons —
    ANTES de a intenção ser gravada e até a última transição dela. Enquanto
    marcado: a conferência (reconciliar_intencoes) não toca a intenção,
    nem com uma leitura que a acha no ar (o delete pode estar esperando
    FloodWait, o semáforo ou uma reconexão), e o aviso de exclusão daquela
    cópia não é do dono (copia_apagada)."""
    _EM_CURSO[msg_id] = _EM_CURSO.get(msg_id, 0) + 1
    try:
        yield
    finally:
        n = _EM_CURSO.get(msg_id, 1) - 1
        if n > 0:
            _EM_CURSO[msg_id] = n
        else:
            _EM_CURSO.pop(msg_id, None)


def copia_apagada(msg_id_espelho) -> Optional[int]:
    """Aviso do Telegram: a mensagem `msg_id_espelho` sumiu do canal de
    cupons. Se foi o DONO — nenhum delete do worker em curso para ela
    (_EM_CURSO) e nenhuma intenção válida gravada (db_espelho_apagando,
    persistente) — e ela é a cópia viva de um post, o vínculo vira AUSENTE
    (nunca recriada) e devolve o post do principal; senão None. Nunca
    levanta e nunca chama o Telegram."""
    try:
        mid = int(msg_id_espelho)
    except (TypeError, ValueError):
        return None
    if mid in _EM_CURSO:
        return None                       # o worker está apagando esta cópia agora
    return db_espelho_ausentar(mid)


def iniciar() -> None:
    """Liga se CANAL_CUPONS estiver configurada (e não for o próprio
    canal principal — isso duplicaria cada cupom lá). Não cria task nem
    bloqueia: cada operação é uma task própria, criada quando pedida."""
    global _canal, _aberto
    _cadeia.clear()
    _tarefas.clear()
    _pedidos.clear()
    canal = canal_configurado()
    if canal is not None and str(canal).lower() == str(GRUPO_DESTINO).lstrip("@").lower():
        canal = None
    _canal, _aberto = canal, canal is not None
    separar = (os.environ.get(_SEPARADOS) or "1").strip().lower() not in (
        "0", "false", "off", "nao", "não", "no")
    canais.ligar(canal, separar=separar)      # onde vive o post da linha da Fada


async def encerrar() -> None:
    """Shutdown: nada novo entra; dá até _DRENO_S para o que está em
    curso terminar (inclusive o que nascer disso) e cancela limpo o resto."""
    global _aberto
    _aberto = False
    loop = asyncio.get_running_loop()
    prazo = loop.time() + _DRENO_S
    while True:
        pendentes = [t for t in _tarefas if not t.done()]
        restante = prazo - loop.time()
        if not pendentes or restante <= 0:
            break
        await asyncio.wait(pendentes, timeout=restante)
    for t in pendentes:
        t.cancel()
    if pendentes:
        await asyncio.gather(*pendentes, return_exceptions=True)


# ── O que vai ao canal de cupons: a LINHA DA FADA DOS CUPONS ─────────
# O dono (29–30/11/2026): o canal de cupons segue a Fada dos Cupons — "se a
# Fada não solta, não é legal pra grupo de cupom". Medido nela (500 posts
# de 16 a 30/11; 266 mensagens processadas de 23 a 30/11): cupom 243,
# Shopee /m/ 6, PSP 5, Amazon /blackfriday 2, cashback 2, lista ML 1,
# texto 1, produto 6 — e live ZERO.
#
# Listas FECHADAS, conferidas pelo teste contra o núcleo (espécie ou fato
# novo não entra calado):
#   · espécies de âncora (resolucao_identidade): cupom com código (`cup`) e
#     sem código (`cupb`), destino/lista (`dest`), campanha (`camp`),
#     cashback (`cash`, também `<plat>|cash` sem percentual), `url`, `txt`;
#   · fatos que o post EXIBE sem serem âncora (familia): a página do cupom
#     sem código (`link`) e o código escrito sem crase (`cupt`) — descrevem
#     o texto, não decidem nada aqui;
#   · `url` só quando é CAMPANHA DA LOJA (`_url_do_canal`).
# A composição de CUPOM vai como sempre (eh_identidade_cupom, intocada — o
# cupom da live vai: a live é só o container dele); além dela, vai a
# composição sem produto cujas âncoras são TODAS da linha — qualquer outra
# deixa o post só no principal (na dúvida, não publica).
_ESPECIES_DO_CANAL = frozenset({"cup", "cupb", "dest", "camp", "cash", "url", "txt"})
_FATOS_EXIBIDOS = frozenset({"link", "cupt"})

# `url` de campanha da loja — o que a Fada solta:
#   Amazon: /promotion/psp/<id> (PSP) e página de EVENTO — um nome só no
#     caminho e nenhum filtro (/blackfriday, /primeday). Vitrine e busca
#     (/b?node=, /s?i=), produto (/dp) e o resto ficam fora;
#   Shopee: shopee.com.br/m/<campanha>. Live (live.shopee.com.br) fica fora
#     — real, 25–27/11: "R$ 298" e "R$ 1407" eram PRODUTO na live (Fumotom
#     52622, Promotom 115973), com só o link da live; e "Live de Ofertas"
#     (Promotom 115427) a Fada nunca solta;
#   o resto (Mercado Livre /sec/, site fora de loja, outro domínio): fora.
_AMAZON = frozenset({"amazon.com.br", "www.amazon.com.br"})
_SHOPEE = frozenset({"shopee.com.br", "www.shopee.com.br"})
_AMAZON_NAVEGACAO = frozenset({"b", "s", "dp", "gp", "hz", "ap", "stores", "exec"})
_PARAMETROS_NEUTROS = frozenset({"tag", "ref", "ref_", "linkcode", "linkid", "camp",
                                 "creative", "ascsubtag", "smid", "language"})


def _url_do_canal(url: str) -> bool:
    """A URL (canônica, já afiliada) é campanha da loja na linha da Fada?"""
    try:
        p = urlparse(url)
        host = (p.hostname or "").lower()
        partes = [s for s in p.path.split("/") if s]
        if host in _AMAZON:
            if len(partes) >= 3 and partes[0] == "promotion" and partes[1] == "psp":
                return True
            filtros = {k.lower() for k in parse_qs(p.query, keep_blank_values=True)
                       if k.lower() not in _PARAMETROS_NEUTROS
                       and not k.lower().startswith("utm_")}
            return (len(partes) == 1 and partes[0].lower() not in _AMAZON_NAVEGACAO
                    and not filtros)
        if host in _SHOPEE:
            return len(partes) >= 2 and partes[0] == "m"
        return False
    except Exception:                                  # noqa: BLE001
        return False


def _segmento(chave: str):
    """A espécie da chave: `<plat>|<espécie>|<valor>`, ou `<plat>|<espécie>`
    quando a espécie é do núcleo (o cashback sem percentual)."""
    partes = (chave or "").split("|", 2)
    if len(partes) == 3 and partes[2]:
        return partes[1]
    if len(partes) == 2 and partes[1] in _ESPECIES_DO_CANAL:
        return partes[1]
    return None


def _da_linha(chave: str) -> bool:
    segmento = _segmento(chave)
    if segmento == "url":
        return _url_do_canal(chave.split("|", 2)[2])
    return segmento in _ESPECIES_DO_CANAL


def _eh_do_canal(chaves) -> bool:
    """Estas chaves exibidas são de um post do canal de cupons?"""
    chaves = list(chaves or ())
    if eh_identidade_cupom(chaves):
        return True                       # composição de cupom: o de sempre
    ancoras = [k for k in chaves if _segmento(k) not in _FATOS_EXIBIDOS]
    # CONTAINER (a live — familia.eh_chave_container, pelos hosts que as
    # plataformas declaram) é onde se resgata o que o post oferece: junto
    # de outra âncora, não decide (Fada 19000: cashback "resgate na live").
    # SOZINHO, o post É a live — anúncio, ou produto que só tem o link dela
    # (Promotom 115973, "R$ 1407") —: fora.
    proprias = [k for k in ancoras if not familia.eh_chave_container(k)]
    # Produto (`<plat>|<id>`) não tem espécie: nunca está na linha e deixa o
    # post fora, sozinho ou junto de campanha. Sem âncora (só fato): fora.
    return bool(proprias) and all(_da_linha(k) for k in proprias)


# ── [Canais] Onde o post vive ──────────────────────────────────────
def canal_da_natureza(chaves) -> str:
    """Em qual canal vive o post que EXIBE estas âncoras: o de cupons para a
    linha da Fada (com o canal ligado), o principal para o resto — produto,
    produto com cupom, live, vitrine. A mesma classificação de sempre."""
    if canais.separados() and _eh_do_canal(chaves):
        return canais.CUPONS
    return canais.PRINCIPAL


def tem_copia(msg_id_dest) -> bool:
    """O post nasceu nos DOIS canais, antes da separação, e tem (ou teve)
    cópia aqui? Só esse é mantido por este módulo até o fim da vida — e não
    muda de canal. O post do canal de cupons (chave negativa) não tem cópia."""
    try:
        if canais.de_cupons(msg_id_dest):
            return False
        return msg_id_dest in _cadeia or db_espelho_get(int(msg_id_dest)) is not None
    except Exception:                                  # noqa: BLE001
        return False


# ── Simultâneo (chamado pelos aplicadores ANTES do I/O do principal) ──
def vai_para_cupons(chaves) -> bool:
    """O post (por estas âncoras exibidas) sai também no canal de cupons?"""
    return _aberto and _eh_do_canal(chaves)


def _copia(img):
    try:
        copia = io.BytesIO(img.getvalue())
        copia.name = getattr(img, "name", "imagem.jpg")
        return copia
    except Exception:                                  # noqa: BLE001
        return None        # sai sem imagem; a conferência refaz com a do principal


def publicar_junto(texto: str, arquivo) -> Optional[asyncio.Task]:
    """Dispara AGORA o envio ao canal de cupons — no mesmo instante do
    envio ao principal, mesma rotina de saída, mesmo texto, mesma imagem.
    Devolve a task (o principal NUNCA a aguarda)."""
    if not _aberto:
        return None
    return _tarefa(_medido("publicar", _io(lambda _c: saida._enviar_msg_no_sem(
        texto, arquivo, destino=_canal))))


def publicar_depois(msg_id_dest: int, principal, texto: str, img) -> None:
    """Post de cupom COM mídia: o principal JÁ saiu como `principal`. A
    cópia começa agora — nunca junto com o envio de mídia do principal — e
    o principal não a espera. Cópia fiel do que está no ar: texto cru +
    entidades e a foto POR REFERÊNCIA (_copiar).

    Texto longo (> legenda): a foto saiu numa mensagem própria antes do
    texto e `principal` é o texto. A cópia faz o mesmo, pela mesma rotina
    de saída, com os bytes já em memória num buffer próprio (sem baixar de
    novo) e a conferência de sempre (vincular)."""
    if not _aberto:
        return
    if img is not None and len(texto) > saida.LIMITE_LEGENDA and not _tem_midia(principal):
        vincular(msg_id_dest, publicar_junto(texto, _copia(img)), principal)
        return
    _encadear(msg_id_dest, lambda: _medido("copia", _publicar_copia(msg_id_dest, principal)))


def vincular(msg_id_dest: int, tarefa: Optional[asyncio.Task], principal) -> None:
    """O principal saiu como `principal` (msg_id_dest). Quando o envio ao
    canal de cupons terminar: igual ao principal → vínculo gravado;
    falhou ou saiu diferente (o principal degradou para texto, p.ex.) →
    refaz copiando o principal."""
    if tarefa is None or not _aberto:
        return
    _encadear(msg_id_dest, lambda: _concluir_publicacao(msg_id_dest, tarefa, principal))


def abortar(tarefa: Optional[asyncio.Task]) -> None:
    """O principal NÃO saiu: a mensagem do canal de cupons não fica
    sozinha — é apagada assim que terminar de sair."""
    if tarefa is None:
        return
    _tarefa(_descartar(tarefa))


async def edicao_junto(msg_id_dest: int, chaves, texto: str, imagem,
                       trocar_midia: bool, *, rastro=None):
    """A edição do principal vai sair AGORA: a mesma edição no canal de
    cupons, em paralelo, quando o post é de cupom e já tem a mensagem lá
    (ou ela está nascendo). Devolve (imagem_para_o_principal, task|None);
    com task, o aplicador chama conferir() quando o principal terminar.

    Com troca de mídia não há paralelo: devolve (imagem, None) e o
    aplicador, quando o principal terminar, chama conteudo() — a do canal
    de cupons sai depois, com a foto do principal por referência (nunca
    duas edições com a mesma imagem ao mesmo tempo; ver o cabeçalho).

    `rastro` = (cid, op) da medição do principal (medicao_edicao)."""
    if chaves is None:
        chaves = db_exibida(msg_id_dest)
    if not vai_para_cupons(chaves) or not _tem_mensagem(msg_id_dest):
        return imagem, None
    if trocar_midia:
        return imagem, None
    med = _medida(msg_id_dest, rastro, False)
    junto = _encadear(msg_id_dest, lambda: _editar_junto(msg_id_dest, texto, med))
    return imagem, junto


def conferir(msg_id_dest: int, junto: Optional[asyncio.Task], res, *,
             rastro=None) -> None:
    """A edição do principal TERMINOU com `res` (ResultadoEdicao, ok ou
    não). Se a do canal de cupons não deu o mesmo resultado, ou se o
    principal falhou, reconcilia copiando o que está no ar."""
    if junto is None or not _aberto:
        return
    med = _medida(msg_id_dest, rastro, False)
    _encadear(msg_id_dest, lambda: _conferir(msg_id_dest, junto, res, med))


# ── Depois do principal (sem simultâneo): reconciliação, nunca aguardada ──
def conteudo(msg_id_dest: int, midia: bool = False, *, rastro=None) -> None:
    """O post mudou (ou a edição do principal falhou) e nada saiu em
    paralelo no canal de cupons: cria, edita ou apaga lá conforme o que
    está no ar QUANDO a operação roda. `midia` = a imagem publicada mudou
    (ou pode ter mudado). Um pedido mais novo do mesmo post torna este
    obsoleto (ver A MAIS NOVA VALE no cabeçalho)."""
    if canais.de_cupons(msg_id_dest):
        return            # [Canais] o post VIVE aqui: não tem cópia, nem ganha
    if not _aberto or db_espelho_get(msg_id_dest) == _AUSENTE:
        return            # cópia AUSENTE: apagado fica apagado (ver FALHA)
    if not (_tem_mensagem(msg_id_dest) or _eh_do_canal(db_exibida(msg_id_dest))):
        return            # nem é do canal, nem tem mensagem lá (produto): nada a fazer
    versao = next(_versoes)
    _pedidos[msg_id_dest] = (versao, _pedidos.get(msg_id_dest, (0, False))[1] or bool(midia))
    med = _medida(msg_id_dest, rastro, midia)
    _encadear(msg_id_dest, lambda: _reconciliar_pedido(msg_id_dest, versao, med))


def substituido(antigo: int, mensagem) -> None:
    """Apagar+reenviar: o post `antigo` agora é `mensagem` (id novo)."""
    if _aberto and not canais.de_cupons(antigo):
        _encadear(mensagem.id, lambda: _substituir(antigo, mensagem), apos=antigo)


def removido(msg_id_dest: int) -> None:
    """O post saiu do canal principal (fusão): sai do de cupons também."""
    if _aberto and not canais.de_cupons(msg_id_dest):
        _encadear(msg_id_dest, lambda: _remover(msg_id_dest))


# ── Comentários (pipeline.comentarios) ────────────────────────────
def responder(msg_id_dest: int, texto: str) -> Optional[asyncio.Task]:
    """O principal RESPONDEU o post `msg_id_dest` (comentário da fonte
    repassado, já com prova): a mesma resposta sai no canal de cupons,
    marcando a cópia de lá (pedido do dono, 29/11/2026). Entra na fila do
    post — depois do que estiver pendente nele (a cópia ainda sendo
    criada, uma edição) — e lê o vínculo QUANDO roda: sem cópia (produto,
    AUSENTE, apagada) nada sai. Nunca aguardada; falha nunca afeta o
    principal nem o registro do comentário."""
    if not _aberto or not _tem_mensagem(msg_id_dest):
        return None
    return _encadear(msg_id_dest, lambda: _responder(msg_id_dest, texto))


async def _responder(mid: int, texto: str) -> None:
    esp = db_espelho_get(mid)
    if esp is None or esp == _AUSENTE:
        return
    # Como a do principal (saida.responder): texto puro, sem prévia, NÃO
    # silenciosa. Falha de conexão não repete — o envio pode ter entrado, e
    # duas respostas iguais é pior que nenhuma; FloodWait repete (não enviou).
    await _medido("resposta", _io(lambda c: c.send_message(
        _canal, texto, reply_to=int(esp), parse_mode=None, link_preview=False,
        silent=False), conexao=False))


# ── Fila por post ─────────────────────────────────────────────────
def _tarefa(coro) -> asyncio.Task:
    # Contexto VAZIO: o principal nunca aguarda a operação, que vive mais
    # que quem a pediu — não leva o contexto dele (o pedido de conversão
    # transitória da mensagem, transitorio._ATUAL). ContextVar nova no
    # processo obriga a reavaliar isto (tests/test_tarefas_de_fundo.py).
    t = asyncio.get_running_loop().create_task(_protegido(coro),
                                               context=contextvars.Context())
    _tarefas.add(t)
    t.add_done_callback(_tarefas.discard)
    return t


async def _protegido(coro):
    """Falha no canal de cupons vira None — nunca exceção solta."""
    try:
        return await coro
    except Exception:                                  # noqa: BLE001
        return None


def _encadear(msg_id_dest: int, fabrica, apos: Optional[int] = None) -> asyncio.Task:
    """Põe a operação no fim da fila do post: ela só começa quando a
    anterior daquele post (ou do post `apos`, na substituição) terminar."""
    anterior = _cadeia.get(msg_id_dest if apos is None else apos)
    t = _tarefa(_em_ordem(anterior, fabrica))
    _cadeia[msg_id_dest] = t
    t.add_done_callback(
        lambda t, m=msg_id_dest: _cadeia.pop(m, None) if _cadeia.get(m) is t else None)
    return t


async def _em_ordem(anterior, fabrica):
    await _aguardar(anterior)
    return await fabrica()


async def _aguardar(tarefa: Optional[asyncio.Task]) -> None:
    """Espera a operação (sucesso ou falha)."""
    if tarefa is not None and not tarefa.done():
        await asyncio.wait({tarefa})


def _resultado(tarefa: asyncio.Task):
    if tarefa.cancelled() or tarefa.exception() is not None:
        return None
    return tarefa.result()


def _tem_mensagem(msg_id_dest: int) -> bool:
    if db_espelho_get(msg_id_dest) == _AUSENTE:
        return False                      # cópia ausente: nada a editar lá
    return msg_id_dest in _cadeia or db_espelho_get(msg_id_dest) is not None


def _mensagem_de(msg_id_dest: int) -> Optional[int]:
    """msg_id da cópia viva do post, ou None (sem vínculo, ou AUSENTE)."""
    esp = db_espelho_get(msg_id_dest)
    return None if esp == _AUSENTE else esp


# ── Operações ─────────────────────────────────────────────────────
async def _concluir_publicacao(mid: int, tarefa: asyncio.Task, principal) -> None:
    await _aguardar(tarefa)
    copia = _resultado(tarefa)
    if copia is not None and _tem_midia(copia) == _tem_midia(principal):
        db_espelho_set(mid, copia.id)
        return
    if copia is not None:
        await _apagar_mensagem(copia.id)
    await _criar(mid, principal)


async def _medido(op: str, coro):
    """⏱ duração de uma publicação no canal de cupons (fila do _SEM_ENVIO,
    envio e espera automática do Telethon): destino, operação, ms e
    resultado (classe da exceção). Nada de texto, link ou id."""
    t0 = time.monotonic()
    resultado = "ok"
    try:
        return await coro
    except BaseException as e:
        resultado = f"falha:{type(e).__name__}"
        raise
    finally:
        log_sys.info(f"⏱ [ENVIO_MS] destino=cupons op={op} "
                     f"ms={round((time.monotonic() - t0) * 1000)} resultado={resultado}")


async def _publicar_copia(mid: int, principal) -> None:
    try:
        copia = await _io(lambda c: _copiar(c, principal))
    except Exception:                                  # noqa: BLE001
        if not _aberto:
            raise
        # Uma 2ª tentativa: a mesma rede de segurança que a conferência dava
        # ao envio simultâneo. Só o ENVIO repete — nada foi publicado ainda.
        copia = await _io(lambda c: _copiar(c, principal))
    db_espelho_set(mid, copia.id)


async def _descartar(tarefa: asyncio.Task) -> None:
    await _aguardar(tarefa)
    copia = _resultado(tarefa)
    if copia is not None:
        await _apagar_mensagem(copia.id)


def _medida(mid: int, rastro, troca) -> "medicao_edicao.Medida":
    """Medição de uma edição do canal de cupons, pedida AGORA (o relógio
    da fila começa aqui). `rastro` = (cid, op) da edição do principal."""
    cid, op = rastro if rastro else (medicao_edicao.novo_cid(mid), "reconciliacao")
    return medicao_edicao.Medida(cid, "cupons", op, troca)


async def _editar_junto(mid: int, texto: str, med):
    with medicao_edicao.medir(med):
        esp = _mensagem_de(mid)
        if esp is None:                   # não nasceu (conferir() cria) ou AUSENTE
            med.recon = "ausente" if db_espelho_get(mid) == _AUSENTE else "sem_mensagem"
            return None
        res = await _io(lambda _c: saida._editar_inner_no_sem(
            esp, texto, None, exigir_imagem=False, trocar_midia=False,
            destino=_canal))
        med.resultado = "ok" if res.ok else "falha"
        return res


async def _conferir(mid: int, junto: asyncio.Task, res, med) -> None:
    feito = _resultado(junto)
    if (res.ok and feito is not None and feito.ok
            and feito.midia_aplicada == res.midia_aplicada):
        return                            # os dois saíram iguais
    med.troca = True
    with medicao_edicao.medir(med):
        med.recon = await _reconciliar(mid, True)


async def _reconciliar_pedido(mid: int, versao: int, med) -> None:
    with medicao_edicao.medir(med):
        mais_nova, midia = _pedidos.get(mid, (versao, med.troca))
        if mais_nova != versao:
            med.recon = "obsoleta"        # a mais nova, atrás desta na fila, faz por ela
            return
        _pedidos.pop(mid, None)
        med.troca = midia
        med.recon = await _reconciliar(mid, midia)


async def _substituir(antigo: int, principal) -> None:
    if db_espelho_get(antigo) is not None:
        db_espelho_mover(antigo, principal.id)
    await _reconciliar(principal.id, True, principal)


async def _remover(mid: int) -> None:
    esp = db_espelho_get(mid)
    if esp == _AUSENTE:
        db_espelho_del(mid)               # nada no ar: só o vínculo AUSENTE sai
    elif esp is not None:
        await _apagar(mid, esp)


async def _reconciliar(mid: int, midia: bool, principal=None) -> str:
    """Deixa o canal de cupons igual ao que está no ar no principal.
    Devolve o que fez (o `recon` da medição)."""
    esp = db_espelho_get(mid)
    if esp == _AUSENTE:
        return "ausente"                  # sumiu sem ter sido o worker: não recria
    cupom = _eh_do_canal(db_exibida(mid))
    if esp is None and not cupom:
        return "nao_cupom"
    if esp is not None and not cupom:
        await _apagar(mid, esp)
        return "apagou"
    if principal is None:
        principal = await _io(lambda c: c.get_messages(GRUPO_DESTINO, ids=mid))
        if principal is None:
            return "sem_principal"                   # saiu do principal
    if esp is None:
        await _criar(mid, principal)
        return "criou"
    return await _editar(mid, esp, principal, midia)


async def _criar(mid: int, principal) -> None:
    copia = await _io(lambda c: _copiar(c, principal))
    db_espelho_set(mid, copia.id)


async def _editar(mid: int, esp: int, principal, midia: bool) -> str:
    arquivo = _midia_copiavel(principal) if midia else None
    try:
        await _io(lambda c: c.edit_message(
            _canal, esp, principal.message or "",
            formatting_entities=principal.entities or None, parse_mode=None,
            file=arquivo, link_preview=True))
    except MessageNotModifiedError:
        return "igual"
    except FloodWaitError:
        raise
    except MessageIdInvalidError:
        # O Telegram não acha a cópia. AUSENTE só com a leitura por id
        # confirmando (ver FALHA): então nunca é recriada. Ainda no ar, ou
        # leitura que falha: a falha sobe e o vínculo fica.
        if await _ler(esp) is None:
            db_espelho_set(mid, _AUSENTE)
            return "ausente"
        raise
    except Exception:                                  # noqa: BLE001
        if arquivo is None:
            raise
        # A cópia nasceu sem mídia e o principal ganhou a primeira imagem
        # (o Telegram não põe mídia em mensagem de texto — a mesma
        # limitação do canal principal): refaz como cópia fiel do que está
        # no ar, SÓ com a exclusão PROVADA. Ausente: não recria. Sem prova
        # (CopiaNoAr ou o delete/leitura falhou): sobe, o vínculo fica.
        if await _apagar_copia(esp) == "ausente":
            db_espelho_set(mid, _AUSENTE)
            return "ausente"
        db_espelho_del(mid)
        await _criar(mid, principal)
        return "recriou"
    return "editou_ref" if arquivo is not None else "editou"


async def _apagar(mid: int, esp: int) -> None:
    """Tira a cópia do canal de cupons e SÓ ENTÃO o vínculo (apagada com
    prova, ou ausente). Sem prova, a exceção sobe e o vínculo fica: nunca
    uma mensagem publicada sem rastro no banco."""
    await _apagar_copia(esp)
    db_espelho_del(mid)


async def _apagar_copia(msg_id: int) -> str:
    """Apaga a cópia e diz o que ficou PROVADO: "apagada" (pts_count > 0,
    saida.exclusao_provada) ou "ausente" (o delete não apagou nada e a
    leitura por id não a acha). Delete ou leitura que falha: a exceção
    sobe; respondeu sem prova e a cópia segue lá: CopiaNoAr.
    Do começo ao fim EM CURSO (_delete_em_curso). A intenção é GRAVADA
    PENDENTE, com geração nova, antes do delete (sem ela, não apaga: a
    exceção sobe e o vínculo fica) e vira FEITA com a prova. CopiaNoAr a
    tira (só a desta tentativa). Delete que falha: a LEITURA decide (no ar →
    sai; sumiu → feita; leitura que falha → pendente, para a conferência).
    "ausente" → FEITA: ver a nota no corpo."""
    with _delete_em_curso(msg_id):
        if not db_espelho_apagando(msg_id):
            raise RuntimeError("intenção de exclusão não gravada: a cópia fica")
        ger = db_espelho_geracao(msg_id)
        try:
            resultado = await _io(lambda c: c.delete_messages(_canal, msg_id))
        except Exception:
            await _conferir_intencao(msg_id, ger)
            raise
        if saida.exclusao_provada(resultado):
            db_espelho_apagou(msg_id)
            return "apagada"
        if await _ler(msg_id) is None:
            # Sumiu durante o delete e a resposta diz pts 0. Pode ter sido o
            # DONO, no meio — ou ESTE delete, numa transmissão anterior cuja
            # resposta se perdeu: o Telethon 1.45.0 reenvia os pedidos
            # pendentes depois de reconectar (MTProtoSender._reconnect), e o
            # reenvio acha a cópia já apagada. O Telegram não diz quem apagou
            # (e é a mesma conta). Sem prova de autoria: FEITA — nada sai do
            # principal (o lado seguro); a cópia não é recriada (AUSENTE).
            db_espelho_apagou(msg_id)
            log_sys.warning(f"⚠️ [CUPONS_AUTORIA_INCERTA] cópia:{msg_id} sumiu durante "
                            f"o delete do worker (pts 0): o dono ou o reenvio do próprio "
                            f"delete — sem prova, o post fica no principal")
            return "ausente"
        db_espelho_nao_apagou(msg_id, ger)
        raise CopiaNoAr(msg_id)


async def _conferir_intencao(msg_id: int, ger) -> None:
    """Delete sem resposta: não se sabe se apagou. A leitura decide —
    no ar → a intenção DESTA tentativa sai (o worker não apagou); sumiu →
    FEITA (pode ter sido o worker: o aviso não conta como do dono). Leitura
    que falha → PENDENTE, para a conferência periódica."""
    try:
        ainda = await _ler(msg_id)
    except Exception:                                  # noqa: BLE001
        return
    if ainda is None:
        db_espelho_apagou(msg_id)
    else:
        db_espelho_nao_apagou(msg_id, ger)


def _presentes(msgs, pedidos) -> Optional[set]:
    """Ids que o Telegram devolveu, validados contra os `pedidos` DESTA
    pergunta — por ID, nunca por posição (o Telethon 1.45.0 avisa que o
    Telegram pode omitir id inválido da resposta). None = malformada (não
    lista, ou item com id não inteiro ou NÃO pedido): não prova nada.
    `None` na lista é o MessageEmpty — o id simplesmente não entra. A
    mesma régua de post_apagado._presentes."""
    if not isinstance(msgs, (list, tuple)):
        return None
    pedidos, ids = set(pedidos), set()
    for m in msgs:
        if m is None:
            continue
        i = getattr(m, "id", None)
        if not isinstance(i, int) or isinstance(i, bool) or i not in pedidos:
            return None
        ids.add(i)
    return ids


async def _conferir_lote(ids: list) -> tuple:
    """(no ar, confirmadas sumidas) de um lote, ou (None, None) se uma
    resposta for malformada. Sumida só a que FALTA DUAS VEZES seguidas (a
    2ª pergunta só pelas que faltaram): uma resposta truncada ou um vazio
    isolado não prova ausência. Falha de leitura sobe."""
    no_ar = _presentes(await _io(lambda c: c.get_messages(_canal, ids=ids)), ids)
    if no_ar is None:
        return None, None
    faltam = [i for i in ids if i not in no_ar]
    if not faltam:
        return no_ar, []
    await asyncio.sleep(_CONFIRMAR_S)
    de_novo = _presentes(await _io(lambda c: c.get_messages(_canal, ids=faltam)), faltam)
    if de_novo is None:
        return None, None
    return no_ar | de_novo, [i for i in faltam if i not in de_novo]


async def reconciliar_intencoes() -> tuple:
    """Confere TODAS as intenções PENDENTES válidas (o processo caiu antes
    de provar o delete, ou o delete ficou sem resposta) — sem teto —, em
    lotes de _LOTE_INTENCOES. Roda a cada ciclo da conferência do destino
    (post_apagado.conferir — o 1º sai logo depois do boot; o boot em si não
    espera o Telegram por isso).

    Cópia no ar → a intenção sai (o worker não a apagou: a exclusão do dono,
    depois, conta). Sumida — só com a falta CONFIRMADA (_conferir_lote) →
    FEITA (pode ter sido o worker: na dúvida, nada sai do principal).

    Nunca disputa com o worker: a intenção de um delete EM CURSO (_EM_CURSO)
    não é perguntada nem mudada — conferido de novo na hora de gravar, sem
    await entre a conferência e o banco. E a gravação só vale para a
    GERAÇÃO que foi lida antes da pergunta (db_espelho_nao_apagou,
    db_espelho_sumiu): uma tentativa do worker que começou depois torna o
    resultado obsoleto.

    Nenhum lote prende os outros: resposta malformada ou falha de leitura
    num lote fica para o próximo ciclo e a conferência SEGUE para o lote
    seguinte. Só o FloodWait (o Telegram pediu para parar) interrompe a
    chamada — e a próxima começa DEPOIS do último lote tentado, dando a
    volta: nenhuma pendente fica para sempre sem pergunta. Devolve
    (no ar, sumidas) — as transições feitas."""
    geracoes = db_espelho_apagando_geracoes()          # lidas ANTES da pergunta
    pendentes = sorted(i for i in geracoes if i not in _EM_CURSO)
    if not pendentes:
        return 0, 0
    apos = _CURSOR_INTENCOES["apos"]
    if apos is not None:                        # retoma depois de onde parou, dando a volta
        k = next((i for i, x in enumerate(pendentes) if x > apos), 0)
        pendentes = pendentes[k:] + pendentes[:k]
    _CURSOR_INTENCOES["apos"] = None
    total_no_ar = total_sumidas = sem_resposta = intocadas = 0
    for k in range(0, len(pendentes), _LOTE_INTENCOES):
        ids = pendentes[k:k + _LOTE_INTENCOES]
        try:
            no_ar, sumidas = await _conferir_lote(ids)
        except asyncio.CancelledError:
            raise
        except FloodWaitError as e:
            _CURSOR_INTENCOES["apos"] = ids[-1]
            sem_resposta += len(pendentes) - k
            log_sys.warning(f"⚠️ [CUPONS_INTENCAO] FloodWait {e.seconds}s — "
                            f"{len(pendentes) - k} pendente(s) no próximo ciclo, "
                            f"a partir daqui")
            break
        except Exception as e:                          # noqa: BLE001
            sem_resposta += len(ids)
            log_sys.warning(f"⚠️ [CUPONS_INTENCAO] {type(e).__name__}: {e} — "
                            f"{len(ids)} pendente(s) no próximo ciclo; segue")
            continue
        if no_ar is None:
            sem_resposta += len(ids)
            log_sys.warning(f"⚠️ [CUPONS_INTENCAO] resposta malformada — "
                            f"{len(ids)} pendente(s) no próximo ciclo; segue")
            continue
        # ── sem await daqui até o fim do lote: em curso e geração, na hora ──
        for i in no_ar:
            if i not in _EM_CURSO and db_espelho_nao_apagou(i, geracoes[i]):
                total_no_ar += 1
            else:
                intocadas += 1
        for i in sumidas:
            if i not in _EM_CURSO and db_espelho_sumiu(i, geracoes[i]):
                total_sumidas += 1
            else:
                intocadas += 1
    if total_no_ar or total_sumidas or sem_resposta or intocadas:
        log_sys.info(f"🧹 [CUPONS_INTENCAO] {len(pendentes)} pendente(s): "
                     f"{total_no_ar} no ar (o worker não apagou), {total_sumidas} "
                     f"sumida(s), {sem_resposta} sem resposta (próximo ciclo), "
                     f"{intocadas} intocada(s) (o worker tentou de novo ou está apagando)")
    return total_no_ar, total_sumidas


async def _ler(msg_id: int):
    """A cópia lida por id no canal de cupons, ou None quando o Telegram
    não a tem. Falha de leitura sobe (nunca vira "não está lá")."""
    return await _io(lambda c: c.get_messages(_canal, ids=msg_id))


async def _apagar_mensagem(msg_id: int) -> None:
    """Publicação (_concluir_publicacao, _descartar): apagar sem prova e
    sem levantar — LIMITE conhecido, anterior a este módulo de edição: se
    o delete falhar, a cópia pode ficar no ar sem vínculo (ver o PR).
    EM CURSO do começo ao fim (_delete_em_curso). A intenção é gravada
    PENDENTE antes do delete (sem ela, não apaga) e vira FEITA com a prova;
    sem prova fica PENDENTE para a conferência — esta cópia não tem
    vínculo, então o aviso dela nunca chega ao principal de um jeito ou de
    outro."""
    with _delete_em_curso(msg_id):
        if not db_espelho_apagando(msg_id):
            return
        with contextlib.suppress(Exception):
            if saida.exclusao_provada(
                    await _io(lambda c: c.delete_messages(_canal, msg_id))):
                db_espelho_apagou(msg_id)


def _midia_copiavel(mensagem):
    """A mídia do post (foto/documento) para reuso por referência; None
    para texto puro ou prévia de link (que o Telegram gera sozinho)."""
    midia = getattr(mensagem, "media", None)
    if midia is None or type(midia).__name__ == "MessageMediaWebPage":
        return None
    return midia


def _tem_midia(mensagem) -> bool:
    return _midia_copiavel(mensagem) is not None


async def _copiar(c, principal):
    """Cópia fiel do que está no ar: texto cru + entidades de formatação
    (parse_mode=None — reprocessar markdown corromperia `_` de URLs) e a
    mídia por referência, sem novo upload."""
    midia = _midia_copiavel(principal)
    if midia is not None:
        return await c.send_file(
            _canal, midia, caption=principal.message or "",
            formatting_entities=principal.entities or None, parse_mode=None,
            force_document=False)
    return await c.send_message(
        _canal, principal.message or "",
        formatting_entities=principal.entities or None, parse_mode=None,
        link_preview=True)


# Toda operação deste módulo no Telegram passa pelo orçamento de envio de
# pipeline.saida — dono ÚNICO do _SEM_ENVIO: uma vaga por tentativa,
# FloodWait e falha de conexão esperando FORA dela.
_io = saida.operar
