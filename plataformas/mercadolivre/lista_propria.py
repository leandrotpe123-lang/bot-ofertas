"""
Lista própria — a lista de outro afiliado vira uma lista NOSSA.

Responsabilidade ÚNICA: dado o link de uma lista de afiliado de
terceiro (`/social/<perfil>/lists/<uuid>`), entregar o link curto de
uma lista da NOSSA conta com os mesmos itens — todos, não só um —,
para que qualquer compra feita a partir dela credite a nós.

Por que não "converter o link": o createLink recusa lista de terceiro
(error_code 111, testes_ml/FORMATOS.md). O que dá para fazer é o que o
próprio Léo faz no site: criar uma lista, incluir os itens, compartilhar.

═══════════════════════════════════════════════════════════════════
FLUXO (sob o lock da lista de origem)
═══════════════════════════════════════════════════════════════════
  1. lê a lista de origem (anônimo, `lista_origem`)
  2. nossa lista para esta origem (`_lista_da_origem`):
       sem registro   → RESERVA no banco (INSERT atômico na chave — só um
                        pedido, de qualquer processo, ganha) e só então
                        cria, já com o item anunciado (ou o 1º);
       criada e o banco falhou ao gravar o id → NÃO publica; o id fica em
                        memória e a reserva impede outra criação; a
                        próxima passagem completa o registro;
       reserva sem lista (criação interrompida, inclusive por reinício)
                      → NÃO cria outra até a reserva vencer
                        (ML_LISTA_RESERVA_H, 24 h); depois retoma;
       recusa DEFINITIVA do servidor (4xx, credencial, disjuntor) → libera
                        a reserva; resposta AMBÍGUA (rede, 5xx, 2xx sem
                        id) → mantém: a lista pode existir.
  3. link: o do registro, ou o do Compartilhar (falha ao GRAVAR o link
     não impede publicar — o Compartilhar devolve o mesmo depois)
  4. itens: banco ∪ o que a NOSSA lista pública mostra; inclui só os que
     faltam (falha ao gravar itens não gera inclusão repetida)
  5. o item anunciado tem de estar na nossa lista — senão, AUSENTE
  6. PROVA antes de publicar (anônima): o link curto leva a
     `/social/<NOSSA tag>/lists/<NOSSA lista>`, e a página confirma a
     lista, o perfil e pelo menos um item. Sem prova, AUSENTE.

Lista nossa nunca é apagada: post antigo com link morto é pior que lista
velha no perfil. Um processo só (o worker é uma réplica — CLAUDE.md §1);
o lock é do processo e a reserva no banco protege também entre processos.

═══════════════════════════════════════════════════════════════════
IDENTIDADE (a canônica)
═══════════════════════════════════════════════════════════════════
O link publicado é a lista inteira. A canônica — de onde sai a
identidade do post — é, nesta ordem:
  · o PRODUTO anunciado (título completo de exatamente um item no texto);
  · a OFERTA individual cujo produto não foi reconhecido (um único preço
    no texto): a lista + a marca do texto (`lista_origem.oferta_individual`);
  · a LISTA (mensagem genérica: nenhum preço ou vários).
Duas mensagens com a mesma lista do dia, de produtos diferentes, nunca
viram uma oferta só.

═══════════════════════════════════════════════════════════════════
CHAVE `ML_LISTA_PROPRIA`
═══════════════════════════════════════════════════════════════════
  vazia (padrão) → a lista de afiliado segue AUSENTE, como antes;
  validar        → faz tudo (cria, inclui, link, prova) e NÃO publica:
                   valida a conta real sem mexer no canal;
  1 / publicar   → publica.
"""
from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from typing import Dict, Optional

import aiohttp

import medicao_desempenho
from logger import log_nrm
from plataformas.contrato import AUSENTE, Afiliacao

from . import afiliado, ajustes, cliente_listas, links, lista_origem, sessao

import database_lista_ml as banco


_NOME_MAX = 50
_ESPERAS_GRAVAR = (0.2, 0.5)
_RESERVA_VALIDADE_S = ajustes.numero("ML_LISTA_RESERVA_H", 24) * 3600

# origem → id da lista criada NESTE processo cujo registro o banco
# recusou. A reserva no banco impede outra criação; isto completa o
# registro quando o banco voltar, sem perguntar ao Mercado Livre.
_PENDENTES: Dict[str, str] = {}

_LOCKS: "OrderedDict[str, asyncio.Lock]" = OrderedDict()
_LOCKS_MAX = 512


def modo() -> str:
    """"" desligada · "validar" faz tudo e não publica · "publicar"."""
    valor = ajustes._bruto("ML_LISTA_PROPRIA").lower()
    if valor in {"1", "true", "sim", "on", "publicar"}:
        return "publicar"
    if valor in {"validar", "teste"}:
        return "validar"
    return ""


def ativo() -> bool:
    return modo() != ""


def _lock(origem: str) -> asyncio.Lock:
    trava = _LOCKS.get(origem)
    if trava is None:
        trava = asyncio.Lock()
        _LOCKS[origem] = trava
        while len(_LOCKS) > _LOCKS_MAX:
            antigo, t = next(iter(_LOCKS.items()))
            if t.locked():
                break
            _LOCKS.popitem(last=False)
    _LOCKS.move_to_end(origem)
    return trava


def _nome(lida: lista_origem.ListaLida) -> str:
    nome = " ".join((lida.nome or "").split())[:_NOME_MAX]
    return nome or f"Ofertas {lida.lista_id[:8]}"


async def _incluir_todos(faltam, lista_id: str, credencial, geracao: int) -> set:
    """Inclui os itens UM POR VEZ; devolve os que o servidor ACEITOU.

    Em sequência de propósito: sem rajada na conta do afiliado. Item
    recusado (4xx) não impede os outros — volta na próxima vez.
    Credencial recusada ou disjuntor param tudo, sem insistir."""
    aceitos: set = set()
    for item in faltam:
        try:
            await cliente_listas.incluir(lista_id, item.item_id, credencial, geracao)
            aceitos.add(item.item_id)
        except (cliente_listas.ListasRecusadas, cliente_listas.DisjuntorListas):
            break
        except cliente_listas.ErroListas as exc:
            log_nrm.info(f"🛒 ML lista própria: item {item.item_id} não entrou ({exc})")
    return aceitos


_PROVA_TENTATIVAS = 2
_PROVA_ESPERA_S = ajustes.numero("ML_LISTA_PROVA_ESPERA_S", 2)


async def provar(link: str, lista_id: str, sessao_http: aiohttp.ClientSession) -> bool:
    """O link curto é NOSSO e leva à NOSSA lista, com itens? Anônimo.

    O link que leva a OUTRO lugar reprova na hora. Página que ainda não
    mostra a lista (recém-criada) tem uma segunda leitura."""
    for tentativa in range(1, _PROVA_TENTATIVAS + 1):
        veredito = await _provar_uma(link, lista_id, sessao_http)
        if veredito is not None:
            return veredito
        if tentativa < _PROVA_TENTATIVAS:
            await asyncio.sleep(_PROVA_ESPERA_S)
    return False


async def _provar_uma(link: str, lista_id: str, sessao_http) -> Optional[bool]:
    """True / False definitivos; None = página ainda não confirma."""
    final, props = await lista_origem.ler_pagina(link, sessao_http)
    if not final:
        return None                                     # rede: tenta de novo
    par = links.lista_de(final)
    tag = (afiliado.TAG or "").lower()
    if par is None or not tag or par[0].lower() != tag or par[1] != lista_id:
        log_nrm.error("🛒 ML lista própria: o link NÃO leva à nossa lista → não publica")
        return False
    if (props is None or str(props.get("listId") or "").lower() != lista_id
            or str(props.get("profilePath") or "").lower() != tag):
        log_nrm.warning("🛒 ML lista própria: página não confirma a nossa lista")
        return None
    try:
        total = int(props.get("totalItems") or 0)
    except (TypeError, ValueError):
        total = 0
    if total < 1:
        log_nrm.warning("🛒 ML lista própria: nossa lista ainda aparece vazia")
        return None
    return True


async def converter(alvo: str, texto: str, sessao_http: aiohttp.ClientSession) -> object:
    """Afiliacao(publicada = link da NOSSA lista, canonica = produto
    anunciado ou lista de origem), ou AUSENTE. Nunca levanta.

    No modo `validar` faz TUDO (lê, cria, inclui, pede o link, prova) e
    devolve AUSENTE: a mensagem segue descartada como antes, e o log diz
    se a conta aceitou cada passo."""
    try:
        resultado = await _converter(alvo, texto, sessao_http)
    except Exception as exc:                            # noqa: BLE001
        log_nrm.error(f"🛒 ML lista própria: erro inesperado {type(exc).__name__}")
        medicao_desempenho.motivo("lista_propria_erro")
        return AUSENTE
    if modo() == "validar":
        if resultado is not AUSENTE:
            log_nrm.info(f"🛒 ML lista própria [VALIDAÇÃO] ok | {resultado.publicada} | "
                         f"canônica={resultado.canonica} — não publica (modo validar)")
        medicao_desempenho.motivo("lista_validacao")
        return AUSENTE
    return resultado


async def _gravar(origem: str, lista: str, link: str, itens) -> bool:
    """Grava com novas tentativas curtas: o SQLite já espera o lock
    (busy_timeout); isto cobre a falha passageira que sobra."""
    for espera in _ESPERAS_GRAVAR:
        if banco.db_lista_gravar(origem, lista, link, itens):
            return True
        await asyncio.sleep(espera)
    return banco.db_lista_gravar(origem, lista, link, itens)


def _definitiva(exc: Exception) -> bool:
    """O servidor RECUSOU a criação (nada foi criado)? Disjuntor e
    credencial recusada nem chegaram a criar; 4xx é recusa. Rede, 5xx e
    resposta 2xx sem id são AMBÍGUOS: a lista pode existir."""
    if isinstance(exc, (cliente_listas.DisjuntorListas, cliente_listas.ListasRecusadas)):
        return True
    status = getattr(exc, "status", 0)
    return 400 <= status < 500


async def _criar(origem: str, lida, primeiro, credencial, geracao: int) -> str:
    """Pede a lista ao Mercado Livre (nome do dia; recusado → uma vez com
    sufixo). Levanta ErroListas (e filhas) se não conseguiu."""
    try:
        return await cliente_listas.criar(_nome(lida), primeiro.item_id, credencial, geracao)
    except cliente_listas.ErroListas as exc:
        if isinstance(exc, (cliente_listas.DisjuntorListas, cliente_listas.ListasRecusadas)) \
                or not 400 <= exc.status < 500:
            raise
        nome = f"{_nome(lida)[:_NOME_MAX - 5]} {origem[:4]}"
        log_nrm.info(f"🛒 ML lista própria: criar recusou ({exc}) → tenta '{nome}'")
        return await cliente_listas.criar(nome, primeiro.item_id, credencial, geracao)


async def _lista_da_origem(origem: str, lida, anunciado, credencial, geracao: int):
    """O registro {lista, link, itens} da nossa lista para esta origem —
    criando-a se preciso —, ou None (não publica).

    ESTADOS do registro no banco:
      sem linha       → reserva (INSERT atômico) e cria;
      lista vazia     → reserva de OUTRA criação, em andamento ou
                        interrompida: NÃO cria outra. Se a lista foi criada
                        NESTE processo e só o banco falhou, completa o
                        registro com o id guardado em memória. Reserva
                        vencida (ML_LISTA_RESERVA_H) é retomada;
      lista preenchida→ segue com ela."""
    ok, reg = banco.db_lista_obter(origem)
    if not ok:
        medicao_desempenho.motivo("lista_banco")
        log_nrm.error("🛒 ML lista própria: banco indisponível → não cria")
        return None
    if reg is not None and reg["lista"]:
        return reg

    reservado = False
    if reg is not None:                                 # reserva sem lista
        pendente = _PENDENTES.get(origem)
        if pendente:
            if not await _gravar(origem, pendente, "", []):
                log_nrm.error("🛒 ML lista própria: banco ainda falha — registro pendente")
                medicao_desempenho.motivo("lista_banco")
                return None
            _PENDENTES.pop(origem, None)
            log_nrm.info("🛒 ML lista própria: registro pendente completado")
            return {"lista": pendente, "link": "", "itens": [], "ts": reg["ts"]}
        idade = time.time() - reg["ts"]
        if idade < _RESERVA_VALIDADE_S:
            log_nrm.error(f"🛒 ML lista própria: reserva sem lista há {int(idade)}s "
                          f"(criação em andamento ou interrompida) → não cria outra")
            medicao_desempenho.motivo("lista_reservada")
            return None
        if not banco.db_lista_retomar(origem, reg["ts"]):
            medicao_desempenho.motivo("lista_reservada")
            return None
        log_nrm.warning("🛒 ML lista própria: reserva vencida retomada — se a criação "
                        "anterior chegou ao Mercado Livre, sobra uma lista sem uso")
        reservado = True

    if not reservado and not banco.db_lista_reservar(origem):
        log_nrm.warning("🛒 ML lista própria: não reservou (outra criação ou banco) → não cria")
        medicao_desempenho.motivo("lista_reservada")
        return None

    primeiro = anunciado or lida.itens[0]
    try:
        nossa = await _criar(origem, lida, primeiro, credencial, geracao)
    except cliente_listas.ErroListas as exc:
        if _definitiva(exc):
            if not banco.db_lista_liberar(origem):
                log_nrm.error("🛒 ML lista própria: criação recusada e reserva NÃO liberada "
                              "— a origem fica bloqueada até vencer")
        else:
            log_nrm.error(f"🛒 ML lista própria: criação AMBÍGUA ({exc}) — reserva mantida, "
                          f"nada será criado para esta origem até vencer")
        raise

    if not await _gravar(origem, nossa, "", [primeiro.item_id]):
        _PENDENTES[origem] = nossa
        log_nrm.error("🛒 ML lista própria: lista CRIADA mas o banco falhou — não publica; "
                      "o id fica em memória e a reserva impede outra criação")
        medicao_desempenho.motivo("lista_banco")
        return None
    log_nrm.info(f"🛒 ML lista própria criada | itens origem={len(lida.itens)}")
    return {"lista": nossa, "link": "", "itens": [primeiro.item_id], "ts": time.time()}


async def _converter(alvo: str, texto: str, sessao_http) -> object:
    par = links.lista_de(alvo)
    if par is None:
        medicao_desempenho.motivo("lista_forma")
        return AUSENTE
    perfil, origem = par
    tag = afiliado.TAG or ""
    if not tag or perfil.lower() == tag.lower():
        log_nrm.info("🛒 ML lista própria: a lista já é nossa (ou sem tag) → não espelha")
        medicao_desempenho.motivo("lista_ja_nossa")
        return AUSENTE

    if not sessao.disponivel():
        medicao_desempenho.motivo("sem_credencial")
        return AUSENTE
    try:
        credencial = sessao.carregar()
    except (sessao.SessaoExpirada, sessao.SessaoAusente):
        medicao_desempenho.motivo("sem_credencial")
        return AUSENTE
    geracao = sessao.geracao()

    async with _lock(origem):
        lida = await lista_origem.ler(perfil, origem, sessao_http)
        if lida is None or not lida.itens:
            medicao_desempenho.motivo("lista_ilegivel")
            log_nrm.info("🛒 ML lista própria: lista de origem ilegível ou vazia")
            return AUSENTE
        if lida.total > len(lida.itens):
            log_nrm.info(f"🛒 ML lista própria: origem tem {lida.total}, "
                         f"espelho com {len(lida.itens)} (teto)")

        # O item que a mensagem anuncia TEM de estar na nossa lista: é
        # o que o cliente vai procurar quando clicar. Ele abre a lista
        # (a criação com 1 item é a chamada provada), e sem ele na
        # lista não se publica.
        anunciado = lista_origem.item_do_texto(texto, lida.itens)

        try:
            reg = await _lista_da_origem(origem, lida, anunciado, credencial, geracao)
            if reg is None:
                return AUSENTE
            lista = reg["lista"]

            # Link: o do registro, ou o do Compartilhar. Falha ao GRAVAR
            # o link não impede publicar: é propriedade da lista e o
            # Compartilhar devolve o mesmo na próxima vez.
            link = reg["link"]
            if not link:
                link = await cliente_listas.link(lista, credencial, geracao)
                if not await _gravar(origem, lista, link, reg["itens"]):
                    log_nrm.warning("🛒 ML lista própria: link não gravado — pedido de novo depois")

            # Itens: o que o banco registra UNIDO ao que a lista pública
            # mostra. Falha ao gravar itens não gera inclusão repetida — a
            # leitura pública os mostra na próxima vez.
            conhecidos = set(reg["itens"])
            nossa_lida = await lista_origem.ler(tag, lista, sessao_http)
            if nossa_lida is not None:
                conhecidos |= {i.item_id for i in nossa_lida.itens}
            faltam = [i for i in lida.itens if i.item_id not in conhecidos]
            if faltam:
                aceitos = await _incluir_todos(faltam, lista, credencial, geracao)
                conhecidos |= aceitos
                log_nrm.info(f"🛒 ML lista própria: +{len(aceitos)}/{len(faltam)} itens")
            if conhecidos != set(reg["itens"]):
                if not await _gravar(origem, lista, link, conhecidos):
                    log_nrm.warning("🛒 ML lista própria: itens não gravados — a leitura "
                                    "pública os reconhece na próxima vez")
        except cliente_listas.DisjuntorListas as exc:
            log_nrm.info(f"🛒 ML lista própria: chamadas suspensas ({exc})")
            medicao_desempenho.motivo("disjuntor")
            return AUSENTE
        except cliente_listas.ListasRecusadas as exc:
            log_nrm.error(f"🛒 ML lista própria: credencial recusada na API de listas ({exc})")
            medicao_desempenho.motivo("credencial_recusada")
            return AUSENTE
        except cliente_listas.ErroListas as exc:
            log_nrm.warning(f"🛒 ML lista própria: falhou ({exc})")
            medicao_desempenho.motivo("falha_afiliado")
            return AUSENTE

        if anunciado and anunciado.item_id not in conhecidos:
            log_nrm.warning(f"🛒 ML lista própria: o item anunciado "
                            f"{anunciado.item_id} não está na nossa lista → não publica")
            medicao_desempenho.motivo("lista_sem_anunciado")
            return AUSENTE

        if not await provar(link, lista, sessao_http):
            medicao_desempenho.motivo("lista_sem_prova")
            return AUSENTE

    # IDENTIDADE: produto reconhecido > oferta individual não reconhecida
    # (marca do texto) > mensagem genérica (a lista).
    if anunciado:
        canonica, ident = links.sanitizar(anunciado.url), f"produto {anunciado.item_id}"
    else:
        marca = lista_origem.oferta_individual(texto) or ""
        canonica = lista_origem.endereco(perfil, origem, marca)
        ident = f"oferta {marca}" if marca else "lista"
    log_nrm.info(f"🛒 ML lista própria | {link} | itens={len(conhecidos)} | identidade={ident}")
    return Afiliacao(publicada=link, canonica=canonica)
