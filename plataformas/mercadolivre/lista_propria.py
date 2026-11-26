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
FLUXO (sob o lock da lista de origem — nunca duas listas para uma)
═══════════════════════════════════════════════════════════════════
  1. lê a lista de origem (anônimo, `lista_origem`)
  2. registro no banco? não → cria a nossa com o item que a mensagem
                                anuncia (ou o 1º) e GRAVA já (o id
                                devolvido é a prova)
  3. inclui os itens que faltam (só acrescenta; falha de um item não
     derruba os outros — ele volta na próxima vez)
  4. o item anunciado tem de estar na nossa lista — senão, AUSENTE
     (o cliente clicaria na forminha e não a acharia)
  5. link curto: o do registro, ou o do botão Compartilhar
  6. PROVA antes de publicar (anônima): o link curto leva a
     `/social/<NOSSA tag>/lists/<NOSSA lista>`, e a página confirma a
     lista, o perfil e pelo menos um item. Sem prova, AUSENTE.

A mesma lista de origem chegando de novo (edição, repost, outro grupo)
cai no passo 3: só os itens novos entram, e o link publicado é o MESMO.
Lista nossa nunca é apagada: post antigo com link morto é pior que lista
velha no perfil.

═══════════════════════════════════════════════════════════════════
IDENTIDADE (a canônica)
═══════════════════════════════════════════════════════════════════
O link publicado é a lista inteira. A canônica — de onde sai a
identidade do post — é o PRODUTO que a mensagem anuncia, quando o
título completo de exatamente um item está no texto
(`lista_origem.item_do_texto`). Sem isso, é a lista de origem (destino
declarado pelo uuid). Assim duas mensagens com a mesma lista do dia,
uma da forminha e outra do celular, continuam DUAS ofertas.

═══════════════════════════════════════════════════════════════════
CHAVE
═══════════════════════════════════════════════════════════════════
`ML_LISTA_PROPRIA` (1/true/sim/on) liga. Desligada — o padrão —, a
lista de afiliado segue exatamente como antes: AUSENTE.
"""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from typing import Optional

import aiohttp

import medicao_desempenho
from logger import log_nrm
from plataformas.contrato import AUSENTE, Afiliacao

from . import afiliado, ajustes, cliente_listas, links, lista_origem, sessao

import database_lista_ml as banco


_NOME_MAX = 50

_LOCKS: "OrderedDict[str, asyncio.Lock]" = OrderedDict()
_LOCKS_MAX = 512


def ativo() -> bool:
    return ajustes._bruto("ML_LISTA_PROPRIA").lower() in {"1", "true", "sim", "on"}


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
    anunciado ou lista de origem), ou AUSENTE. Nunca levanta."""
    try:
        return await _converter(alvo, texto, sessao_http)
    except Exception as exc:                            # noqa: BLE001
        log_nrm.error(f"🛒 ML lista própria: erro inesperado {type(exc).__name__}")
        medicao_desempenho.motivo("lista_propria_erro")
        return AUSENTE


async def _converter(alvo: str, texto: str, sessao_http) -> object:
    par = links.lista_de(alvo)
    if par is None:
        medicao_desempenho.motivo("lista_forma")
        return AUSENTE
    perfil, origem = par
    if perfil.lower() == (afiliado.TAG or "").lower():
        log_nrm.info("🛒 ML lista própria: a lista já é nossa → não espelha")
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

        ok, reg = banco.db_lista_obter(origem)
        if not ok:
            # Sem saber se a lista já existe, criar seria arriscar duas.
            medicao_desempenho.motivo("lista_banco")
            log_nrm.error("🛒 ML lista própria: banco indisponível → não cria")
            return AUSENTE

        try:
            if reg is None:
                primeiro = anunciado or lida.itens[0]
                try:
                    nossa = await cliente_listas.criar(_nome(lida), primeiro.item_id,
                                                       credencial, geracao)
                except cliente_listas.ErroListas as exc:
                    if not 400 <= exc.status < 500:
                        raise
                    # Nome recusado (outra lista com o mesmo nome do dia):
                    # uma tentativa com sufixo da origem, e só.
                    nome = f"{_nome(lida)[:_NOME_MAX - 5]} {origem[:4]}"
                    log_nrm.info(f"🛒 ML lista própria: criar recusou ({exc}) → tenta '{nome}'")
                    nossa = await cliente_listas.criar(nome, primeiro.item_id,
                                                       credencial, geracao)
                reg = {"lista": nossa, "link": "", "itens": [primeiro.item_id]}
                if not banco.db_lista_gravar(origem, nossa, "", reg["itens"]):
                    log_nrm.error("🛒 ML lista própria: lista criada mas NÃO gravada "
                                  "— a próxima vez pode criar outra")
                log_nrm.info(f"🛒 ML lista própria criada | itens origem={len(lida.itens)}")

            ja = set(reg["itens"])
            faltam = [i for i in lida.itens if i.item_id not in ja]
            if faltam:
                aceitos = await _incluir_todos(faltam, reg["lista"], credencial, geracao)
                if aceitos:
                    ja |= aceitos
                    banco.db_lista_gravar(origem, reg["lista"], reg["link"], ja)
                log_nrm.info(f"🛒 ML lista própria: +{len(aceitos)}/{len(faltam)} itens")

            if anunciado and anunciado.item_id not in ja:
                log_nrm.warning(f"🛒 ML lista própria: o item anunciado "
                                f"{anunciado.item_id} não está na nossa lista → não publica")
                medicao_desempenho.motivo("lista_sem_anunciado")
                return AUSENTE

            link = reg["link"]
            if not link:
                link = await cliente_listas.link(reg["lista"], credencial, geracao)
                banco.db_lista_gravar(origem, reg["lista"], link, ja)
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

        if not await provar(link, reg["lista"], sessao_http):
            medicao_desempenho.motivo("lista_sem_prova")
            return AUSENTE

    item = anunciado
    canonica = links.sanitizar(item.url) if item else lista_origem.endereco(perfil, origem)
    log_nrm.info(f"🛒 ML lista própria | {link} | itens={len(ja)} | "
                 f"identidade={'produto ' + item.item_id if item else 'lista'}")
    return Afiliacao(publicada=link, canonica=canonica)
