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
  1. lê a lista de origem (anônimo, `lista_origem`). Só lista lida
     INTEIRA segue: total conhecido (página ou JSON), todos os produtos
     distintos lidos, nenhum repetido, nenhum a mais, nenhum ilegível,
     nada além do teto (ML_LISTA_MAX_ITENS, 100). Fora disso nada é
     criado, incluído ou publicado (validar diz INCOMPLETA e o motivo)
  1b. lista de UM produto → link do PRODUTO, sem criar lista: o Mercado
     Livre não deixa lista de 1 produto ser pública (produção, 27/11:
     "Pública" e "Compartilhar" vêm desabilitados) — e ela É o produto.
     Converte-se o link do item como qualquer link de produto (quem
     converte é afiliacao, pelo `produto`); identidade = o produto
  2. nossa lista para esta origem (`_lista_da_origem`):
       sem registro   → RESERVA no banco (INSERT atômico na chave — só um
                        pedido, de qualquer processo, ganha) e só então
                        cria, já com o item anunciado (ou o 1º);
       criada e o banco falhou ao gravar o id → NÃO publica; o id fica em
                        memória e a reserva impede outra criação; a
                        próxima passagem completa o registro;
       reserva sem lista (criação interrompida, ambígua, reinício)
                      → NUNCA cria outra por conta própria, nem com o
                        tempo. Sai só por reconciliação: id na memória
                        deste processo; ML_LISTA_ADOTAR=<origem>=<lista>
                        (o servidor confirma que a lista é nossa antes);
                        ML_LISTA_LIBERAR=<origem>[@código] (o dono afirma
                        que não existe; cada autorização é consumida no
                        banco e vale uma vez, para sempre);
       recusa DEFINITIVA do servidor (4xx, credencial, disjuntor) À
                        RESERVA NOVA desta passagem → libera; resposta
                        AMBÍGUA (rede, 5xx, 2xx sem id) → mantém.
  2b. lista do registro que SUMIU (apagada no app): 404 nos detalhes duas
     vezes → o registro é liberado e outra lista é criada (lista ainda não
     pública: na hora; já pública que não abre mais: na próxima passagem).
     Um 404 solto, ou outro erro, não apaga nada
  3. (lista ainda não pública) inclui ANTES o que o registro não confirma
     — o ML não oferece "pública" para lista de 1 produto, e ela nasce
     com 1; depois:
     PÚBLICA, antes do Compartilhar — como o botão do site faz com lista
     privada (o Mercado Livre cria a lista PRIVADA: o link levaria quem
     clica ao índice do perfil, e a página pública não mostraria os itens
     incluídos depois). Uma vez por lista: o fato só é gravado depois de
     o servidor aceitar, e o bot nunca desfaz uma escolha posterior do
     dono (lista que voltou a ser privada não abre → não publica). Não
     ficou pública → não compartilha nem publica (validar: INCOMPLETA).
     ATRASO (produção, 27/11 19:16:14 → 19:16:16): logo depois de incluir,
     o ML ainda diz "Pública: disabled" e habilita segundos depois. Com
     itens incluídos NESTA passagem, "disabled" é relido com espera
     CRESCENTE até ~10 s (_PUBLICA_ESPERAS) antes de desistir
  3b. link: o do registro, ou o do Compartilhar (falha ao GRAVAR o link
     não impede publicar — o Compartilhar devolve o mesmo depois)
  4. itens: a VERDADE é a NOSSA lista pública. Lê; inclui só o que não
     aparece; o que a API aceitou é relido com espera CRESCENTE até ~30 s
     (_CONFIRMA_ESPERAS) até aparecer — meli.la/1AoXPNh (28/11 00:17:01 →
     00:17:06): três releituras de 2 s não bastavam.
     Lista pública ilegível → não inclui nem publica. Relatório: COMPLETA
     n/n ou INCOMPLETA com recusados pelo ML, pendentes e não vistos.
  5. POLÍTICA: publica só quando TODO item esperado aparece na lista
     pública, exceto os RECUSADOS pelo ML (4xx: indisponível — ficam fora,
     com aviso; exigi-los travaria a lista para sempre). Pendente ou
     aceito-mas-não-visto → não publica agora. O item anunciado tem de
     aparecer — senão, AUSENTE
  6. PROVA antes de publicar (anônima): o link curto leva a
     `/social/<NOSSA tag>/lists/<NOSSA lista>`, e a página confirma a
     lista, o perfil e pelo menos um item. Sem prova, AUSENTE.

TRANSITÓRIO: quando a passagem não publica por um motivo que passa
sozinho — aceito e ainda não visto, "Pública" ainda desabilitada depois
de incluir, ou o ML pedindo espera (408/425/429) — ela o declara
(`transitorio.pedir`); a mensagem que terminar sem link ganha UMA nova
passagem pelo ponto de entrada (pipeline.reinjecao). Nada aqui publica
por conta disso: a passagem seguinte exige as mesmas provas.

ESPERA × LANE: estas esperas acontecem DENTRO da passagem, e a lane é
sequencial por fonte — enquanto uma mensagem espera, a fonte dela
espera junto (as outras fontes não). Por isso as esperas só acontecem
logo depois de uma inclusão desta passagem, param no primeiro sinal do
servidor e têm teto (ML_LISTA_PUBLICA_TETO_S, ML_LISTA_CONFIRMA_TETO_S);
o atraso maior que o teto é da reinjeção, fora da lane.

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
  validar        → faz tudo (cria, torna pública, inclui, link, prova) e
                   NÃO publica;
                   registra "[VALIDAÇÃO] COMPLETA n/n" ou "INCOMPLETA …"
                   (só é completa com TODOS os itens esperados, até o
                   teto, VISTOS na nossa lista pública);
  1 / publicar   → publica.
"""
from __future__ import annotations

import asyncio
import re
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Dict, Optional

import aiohttp

import medicao_desempenho
from logger import log_nrm
from plataformas.contrato import AUSENTE, Afiliacao

from . import afiliado, ajustes, cliente_listas, links, lista_origem, sessao

import database_lista_ml as banco
import transitorio


_NOME_MAX = 50
_ESPERAS_GRAVAR = (0.2, 0.5)

# Toda espera do ATRASO do Mercado Livre passa por aqui (os testes a
# registram sem dormir).
_dormir = asyncio.sleep


def _esperas_crescentes(primeira: float, teto: float) -> tuple:
    """Esperas que dobram a partir de `primeira` e somam exatamente
    `teto`; a sobra menor que a última espera entra nela (a sequência
    nunca decresce). primeira ou teto ≤ 0 → nenhuma espera."""
    esperas, proxima = [], float(primeira)
    while proxima > 0 and sum(esperas) + proxima < teto:
        esperas.append(proxima)
        proxima *= 2
    resto = teto - sum(esperas)
    if proxima > 0 and resto > 0:
        if esperas and resto < esperas[-1]:
            esperas[-1] += resto
        else:
            esperas.append(resto)
    return tuple(round(e, 3) for e in esperas)


# "Pública" desabilitada logo depois de incluir (27/11 19:16:14 → 19:16:16):
# 0,5 + 1 + 2 + 6,5 = 10 s.
_PUBLICA_ESPERAS = _esperas_crescentes(0.5, ajustes.numero("ML_LISTA_PUBLICA_TETO_S", 10))

# origem → id da lista criada NESTE processo cujo registro o banco
# recusou. A reserva no banco impede outra criação; isto completa o
# registro quando o banco voltar, sem perguntar ao Mercado Livre.
_PENDENTES: Dict[str, str] = {}
_AVISADAS: set = set()           # origem bloqueada: o ERROR sai uma vez por processo

_LOCKS: "OrderedDict[str, asyncio.Lock]" = OrderedDict()
_LOCKS_MAX = 512

_RE_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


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


_RE_AUTORIZACAO = re.compile(r"^[0-9a-z_.:-]{1,40}$")


def _liberar_pedido() -> Dict[str, list]:
    """ML_LISTA_LIBERAR=<origem>[@<código>][,…] — o dono afirma que a lista
    da reserva NÃO existe (ou que a apagou). Cada par origem+código é UMA
    autorização, consumida no banco na primeira vez que libera — vale uma
    vez para sempre, mesmo com a variável ainda posta e depois de
    reinícios. Para liberar de novo a mesma origem, outro código
    (ex.: <origem>@2). Sem código vale "1". Formas inválidas: ignoradas."""
    pedidos: Dict[str, list] = {}
    for parte in ajustes._bruto("ML_LISTA_LIBERAR").split(","):
        origem, _, codigo = parte.strip().lower().partition("@")
        origem, codigo = origem.strip(), (codigo.strip() or "1")
        if _RE_UUID.match(origem) and _RE_AUTORIZACAO.match(codigo):
            pedidos.setdefault(origem, []).append(codigo)
    return pedidos


def _adotar_pedido() -> Dict[str, str]:
    """ML_LISTA_ADOTAR=<origem>=<nossa lista>[,…] — o dono indica a lista
    que EXISTE para a reserva. Só vale depois de o servidor confirmar."""
    pares = {}
    for par in ajustes._bruto("ML_LISTA_ADOTAR").split(","):
        origem, _, lista = par.strip().lower().partition("=")
        if _RE_UUID.match(origem.strip()) and _RE_UUID.match(lista.strip()):
            pares[origem.strip()] = lista.strip()
    return pares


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


@dataclass(frozen=True)
class Inclusao:
    aceitos: frozenset      # o servidor aceitou (2xx)
    recusados: frozenset    # o servidor RECUSOU o item de vez (400/409/410/422):
                            # indisponível etc. — cliente_listas.recusa_definitiva
    pendentes: frozenset    # não entraram por falha passageira, indeterminada ou
                            # parada (408/425/429, outros 4xx, 5xx, rede, credencial,
                            # disjuntor): voltam na próxima passagem


async def _incluir_todos(faltam, lista_id: str, credencial, geracao: int) -> Inclusao:
    """Inclui os itens UM POR VEZ (sem rajada na conta) e diz o destino
    de cada um. Credencial recusada, disjuntor e erro TRANSITÓRIO
    (408/425/429: o ML pediu para esperar) param tudo: o item e o que não
    foi tentado ficam pendentes para a próxima passagem."""
    aceitos, recusados, pendentes = set(), set(), set()
    parou = False
    for item in faltam:
        if parou:
            pendentes.add(item.item_id)
            continue
        try:
            await cliente_listas.incluir(lista_id, item.item_id, credencial, geracao)
            aceitos.add(item.item_id)
        except (cliente_listas.ListasRecusadas, cliente_listas.DisjuntorListas):
            pendentes.add(item.item_id)
            parou = True
        except cliente_listas.ErroListas as exc:
            # Só recusa DEFINITIVA tira o item; 429, 408, 404… é pendente:
            # tratá-los como recusa encolheria a lista à toa (revisão do !20).
            if cliente_listas.recusa_definitiva(exc.status):
                recusados.add(item.item_id)
            else:
                pendentes.add(item.item_id)
                if exc.status in cliente_listas.TRANSITORIOS:
                    parou = True                # o ML pediu para esperar: nada mais agora
                    transitorio.pedir("http_transitorio")
            log_nrm.info(f"🛒 ML lista própria: item {item.item_id} não entrou ({exc})")
    return Inclusao(frozenset(aceitos), frozenset(recusados), frozenset(pendentes))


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


async def converter(alvo: str, texto: str, sessao_http: aiohttp.ClientSession,
                    produto=None) -> object:
    """Afiliacao(publicada = link da NOSSA lista, canonica = produto
    anunciado / oferta / lista de origem), ou AUSENTE. Nunca levanta.

    No modo `validar` faz TUDO (lê, cria, torna pública, inclui, pede o
    link, confere, prova), registra o relatório de completude e devolve
    AUSENTE: a mensagem segue descartada como antes."""
    try:
        resultado = await _converter(alvo, texto, sessao_http, produto)
    except Exception as exc:                            # noqa: BLE001
        log_nrm.error(f"🛒 ML lista própria: erro inesperado {type(exc).__name__}")
        medicao_desempenho.motivo("lista_propria_erro")
        return AUSENTE
    if modo() == "validar":
        medicao_desempenho.motivo("lista_validacao")
        return AUSENTE
    return resultado


def _publica_bloqueada(det) -> bool:
    """O servidor declara a opção "pública" e a DESABILITA (e a lista
    ainda não é pública)."""
    if det is None or cliente_listas.ja_publica(det):
        return False
    valor, desabilitada, _ = cliente_listas.opcao_publica(det)
    return valor is not None and desabilitada


async def _aguardar_publica(lista: str, det, credencial, geracao: int):
    """Itens incluídos AGORA e "Pública" desabilitada: o ML ainda não
    refletiu a inclusão (27/11: 19:16:14 disabled, 19:16:16 enabled).
    Relê os detalhes com espera CRESCENTE até o teto; para no primeiro
    sinal de que habilitou (ou de que já é pública). Devolve os últimos
    detalhes lidos. Erro de leitura para de esperar e fica com os que
    havia; disjuntor e credencial recusada sobem."""
    esperou = 0.0
    for espera in _PUBLICA_ESPERAS:
        if not _publica_bloqueada(det):
            break
        await _dormir(espera)
        esperou += espera
        try:
            det = await cliente_listas.detalhes(lista, credencial, geracao)
        except (cliente_listas.DisjuntorListas, cliente_listas.ListasRecusadas):
            raise
        except cliente_listas.ErroListas as exc:
            log_nrm.warning(f"🛒 ML lista própria: releitura dos detalhes falhou ({exc}) "
                            f"— fica a leitura anterior")
            if exc.status in cliente_listas.TRANSITORIOS:
                transitorio.pedir("http_transitorio")
            break
    if esperou:
        estado = "continua desabilitada" if _publica_bloqueada(det) else "liberou"
        log_nrm.info(f"🛒 ML lista própria: 'Pública' desabilitada logo depois de incluir — "
                     f"esperou {esperou:.1f}s: {estado} | "
                     f"{cliente_listas.resumo_privacidade(det)}")
    return det


async def _tornar_publica(origem: str, lista: str, credencial, geracao: int,
                          validar: bool, recem: bool = False) -> bool:
    """Torna a NOSSA lista pública e registra o fato. False = não ficou
    pública (já registrado no log); disjuntor e credencial recusada sobem
    para o tratamento comum.

    Como o menu do site: lê os detalhes da lista (o servidor declara as
    opções de privacidade), registra tudo no log ([SONDA]) e manda o
    valor da opção "pública" que o servidor declarou. Já pública → só
    registra o fato. Opção desabilitada → nem tenta: registra o motivo
    dado pelo servidor — exceto logo depois de incluir (`recem`): aí é
    atraso do ML e se espera (`_aguardar_publica`) antes de desistir."""
    det, falha, falha_status = None, "", 0
    try:
        det = await cliente_listas.detalhes(lista, credencial, geracao)
        log_nrm.info(f"🛒 ML lista própria [SONDA] privacidade da nossa lista: "
                     f"{cliente_listas.resumo_privacidade(det)}")
    except (cliente_listas.DisjuntorListas, cliente_listas.ListasRecusadas):
        raise
    except cliente_listas.ErroListas as exc:
        log_nrm.warning(f"🛒 ML lista própria [SONDA] detalhes da nossa lista falharam ({exc})")
        falha_status = exc.status
        falha = ("a nossa lista não existe mais no Mercado Livre (HTTP 404)" if exc.status == 404
                 else f"detalhes da nossa lista indisponíveis ({exc})")
    if recem:
        det = await _aguardar_publica(lista, det, credencial, geracao)
    if det is not None and cliente_listas.ja_publica(det):
        # Já pública (ex.: o dono compartilhou no app): o servidor confirma
        # — não se pede de novo; só se registra o fato.
        if not banco.db_lista_marcar_publica(origem, lista):
            log_nrm.warning("🛒 ML lista própria: já é pública, mas o banco não registrou "
                            "— a próxima passagem confirma de novo")
        log_nrm.info("🛒 ML lista própria: nossa lista JÁ é PÚBLICA (detalhes do servidor)")
        return True
    valor, desabilitada, motivo = cliente_listas.opcao_publica(det or {})
    # Desabilitada mesmo depois de esperar o atraso: passa sozinho (a
    # próxima passagem a encontra habilitada) — o pedido é transitório.
    atrasada = recem and _publica_bloqueada(det)
    try:
        # Como o site: só se pede a opção que o servidor DECLARA e
        # habilita. Sem detalhes, ou sem a opção, nada é pedido.
        if det is None:
            raise cliente_listas.ListaNaoPublica(f"{falha} — nada é pedido sem a opção do servidor")
        if valor is None:
            raise cliente_listas.ListaNaoPublica("o servidor não declarou a opção 'pública' "
                                                 "para esta lista — nada é pedido")
        if desabilitada:
            raise cliente_listas.ListaNaoPublica(
                f"o Mercado Livre não oferece 'pública' para esta lista — {motivo or 'sem motivo'}")
        await cliente_listas.tornar_publica(lista, credencial, geracao, valor=valor)
    except (cliente_listas.DisjuntorListas, cliente_listas.ListasRecusadas):
        raise
    except cliente_listas.ErroListas as exc:
        if atrasada:
            transitorio.pedir("publica_desabilitada")
        elif (falha_status or exc.status) in cliente_listas.TRANSITORIOS:
            transitorio.pedir("http_transitorio")
        if validar:
            log_nrm.info(f"🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | a nossa lista não ficou "
                         f"pública ({exc}) | nada compartilhado nem publicado")
        log_nrm.warning(f"🛒 ML lista própria: a nossa lista NÃO ficou pública ({exc}) "
                        f"→ não compartilha nem publica")
        medicao_desempenho.motivo("lista_privada")
        return False
    if not banco.db_lista_marcar_publica(origem, lista):
        log_nrm.warning("🛒 ML lista própria: tornada pública, mas o banco não registrou "
                        "— a próxima passagem confirma de novo")
    log_nrm.info("🛒 ML lista própria: nossa lista PÚBLICA")
    return True


async def _gravar(origem: str, lista: str, link: str, itens) -> bool:
    """Grava com novas tentativas curtas: o SQLite já espera o lock
    (busy_timeout); isto cobre a falha passageira que sobra."""
    for espera in _ESPERAS_GRAVAR:
        if banco.db_lista_gravar(origem, lista, link, itens):
            return True
        await asyncio.sleep(espera)
    return banco.db_lista_gravar(origem, lista, link, itens)


def _definitiva(exc: Exception) -> bool:
    """O servidor RECUSOU a criação pedida AGORA (nada foi criado por ELA)?
    Disjuntor e credencial recusada nem chegaram a criar; recusa
    DEFINITIVA (400/409/410/422) é recusa. Todo o resto — 408/425/429,
    outros 4xx, rede, 5xx, 2xx sem id — é AMBÍGUO: a reserva fica.
    Vale só para a reserva NOVA desta passagem — nunca diz nada sobre uma
    tentativa anterior."""
    if isinstance(exc, (cliente_listas.DisjuntorListas, cliente_listas.ListasRecusadas)):
        return True
    return cliente_listas.recusa_definitiva(getattr(exc, "status", 0))


async def _criar(origem: str, lida, primeiro, credencial, geracao: int) -> str:
    """Pede a lista ao Mercado Livre (nome do dia; RECUSA DEFINITIVA → uma
    vez com sufixo; 429/408 e outros nunca tentam outro nome). Levanta
    ErroListas (e filhas) se não conseguiu."""
    try:
        return await cliente_listas.criar(_nome(lida), primeiro.item_id, credencial, geracao)
    except cliente_listas.ErroListas as exc:
        if isinstance(exc, (cliente_listas.DisjuntorListas, cliente_listas.ListasRecusadas)) \
                or not cliente_listas.recusa_definitiva(exc.status):
            raise
        nome = f"{_nome(lida)[:_NOME_MAX - 5]} {origem[:4]}"
        log_nrm.info(f"🛒 ML lista própria: criar recusou ({exc}) → tenta '{nome}'")
        return await cliente_listas.criar(nome, primeiro.item_id, credencial, geracao)


async def _reconciliar(origem: str, reg: dict, credencial, geracao: int):
    """Reserva SEM lista (criação em andamento, interrompida ou ambígua).
    NUNCA cria outra por conta própria. Saídas, nesta ordem:
      · o id está na memória deste processo (só o banco falhou) → completa;
      · ML_LISTA_ADOTAR indica a lista desta origem → o servidor confirma que
        ela é NOSSA (pede o link dela) e só então ela é adotada;
      · ML_LISTA_LIBERAR traz uma autorização AINDA NÃO USADA para esta
        origem → libera consumindo-a no banco (uma vez, para sempre) e a
        passagem segue como se fosse nova: devolve "LIVRE";
      · senão → bloqueada (None), com ERROR uma vez por processo dizendo
        como destravar.
    Devolve o registro, "LIVRE" ou None."""
    pendente = _PENDENTES.get(origem)
    if pendente:
        if not await _gravar(origem, pendente, "", []):
            log_nrm.error("🛒 ML lista própria: banco ainda falha — registro pendente")
            medicao_desempenho.motivo("lista_banco")
            return None
        _PENDENTES.pop(origem, None)
        log_nrm.info("🛒 ML lista própria: registro pendente completado")
        return {"lista": pendente, "link": "", "itens": [], "ts": reg["ts"]}

    adotar = _adotar_pedido().get(origem)
    if adotar:
        try:
            link = await cliente_listas.link(adotar, credencial, geracao)
        except cliente_listas.ErroListas as exc:
            log_nrm.error(f"🛒 ML lista própria: ML_LISTA_ADOTAR {origem} → {adotar}: o servidor "
                          f"não confirmou a lista como nossa ({exc}) — nada adotado")
            medicao_desempenho.motivo("lista_reservada")
            return None
        if not banco.db_lista_adotar(origem, adotar):
            medicao_desempenho.motivo("lista_banco")
            return None
        await _gravar(origem, adotar, link, [])
        log_nrm.warning(f"🛒 ML lista própria: reserva de {origem} reconciliada — lista {adotar} "
                        f"adotada por ML_LISTA_ADOTAR (confirmada pelo servidor)")
        return {"lista": adotar, "link": link, "itens": [], "ts": reg["ts"]}

    for codigo in _liberar_pedido().get(origem, ()):
        desfecho = banco.db_lista_liberar_autorizada(origem, codigo)
        if desfecho == "liberada":
            log_nrm.warning(f"🛒 ML lista própria: reserva de {origem} liberada por "
                            f"ML_LISTA_LIBERAR (autorização '{codigo}' consumida — não vale "
                            f"de novo; o dono afirma que a lista não existe)")
            return "LIVRE"
        if desfecho == "erro":
            medicao_desempenho.motivo("lista_banco")
            return None
        # "consumida": esta autorização já foi usada — tenta a próxima

    if origem not in _AVISADAS:
        _AVISADAS.add(origem)
        log_nrm.error(f"🛒 ML lista própria: origem {origem} BLOQUEADA — reserva sem lista "
                      f"(criação interrompida ou ambígua). Nada será criado por conta própria. "
                      f"Se a lista existe: ML_LISTA_ADOTAR={origem}=<id da lista>; se não "
                      f"existe: ML_LISTA_LIBERAR={origem}")
    medicao_desempenho.motivo("lista_reservada")
    return None


async def _lista_da_origem(origem: str, lida, anunciado, credencial, geracao: int):
    """O registro {lista, link, itens} da nossa lista para esta origem —
    criando-a se preciso —, ou None (não publica).

      sem linha        → reserva NOVA (INSERT atômico) e cria;
      lista vazia      → `_reconciliar` (nunca cria por conta própria);
      lista preenchida → segue com ela."""
    ok, reg = banco.db_lista_obter(origem)
    if not ok:
        medicao_desempenho.motivo("lista_banco")
        log_nrm.error("🛒 ML lista própria: banco indisponível → não cria")
        return None
    if reg is not None and reg["lista"]:
        return reg
    if reg is not None:
        rec = await _reconciliar(origem, reg, credencial, geracao)
        if rec != "LIVRE":
            return rec

    if not banco.db_lista_reservar(origem):
        log_nrm.warning("🛒 ML lista própria: não reservou (outra criação ou banco) → não cria")
        medicao_desempenho.motivo("lista_reservada")
        return None

    # A partir daqui a reserva é NOVA e desta passagem: só ela pode ser
    # liberada por uma recusa definitiva do servidor.
    primeiro = anunciado or lida.itens[0]
    try:
        nossa = await _criar(origem, lida, primeiro, credencial, geracao)
    except cliente_listas.ErroListas as exc:
        if _definitiva(exc):
            if not banco.db_lista_liberar(origem):
                log_nrm.error(f"🛒 ML lista própria: criação recusada e reserva de {origem} "
                              f"NÃO liberada — a origem fica bloqueada")
        else:
            log_nrm.error(f"🛒 ML lista própria: criação AMBÍGUA para {origem} ({exc}) — "
                          f"reserva mantida; nada será criado por conta própria")
        raise

    if not await _gravar(origem, nossa, "", [primeiro.item_id]):
        _PENDENTES[origem] = nossa
        log_nrm.error(f"🛒 ML lista própria: lista {nossa} CRIADA para {origem} mas o banco "
                      f"falhou — não publica; a reserva impede outra criação (depois de um "
                      f"reinício: ML_LISTA_ADOTAR={origem}={nossa})")
        medicao_desempenho.motivo("lista_banco")
        return None
    log_nrm.info(f"🛒 ML lista própria criada | itens origem={len(lida.itens)}")
    return {"lista": nossa, "link": "", "itens": [primeiro.item_id], "ts": time.time(),
            "nova": True}


_SUMIU_ESPERA_S = ajustes.numero("ML_LISTA_SUMIU_ESPERA_S", 2)


async def _sumiu(lista: str, credencial, geracao: int) -> bool:
    """O servidor diz que a NOSSA lista não existe mais (apagada no app)?
    Só com 404 nos detalhes DUAS vezes, com uma espera entre elas: um 404
    solto, ou outro erro, não apaga nada."""
    for tentativa in (1, 2):
        try:
            await cliente_listas.detalhes(lista, credencial, geracao)
            return False
        except (cliente_listas.DisjuntorListas, cliente_listas.ListasRecusadas):
            raise
        except cliente_listas.ErroListas as exc:
            if exc.status != 404:
                return False
        if tentativa == 1:
            await asyncio.sleep(_SUMIU_ESPERA_S)
    return True


async def _recriar_se_sumiu(origem: str, reg: dict, lida, anunciado, credencial,
                            geracao: int):
    """O registro a usar: o mesmo, ou o de uma lista NOVA se a nossa não
    existe mais (produção, 27/11: o dono apagou a lista no app e o bot
    ficou preso a ela). None = não publica."""
    if reg.get("nova") or not await _sumiu(reg["lista"], credencial, geracao):
        return reg
    if not banco.db_lista_esquecer(origem, reg["lista"]):
        log_nrm.error("🛒 ML lista própria: a nossa lista sumiu, mas o banco não liberou o "
                      "registro → não publica")
        medicao_desempenho.motivo("lista_banco")
        return None
    log_nrm.warning(f"🛒 ML lista própria: a nossa lista {reg['lista']} não existe mais no "
                    f"Mercado Livre (404 duas vezes — apagada?) → registro liberado; criando outra")
    return await _lista_da_origem(origem, lida, anunciado, credencial, geracao)


_CONFIRMA_TENTATIVAS = 3
_FATOR_TETO_NOSSA = 3
_CONFIRMA_ESPERA_S = ajustes.numero("ML_LISTA_CONFIRMA_ESPERA_S", 2)
# Item aceito pela API e ainda fora da página pública (meli.la/1AoXPNh,
# 28/11 00:17:01 → 00:17:06 INCOMPLETA): 1 + 2 + 4 + 8 + 15 = 30 s.
_CONFIRMA_ESPERAS = _esperas_crescentes(1, ajustes.numero("ML_LISTA_CONFIRMA_TETO_S", 30))


async def _ler_vistos(tag: str, lista: str, sessao_http, esperar=frozenset()) -> Optional[set]:
    """Itens da NOSSA lista pública LIDA INTEIRA, ou None (ilegível).

    Só vale como prova a leitura INTEGRAL (`ListaLida.integral`): total
    conhecido, todo produto declarado exibido, distinto e entendido, sem
    repetido, sem excedente, dentro do limite de leitura. Qualquer outra
    leitura — inclusive "declara 3, mostra 2" ou um cartão ilegível — não
    prova nada: não se inclui (o "faltante" pode estar lá, só ilegível) e
    não se publica. Não se confunde com produto recusado pelo ML: antes de
    falar em recusa, a lista tem de ter sido lida inteira.

    Relê (atraso do ML) enquanto a leitura não for integral, ou enquanto
    algum item de `esperar` (recém-aceito pela API) não aparecer:
      · sem `esperar` → até _CONFIRMA_TENTATIVAS leituras, espera fixa;
      · com `esperar` → espera CRESCENTE até o teto (_CONFIRMA_ESPERAS) —
        a página pública demora a mostrar o que acabou de entrar.
    Vale a ÚLTIMA leitura: se ela não é integral, a lista é ilegível —
    mesmo que uma anterior tenha sido. Recém-aceito que não apareceu na
    lista lida inteira → pedido transitório "nao_visto"."""
    esperas = (_CONFIRMA_ESPERAS if esperar
               else (_CONFIRMA_ESPERA_S,) * (_CONFIRMA_TENTATIVAS - 1))
    vistos, motivo = None, "não abriu"
    for tentativa in range(1, len(esperas) + 2):
        # A nossa lista só cresce (nunca se tira item): o teto de leitura
        # dela é maior que o da origem.
        nossa = await lista_origem.ler(tag, lista, sessao_http,
                                       teto=_FATOR_TETO_NOSSA * lista_origem._TETO_ITENS)
        if nossa is None:
            vistos, motivo = None, "não abriu"
        elif not nossa.integral:
            vistos, motivo = None, nossa.motivo()
        else:
            vistos = {i.item_id for i in nossa.itens}
            if set(esperar) <= vistos:
                return vistos
        if tentativa <= len(esperas):
            await _dormir(esperas[tentativa - 1])
    if vistos is not None and esperar:
        transitorio.pedir("nao_visto")
    if vistos is None:
        # Na releitura (`esperar`), os itens já foram aceitos: não se diz
        # "nada incluído" — só que não se publica.
        efeito = "não se publica" if esperar else "nada incluído nem publicado"
        log_nrm.warning(f"🛒 ML lista própria: a NOSSA lista não foi lida inteira "
                        f"({motivo}) → tratada como ilegível: {efeito}")
    return vistos


def _relatorio(lida, vistos: Optional[set], inc: Inclusao) -> str:
    """Completude da cópia, em uma linha. COMPLETA = todos os itens
    esperados (até o teto) VISTOS na nossa lista pública."""
    esperados = [i.item_id for i in lida.itens]
    confirmados = [i for i in esperados if vistos is not None and i in vistos]
    faltam_ver = [i for i in esperados if i not in confirmados]
    estado = "COMPLETA" if (not faltam_ver and lida.integral) else "INCOMPLETA"
    partes = [f"{estado} {len(confirmados)}/{len(esperados)} confirmados"]
    if not lida.integral:
        partes.append(f"origem {lida.motivo()}")
    if inc.recusados:
        partes.append(f"recusados pelo ML={sorted(inc.recusados)}")
    if inc.pendentes:
        partes.append(f"pendentes={sorted(inc.pendentes)}")
    outros = [i for i in faltam_ver if i not in inc.recusados and i not in inc.pendentes]
    if outros:
        partes.append(f"não vistos na lista pública={outros}")
    if vistos is None:
        partes.append("lista pública ilegível")
    return " | ".join(partes)


async def _produto_unico(item, produto, validar: bool) -> object:
    """Lista de 1 produto: o link do PRODUTO, convertido por `produto`
    (afiliacao) como qualquer link de produto. Nenhuma lista é criada."""
    if produto is None:
        log_nrm.warning("🛒 ML lista própria: lista de 1 produto e nenhum conversor de produto "
                        "→ não publica")
        medicao_desempenho.motivo("lista_produto_unico")
        return AUSENTE
    res = await produto(links.sanitizar(item.url))
    if not isinstance(res, Afiliacao):
        if validar:
            log_nrm.info(f"🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | lista de 1 produto: o link "
                         f"do produto {item.item_id} não converteu | nada publicado")
        log_nrm.warning(f"🛒 ML lista própria: lista de 1 produto — o link do produto "
                        f"{item.item_id} não converteu → não publica")
        return AUSENTE
    if validar:
        log_nrm.info(f"🛒 ML lista própria [VALIDAÇÃO] COMPLETA | lista de 1 produto → link do "
                     f"produto {item.item_id} | {res.publicada}")
    log_nrm.info(f"🛒 ML lista própria: lista de 1 produto → link do produto {item.item_id} "
                 f"| {res.publicada}" + (" | [VALIDAÇÃO — não publica]" if validar else ""))
    return res


async def _converter(alvo: str, texto: str, sessao_http, produto=None) -> object:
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
    validar = modo() == "validar"

    async with _lock(origem):
        lida = await lista_origem.ler(perfil, origem, sessao_http)
        if lida is None:
            if validar:
                log_nrm.info("🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | origem ilegível "
                             "(página não confirma a lista, sem dono ou página que falhou) "
                             "| nada criado, incluído ou publicado")
            medicao_desempenho.motivo("lista_ilegivel")
            log_nrm.info("🛒 ML lista própria: lista de origem ilegível")
            return AUSENTE

        # Origem que não foi lida INTEIRA (maior que o teto, ou com item
        # ilegível) não é copiada: nada é criado, incluído, compartilhado
        # nem publicado — seria cópia parcial. O teto continua protegendo
        # a conta e o bot de lista gigante; ele só não vira lista cortada.
        if not lida.integral:
            if validar:
                log_nrm.info(f"🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | origem "
                             f"{lida.motivo()} | nada criado, incluído ou publicado")
            log_nrm.warning(f"🛒 ML lista própria: origem não lida inteira ({lida.motivo()}) "
                            f"→ não copia nem publica")
            medicao_desempenho.motivo("lista_origem_incompleta")
            return AUSENTE
        if not lida.itens:
            if validar:
                log_nrm.info("🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | origem vazia "
                             "| nada criado, incluído ou publicado")
            medicao_desempenho.motivo("lista_ilegivel")
            log_nrm.info("🛒 ML lista própria: lista de origem vazia")
            return AUSENTE

        # Lista de UM produto: o Mercado Livre não a deixa ser pública
        # (produção, 27/11). Ela é o produto — vale o link do produto.
        if len(lida.itens) == 1:
            return await _produto_unico(lida.itens[0], produto, validar)

        # O item que a mensagem anuncia TEM de estar na nossa lista: é
        # o que o cliente vai procurar quando clicar. Ele abre a lista
        # (a criação com 1 item é a chamada provada).
        anunciado = lista_origem.item_do_texto(texto, lida.itens)

        try:
            reg = await _lista_da_origem(origem, lida, anunciado, credencial, geracao)
            if reg is None:
                return AUSENTE
            lista = reg["lista"]
            # O que esta passagem já tentou incluir (antes de torná-la
            # pública): nada daqui é reenviado na mesma passagem.
            pre = Inclusao(frozenset(), frozenset(), frozenset())

            # PÚBLICA antes do Compartilhar (o site faz o mesmo com lista
            # privada). Uma vez: o fato fica no registro.
            #
            # Antes de pedir, os ITENS: o Mercado Livre não oferece
            # "pública" para lista de 1 produto (produção, 27/11) — e a
            # lista nasce com 1. Pedir antes de incluir travaria toda
            # lista de vários produtos para sempre. Enquanto privada, a
            # página pública não mostra nada confiável: inclui-se o que o
            # REGISTRO não confirma (incluir de novo não repete o item).
            if not reg.get("publica"):
                # Lista que sumiu (apagada no app) não prende a origem.
                reg = await _recriar_se_sumiu(origem, reg, lida, anunciado, credencial, geracao)
                if reg is None:
                    return AUSENTE
                lista = reg["lista"]
                confirmados = set(reg["itens"])
                antes = [i for i in lida.itens if i.item_id not in confirmados]
                if antes:
                    pre = await _incluir_todos(antes, lista, credencial, geracao)
                    log_nrm.info(f"🛒 ML lista própria: +{len(pre.aceitos)}/{len(antes)} itens "
                                 f"antes de torná-la pública")
                    # Grava o que a API aceitou: a próxima passagem não o
                    # reenvia (a lista pública, quando abrir, corrige o
                    # registro com a verdade).
                    if pre.aceitos:
                        reg = dict(reg, itens=sorted(confirmados | set(pre.aceitos)))
                        if not await _gravar(origem, lista, reg["link"], reg["itens"]):
                            log_nrm.warning("🛒 ML lista própria: itens aceitos não gravados — "
                                            "a próxima passagem os reenvia (o ML não repete)")
                    # Item pendente (429, 5xx…): a lista ainda não está
                    # completa — não se torna pública nem se publica AGORA,
                    # e o item não é reenviado nesta passagem. A próxima
                    # passagem tenta de novo (o aceito já está gravado).
                    if pre.pendentes:
                        pend = sorted(pre.pendentes)
                        if validar:
                            log_nrm.info(f"🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | "
                                         f"pendentes={pend} | lista não tornada pública nem "
                                         f"publicada nesta passagem")
                        log_nrm.warning(f"🛒 ML lista própria: {len(pend)} item(ns) pendente(s) "
                                        f"{pend} → não torna pública nem publica nesta passagem; "
                                        f"a próxima tenta de novo")
                        medicao_desempenho.motivo("lista_incompleta")
                        return AUSENTE
                    # O ML recusou todos menos UM: a lista efetiva tem 1
                    # produto e não pode ser pública — vale o link desse
                    # produto, se é ele o anunciado.
                    # Só com recusas DEFINITIVAS e nada pendente: um item
                    # pendente (429, 5xx…) pode entrar na próxima passagem.
                    # E só se a mensagem anuncia ESSE produto: a lista
                    # encolhida por recusas não decide sozinha o produto.
                    efetivos = [i for i in lida.itens if i.item_id not in pre.recusados]
                    if len(efetivos) == 1 and not pre.pendentes:
                        unico = efetivos[0]
                        if not anunciado or anunciado.item_id != unico.item_id:
                            quem = (f"anuncia {anunciado.item_id}" if anunciado
                                    else "não diz qual produto é")
                            log_nrm.warning(f"🛒 ML lista própria: só {unico.item_id} entraria na "
                                            f"lista (os outros recusados pelo ML) e a mensagem "
                                            f"{quem} → não publica")
                            medicao_desempenho.motivo("lista_sem_anunciado")
                            return AUSENTE
                        return await _produto_unico(unico, produto, validar)
                if not await _tornar_publica(origem, lista, credencial, geracao, validar,
                                             recem=bool(pre.aceitos)):
                    return AUSENTE

            # Link: o do registro, ou o do Compartilhar. Falha ao GRAVAR
            # o link não impede publicar: é propriedade da lista e o
            # Compartilhar devolve o mesmo na próxima vez.
            link = reg["link"]
            if not link:
                link = await cliente_listas.link(lista, credencial, geracao)
                if not await _gravar(origem, lista, link, reg["itens"]):
                    log_nrm.warning("🛒 ML lista própria: link não gravado — pedido de novo depois")

            # Itens: a VERDADE é a nossa lista pública. Sem lê-la não se
            # inclui nada (não se sabe o que falta) nem se publica.
            vistos = await _ler_vistos(tag, lista, sessao_http)
            inc = pre
            if vistos is not None:
                # Nada que esta passagem já tentou é reenviado: o aceito
                # antes de torná-la pública só é esperado (relido); o
                # recusado de vez continua recusado.
                tentados = pre.aceitos | pre.recusados | pre.pendentes
                faltam = [i for i in lida.itens
                          if i.item_id not in vistos and i.item_id not in tentados]
                agora = await _incluir_todos(faltam, lista, credencial, geracao)
                inc = Inclusao(pre.aceitos | agora.aceitos, pre.recusados | agora.recusados,
                               pre.pendentes | agora.pendentes)
                if faltam:
                    log_nrm.info(f"🛒 ML lista própria: +{len(agora.aceitos)}/{len(faltam)} itens")
                aguardar = frozenset(i for i in inc.aceitos if i not in vistos)
                if aguardar:
                    # Aceito pela API ainda não é confirmado: relê até
                    # aparecerem (ou esgotar as tentativas).
                    vistos = await _ler_vistos(tag, lista, sessao_http, esperar=aguardar)
                if vistos is not None and set(vistos) != set(reg["itens"]):
                    if not await _gravar(origem, lista, link, vistos):
                        log_nrm.warning("🛒 ML lista própria: itens não gravados (a lista "
                                        "pública é a verdade; nada se perde)")
        except cliente_listas.DisjuntorListas as exc:
            log_nrm.info(f"🛒 ML lista própria: chamadas suspensas ({exc})")
            medicao_desempenho.motivo("disjuntor")
            return AUSENTE
        except cliente_listas.ListasRecusadas as exc:
            log_nrm.error(f"🛒 ML lista própria: credencial recusada na API de listas ({exc})")
            medicao_desempenho.motivo("credencial_recusada")
            return AUSENTE
        except cliente_listas.ErroListas as exc:
            if exc.status in cliente_listas.TRANSITORIOS:
                transitorio.pedir("http_transitorio")
            log_nrm.warning(f"🛒 ML lista própria: falhou ({exc})")
            medicao_desempenho.motivo("falha_afiliado")
            return AUSENTE

        relatorio = _relatorio(lida, vistos, inc)
        if validar:
            log_nrm.info(f"🛒 ML lista própria [VALIDAÇÃO] {relatorio} | {link}")

        # POLÍTICA DE PUBLICAÇÃO DA CÓPIA — só o que a lista PÚBLICA mostra
        # conta como copiado:
        #   · lista pública ilegível → não publica (nada está comprovado);
        #   · item esperado que não aparece na lista pública — pendente,
        #     aceito pela API mas ainda não visto — → não publica agora; a
        #     próxima passagem inclui ou confirma;
        #   · item RECUSADO pelo Mercado Livre (4xx: indisponível,
        #     pausado…) → fica fora, com aviso: o servidor não o aceita, e
        #     exigi-lo travaria a lista inteira para sempre;
        #   · o item ANUNCIADO tem de aparecer na lista pública (recusado
        #     ele não pode ser).
        if vistos is None:
            # Lista já pública que não abre mais: se ela SUMIU (apagada no
            # app), o registro é liberado — a próxima passagem cria outra.
            if reg.get("publica") and not reg.get("nova"):
                try:
                    if (await _sumiu(lista, credencial, geracao)
                            and banco.db_lista_esquecer(origem, lista)):
                        log_nrm.warning(f"🛒 ML lista própria: a nossa lista {lista} não existe "
                                        f"mais no Mercado Livre (404 duas vezes — apagada?) → "
                                        f"registro liberado; a próxima passagem cria outra")
                except cliente_listas.ErroListas:
                    pass
            log_nrm.warning("🛒 ML lista própria: lista pública ilegível → não publica")
            medicao_desempenho.motivo("lista_ilegivel")
            return AUSENTE
        nao_confirmados = [i.item_id for i in lida.itens
                           if i.item_id not in vistos and i.item_id not in inc.recusados]
        if nao_confirmados:
            log_nrm.warning(f"🛒 ML lista própria: cópia não confirmada ({relatorio}) "
                            f"→ não publica agora")
            medicao_desempenho.motivo("lista_incompleta")
            return AUSENTE
        if anunciado and anunciado.item_id not in vistos:
            log_nrm.warning(f"🛒 ML lista própria: o item anunciado "
                            f"{anunciado.item_id} não está na nossa lista → não publica")
            medicao_desempenho.motivo("lista_sem_anunciado")
            return AUSENTE
        if inc.recusados:
            log_nrm.warning(f"🛒 ML lista própria: {len(inc.recusados)} item(ns) recusado(s) pelo "
                            f"Mercado Livre ficam fora: {sorted(inc.recusados)}")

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
    log_nrm.info(f"🛒 ML lista própria | {link} | itens={len(vistos)} | identidade={ident}"
                 + (" | [VALIDAÇÃO — não publica]" if validar else ""))
    return Afiliacao(publicada=link, canonica=canonica)
