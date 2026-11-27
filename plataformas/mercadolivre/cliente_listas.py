"""
Cliente HTTP das listas de afiliado da NOSSA conta — Mercado Livre.

Responsabilidade ÚNICA: falar com a API que o próprio site usa para
listas (`myaccount.mercadolivre.com.br/gz/navigation/api`): criar uma
lista, incluir um item, pedir o link curto. Não decide nada, não
conhece banco, cenário nem publicação.

═══════════════════════════════════════════════════════════════════
DE ONDE VEM CADA CHAMADA (26/11/2026)
═══════════════════════════════════════════════════════════════════
O código da janela "Adicionar à lista", público em
  http2.mlstatic.com/frontend-assets/items-lists-frontend/
      item-list-selector.widget.e150be50.js
declara a classe de chamadas (baseURL "/gz/navigation" + "/api"):

  criar     POST wishlist/list/create
            {name, description:"", type:"affiliate", icon:"",
             element:{entity_id, entity_type:"item",
                      platform:"marketplace", platform_id:1}}
            → resposta {list:{id, privacy:"PRIVATE", …}}
                                                 [capturado pelo Léo]
  pública   PUT  wishlist/affiliate/change-privacy/<id>
            {type:"affiliate", site_id:"MLB", privacy:"public"}
            → {component} ou {error, component}  [código do site]
            É o que o botão "Compartilhar lista" faz com lista PRIVADA,
            ANTES do share (items-lists-frontend/affiliate.mobile
            .898a9ee8.js: changePrivacyList(R, {type: Zt.AFFILIATE,
            site_id: S, privacy: hp.PUBLIC}); Zt.AFFILIATE="affiliate",
            hp.PUBLIC="public", S = siteId). Resposta com `error` = não
            ficou pública, e o site não compartilha.
            Por que: lista criada pela API nasce PRIVADA (produção,
            27/11/2026). Privada, quem clica no link cai no índice do
            perfil, e a página pública não mostra os itens incluídos
            depois do share.
            O valor de `privacy` é o que o SERVIDOR declara: o menu
            Privada/Pública do site é montado de list.actions[id=PRIVACY]
            .options ({value, text, description, disabled}) e envia
            `privacy: opção.value`. Opção "pública" com disabled = o
            servidor não a oferece para esta lista; a description diz
            por quê. Resposta com error traz component {message_type,
            message, action} — o texto que o site mostraria.
  detalhes  GET  wishlist/list/details/<id>?offset=0&limit=32
            → {list:{…, actions:[{id:"PRIVACY", value, options, …},
                                  {id:"SHARE_LIST", enabled, …}]}}
                                                 [código do site]
  incluir   POST wishlist/elements/add
            {entity_id, entity_type:"item", platform:"marketplace",
             platform_id:1, list_ids:[id]}       [código do site]
  link      GET  wishlist/affiliate/share/<id>
            → {metadata:{affiliate:{url_attribution_list_detail}}}
                                                 [capturado pelo Léo]

NUNCA usado: `wishlist/elements/override` (é o "Confirmar" da
janela). Ele SUBSTITUI o conjunto de listas do item — tiraria o item
das outras listas do Léo e dos favoritos. Nem o favoritar
(`/p/api/bookmarks`), que liga aviso de preço.

Cabeçalhos: os do cliente do site — `X-Requested-With`,
`x-csrf-token` e `X-XSRF-TOKEN` (o mesmo token nos dois), cookie da
sessão. O token é o da credencial provisionada; se o servidor
recusar (403), lê-se uma vez o `<meta name="csrf-token">` de uma
página da própria conta, como o site faz, e tenta-se de novo.

═══════════════════════════════════════════════════════════════════
SEGREDO
═══════════════════════════════════════════════════════════════════
Cookie e token nunca aparecem em log nem em exceção. As mensagens
de erro carregam só status e nome de exceção.
"""
from __future__ import annotations

import asyncio
import json
import re
import time
from typing import Optional, Tuple

import aiohttp

import config
from logger import log_nrm

from . import ajustes, cliente
from .sessao import Credencial


_ORIGEM = "https://myaccount.mercadolivre.com.br"
_API = f"{_ORIGEM}/gz/navigation/api"
_PAGINA_CONTA = f"{_ORIGEM}/bookmarks/wishlist/hub"

_TIMEOUT_S = ajustes.numero("ML_LISTAS_TIMEOUT_S", 15)
_LIMITE_FALHAS = ajustes.inteiro("ML_LISTAS_LIMITE_FALHAS", 3)
_PAUSA_DISJUNTOR = ajustes.numero("ML_LISTAS_PAUSA_S", 900)

_SITE = "MLB"                                   # a API é a de mercadolivre.com.br

# Classificação dos 4xx — a ÚNICA do módulo de listas (revisão do !20):
#   RECUSA DEFINITIVA: o servidor processou ESTE pedido e disse não (item
#     indisponível, nome repetido, corpo inválido para ele). Só estes.
#   TRANSITÓRIO: o servidor NÃO processou — tente depois (408 tempo, 425
#     cedo demais, 429 limite de requisições). Conta para o disjuntor: é
#     pressão sobre a conta. Nunca é "produto recusado".
#   Qualquer outro 4xx (404, 405…): indeterminado — nem recusa definitiva
#     nem pressão; quem chama decide com cautela.
RECUSA_DEFINITIVA = frozenset({400, 409, 410, 422})
TRANSITORIOS = frozenset({408, 425, 429})


def recusa_definitiva(status: int) -> bool:
    """O servidor RECUSOU o pedido de vez (e o processou)?"""
    return status in RECUSA_DEFINITIVA
_RE_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_RE_LINK = re.compile(r"^https://meli\.la/[A-Za-z0-9]+$")
_RE_META = re.compile(r'<meta[^>]+name=["\']csrf-token["\'][^>]*content=["\']([^"\']+)["\']', re.I)


class ErroListas(Exception):
    """Falha de comunicação ou resposta inutilizável. `status` é o HTTP
    quando houve resposta (0 = rede ou forma)."""

    def __init__(self, motivo: str, status: int = 0):
        super().__init__(motivo)
        self.status = status


class ListasRecusadas(ErroListas):
    """O servidor recusou a credencial nesta API (401, 403 persistente
    ou redirecionamento para login). NÃO marca a sessão do createLink
    como expirada: quem decide isso é o createLink."""


class DisjuntorListas(ErroListas):
    """Chamadas suspensas para proteger a conta."""


class ListaNaoPublica(ErroListas):
    """O servidor respondeu ao PUT change-privacy, mas com `error`: a
    lista NÃO ficou pública. Recusa deste pedido — não conta para o
    disjuntor."""


_falhas = 0
_disjuntor_ate = 0.0
_token_pagina: Tuple[int, str] = (-1, "")      # (geração, token lido da página)


def _resetar_para_teste() -> None:
    global _falhas, _disjuntor_ate, _token_pagina
    _falhas, _disjuntor_ate, _token_pagina = 0, 0.0, (-1, "")


def _falhou(motivo: str) -> None:
    global _falhas, _disjuntor_ate
    _falhas += 1
    log_nrm.warning(f"🛒 ML listas falhou ({_falhas}/{_LIMITE_FALHAS}): {motivo}")
    if _falhas >= _LIMITE_FALHAS:
        _disjuntor_ate = time.monotonic() + _PAUSA_DISJUNTOR
        log_nrm.error(f"🛒 ML listas suspensas por {int(_PAUSA_DISJUNTOR)}s "
                      f"— protegendo a conta de afiliado")


def _acertou() -> None:
    global _falhas
    _falhas = 0


def _cabecalhos(credencial: Credencial, token: str, corpo: bool) -> dict:
    cab = {
        "User-Agent": cliente._USER_AGENT,
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "pt-BR,pt;q=0.9",
        "Origin": _ORIGEM,
        "Referer": _PAGINA_CONTA,
        "X-Requested-With": "XMLHttpRequest",
        "x-csrf-token": token,
        "X-XSRF-TOKEN": token,
        "Cookie": credencial.cookie,
    }
    if corpo:
        cab["Content-Type"] = "application/json"
    return cab


async def _enviar(sessao: aiohttp.ClientSession, metodo: str, url: str,
                  cabecalhos: dict, corpo: Optional[dict]) -> Tuple[int, str]:
    """(status, corpo). Fronteira de I/O — os testes trocam esta função."""
    dados = json.dumps(corpo).encode("utf-8") if corpo is not None else None
    async with config._SEM_HTTP:
        async with sessao.request(metodo, url, data=dados, headers=cabecalhos,
                                  allow_redirects=False,
                                  timeout=aiohttp.ClientTimeout(total=_TIMEOUT_S)) as resp:
            return resp.status, await resp.text(errors="ignore")


async def _token_da_conta(sessao: aiohttp.ClientSession, credencial: Credencial,
                          geracao: int) -> str:
    """O csrf-token que a página da própria conta declara. Um por
    geração de credencial. Vazio se não achar."""
    global _token_pagina
    if _token_pagina[0] == geracao and _token_pagina[1]:
        return _token_pagina[1]
    cab = {"User-Agent": cliente._USER_AGENT, "Accept": "text/html",
           "Accept-Language": "pt-BR,pt;q=0.9", "Cookie": credencial.cookie}
    try:
        status, texto = await _enviar(sessao, "GET", _PAGINA_CONTA, cab, None)
    except Exception as exc:                            # noqa: BLE001
        log_nrm.warning(f"🛒 ML listas: página da conta falhou ({type(exc).__name__})")
        return ""
    achado = _RE_META.search(texto or "") if status == 200 else None
    token = achado.group(1).strip() if achado else ""
    _token_pagina = (geracao, token)
    return token


async def _chamar(metodo: str, caminho: str, credencial: Credencial, geracao: int,
                  corpo: Optional[dict] = None, sessao_http=None) -> dict:
    """Uma chamada à API de listas. Devolve o JSON (dict) da resposta 2xx.

    401 / redirecionamento → ListasRecusadas, sem nova tentativa.
    403 → uma nova tentativa com o token da página da conta; se ainda
    403 → ListasRecusadas. Outro status → ErroListas. Nunca deixa
    cookie ou token na mensagem."""
    if time.monotonic() < _disjuntor_ate:
        raise DisjuntorListas(f"suspenso por mais {int(_disjuntor_ate - time.monotonic())}s")
    sessao = sessao_http or await cliente._obter_sessao(credencial, geracao)
    url = f"{_API}/{caminho}"
    tokens = [credencial.csrf]
    tentou_pagina = False
    while tokens:
        token = tokens.pop(0)
        try:
            status, texto = await _enviar(sessao, metodo, url,
                                          _cabecalhos(credencial, token, corpo is not None), corpo)
        except (aiohttp.ClientError, OSError, asyncio.TimeoutError) as exc:
            _falhou(f"rede: {type(exc).__name__}")
            raise ErroListas(f"rede: {type(exc).__name__}") from None
        if status in (301, 302, 303, 307, 308, 401):
            _falhou(f"credencial recusada (HTTP {status})")
            raise ListasRecusadas(f"HTTP {status}")
        if status == 403:
            if not tentou_pagina:
                tentou_pagina = True
                outro = await _token_da_conta(sessao, credencial, geracao)
                if outro and outro != token:
                    log_nrm.info("🛒 ML listas: 403 — tentando o token da página da conta")
                    tokens.append(outro)
                    continue
            _falhou("credencial recusada (HTTP 403)")
            raise ListasRecusadas("HTTP 403")
        if status in TRANSITORIOS:
            # O servidor não processou (limite, tempo): pressão sobre a
            # conta — conta para o disjuntor. Não é recusa do pedido.
            _falhou(f"HTTP {status} (transitório)")
            raise ErroListas(f"HTTP {status}", status)
        if 400 <= status < 500:
            # Recusa DESTE pedido (item indisponível, nome repetido…) ou
            # 4xx indeterminado: a conta e a credencial estão bem — não
            # conta para o disjuntor, como a URL recusada no createLink.
            raise ErroListas(f"HTTP {status}", status)
        if not 200 <= status < 300:
            _falhou(f"HTTP {status}")
            raise ErroListas(f"HTTP {status}", status)
        try:
            dados = json.loads(texto) if (texto or "").strip() else {}
        except Exception:
            dados = {}
        _acertou()
        return dados if isinstance(dados, dict) else {}
    raise ErroListas("sem token")                       # inalcançável


def _elemento(item_id: str) -> dict:
    return {"entity_id": item_id, "entity_type": "item",
            "platform": "marketplace", "platform_id": 1}


async def criar(nome: str, primeiro_item: str, credencial: Credencial, geracao: int,
                sessao_http=None) -> str:
    """Cria a lista JÁ com o primeiro item (a forma capturada e provada).
    Devolve o id (uuid) da lista nova."""
    corpo = {"name": nome, "description": "", "type": "affiliate", "icon": "",
             "element": _elemento(primeiro_item)}
    dados = await _chamar("POST", "wishlist/list/create", credencial, geracao,
                          corpo, sessao_http)
    lista_id = str(((dados.get("list") or {}).get("id")) or "").lower()
    if not _RE_UUID.match(lista_id):
        raise ErroListas("criar: resposta sem id de lista")
    return lista_id


async def incluir(lista_id: str, item_id: str, credencial: Credencial, geracao: int,
                  sessao_http=None) -> None:
    """Inclui UM item na lista (só acrescenta; nada é tirado de lugar
    nenhum)."""
    corpo = dict(_elemento(item_id), list_ids=[lista_id])
    await _chamar("POST", "wishlist/elements/add", credencial, geracao, corpo, sessao_http)


def _limpo(valor, limite: int = 300) -> str:
    """Texto do servidor para log: uma linha, curto."""
    return " ".join(str(valor or "").split())[:limite]


def texto_do_componente(dados: dict) -> str:
    """O que o site mostraria: message_type, message e a ação."""
    comp = dados.get("component") if isinstance(dados, dict) else None
    if not isinstance(comp, dict):
        return "sem mensagem do servidor"
    acao = comp.get("action") if isinstance(comp.get("action"), dict) else {}
    rotulo = acao.get("label") if isinstance(acao.get("label"), dict) else {}
    texto = f"{_limpo(comp.get('message_type'), 40)}: {_limpo(comp.get('message'))}"
    if rotulo.get("text") or acao.get("target"):
        texto += f" [{_limpo(rotulo.get('text'), 60)} → {_limpo(acao.get('target'), 120)}]"
    return texto


def _componentes(dados, ids: tuple) -> list:
    """Dicts com `id` em `ids`, em qualquer profundidade."""
    achados, pilha = [], [dados]
    while pilha:
        atual = pilha.pop()
        if isinstance(atual, dict):
            if atual.get("id") in ids:
                achados.append(atual)
            pilha.extend(atual.values())
        elif isinstance(atual, list):
            pilha.extend(atual)
    return achados


def opcao_publica(detalhes: dict) -> Tuple[Optional[str], bool, str]:
    """(valor, desabilitada, motivo) da opção "pública" que o servidor
    declara em list.actions[id=PRIVACY].options. (None, False, "") se
    os detalhes não a trazem."""
    for comp in _componentes(detalhes or {}, ("PRIVACY",)):
        for op in comp.get("options") or []:
            if isinstance(op, dict) and str(op.get("value") or "").lower() == "public":
                return (str(op.get("value")), bool(op.get("disabled")),
                        _limpo(op.get("description")))
    return None, False, ""


def ja_publica(detalhes: dict) -> bool:
    """Os detalhes dizem que a lista JÁ é pública? Ex.: o dono a tornou
    pública no app.

    `list.privacy`, quando presente, é a autoridade (sem diferenciar
    maiúsculas): "PRIVATE" é privada mesmo que outro campo diga o
    contrário — achar pública uma lista privada publicaria um link que
    morre. Só sem `list.privacy` vale o valor atual do componente
    PRIVACY do menu."""
    lista = detalhes.get("list") if isinstance(detalhes, dict) else None
    if isinstance(lista, dict) and str(lista.get("privacy") or "").strip():
        return str(lista.get("privacy")).strip().lower() == "public"
    return any(str(c.get("value") or "").strip().lower() == "public"
               for c in _componentes(detalhes or {}, ("PRIVACY",)))


def resumo_privacidade(detalhes: dict) -> str:
    """Tudo o que os detalhes dizem sobre privacidade e compartilhar —
    para o log (sem cookie nem token: é a resposta do servidor)."""
    lista = detalhes.get("list") if isinstance(detalhes.get("list"), dict) else {}
    partes = [f"privacy={_limpo(lista.get('privacy'), 30)}",
              f"type={_limpo(lista.get('type'), 30)}",
              f"chaves={sorted(detalhes.keys())[:12]}"]
    for comp in _componentes(detalhes, ("PRIVACY", "SHARE_LIST")):
        resumo = {k: comp.get(k) for k in ("id", "value", "label", "enabled", "disabled",
                                           "action_tooltip", "options") if k in comp}
        partes.append(_limpo(json.dumps(resumo, ensure_ascii=False), 900))
    return " | ".join(partes)


async def detalhes(lista_id: str, credencial: Credencial, geracao: int,
                   sessao_http=None) -> dict:
    """Os detalhes da lista (só leitura), como a página da lista pede."""
    if not _RE_UUID.match(str(lista_id or "")):
        raise ErroListas("detalhes: id de lista inválido")
    return await _chamar("GET", f"wishlist/list/details/{lista_id}?offset=0&limit=32",
                         credencial, geracao, None, sessao_http)


async def tornar_publica(lista_id: str, credencial: Credencial, geracao: int,
                         sessao_http=None, valor: str = "public") -> None:
    """Torna a lista PÚBLICA (PUT change-privacy, como o site). `valor`:
    o da opção "pública" declarada pelo servidor. Volta só se o servidor
    aceitou (2xx sem `error`); senão levanta ListaNaoPublica com a
    mensagem dele (ou ErroListas e filhas)."""
    if not _RE_UUID.match(str(lista_id or "")):
        raise ErroListas("tornar pública: id de lista inválido")
    if str(valor or "").lower() != "public":
        raise ErroListas("tornar pública: valor de privacidade inválido")
    corpo = {"type": "affiliate", "site_id": _SITE, "privacy": valor}
    dados = await _chamar("PUT", f"wishlist/affiliate/change-privacy/{lista_id}",
                          credencial, geracao, corpo, sessao_http)
    if dados.get("error"):
        raise ListaNaoPublica(f"o Mercado Livre recusou — {texto_do_componente(dados)}")


async def link(lista_id: str, credencial: Credencial, geracao: int,
               sessao_http=None) -> str:
    """O link curto (meli.la) da lista, como o botão Compartilhar."""
    dados = await _chamar("GET", f"wishlist/affiliate/share/{lista_id}", credencial,
                          geracao, None, sessao_http)
    bruto = (((dados.get("metadata") or {}).get("affiliate") or {})
             .get("url_attribution_list_detail"))
    valor = str(bruto or "").strip()
    if not _RE_LINK.match(valor):
        raise ErroListas("link: resposta sem meli.la")
    return valor
