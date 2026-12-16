"""
Leitura de uma lista de afiliado — Mercado Livre.

Responsabilidade ÚNICA: dizer QUAIS itens estão numa lista
`/social/<perfil>/lists/<uuid>` e qual deles a mensagem anuncia.
Não cria nada, não converte nada, não conhece banco nem publicação.

═══════════════════════════════════════════════════════════════════
O QUE FOI MEDIDO (26/11/2026, sem login)
═══════════════════════════════════════════════════════════════════
  página  GET /social/<perfil>/lists/<uuid>
          estado do app em `appProps.pageProps`: listId, listName,
          totalItems, limit (16), polycards (a 1ª página), shareLink,
          profilePath, userId / listOwnerId.
  JSON    GET /social/api/lists/get-paginated-content
              ?idList&limit&page&profilePath&userId
          {id, name, owner, url_attribution_list_detail,
           item.polycards, pagination.total_results}
          Exige profilePath E userId: sem um deles, 400/500
          (controle com a lista do Promotom e com a do Léo).
  item    polycard.metadata: id (anúncio MLB…), product_id, url.
          Título em components[type=title].title.text.

A página dá o dono (userId), que o JSON exige; o JSON dá as páginas
seguintes. A 1ª página vem da própria página — uma requisição a menos.

═══════════════════════════════════════════════════════════════════
SEGREDO
═══════════════════════════════════════════════════════════════════
Requisição ANÔNIMA, com os cabeçalhos da descoberta. Nenhum cookie
de afiliado, nenhum CSRF: o conteúdo é público.

═══════════════════════════════════════════════════════════════════
QUAL ITEM A MENSAGEM ANUNCIA (`item_do_texto`)
═══════════════════════════════════════════════════════════════════
O mesmo link de lista serve mensagens de produtos DIFERENTES (o
Promotom usa a lista do dia em várias mensagens). A identidade do
post não pode ser a lista sozinha, ou duas ofertas diferentes virariam
uma. Regra estrita, sem similaridade:

    o TÍTULO COMPLETO de um item aparece no texto (sem acento, sem
    pontuação, sem caixa) → esse item;
    zero ou mais de um produto distinto → nenhum.

Título curto demais não serve de prova (menos de 3 palavras ou de 15
letras). Caso real que a regra cobre: Promotom 23/11, "4 Formas
Pequena Bolo Pudim N 16 Furo No Meio Modelo Padaria" — título idêntico
ao do item MLB4394747756 da lista.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
import unicodedata
from dataclasses import dataclass
from typing import Any, Optional, Tuple
from urllib.parse import urlencode

import aiohttp

import config
from logger import log_nrm

from . import ajustes, descoberta, links


_BASE = "https://www.mercadolivre.com.br"
_API_PAGINAS = f"{_BASE}/social/api/lists/get-paginated-content"
_POR_PAGINA = 16                       # o `limit` que a própria página usa

_TIMEOUT_S = ajustes.numero("ML_LISTA_TIMEOUT_S", 20)
_TETO_ITENS = ajustes.inteiro("ML_LISTA_MAX_ITENS", 100)

_RE_ITEM = re.compile(r"^MLB\d{6,}$")
_RE_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

_MIN_PALAVRAS = 3
_MIN_LETRAS = 15


@dataclass(frozen=True)
class ItemLista:
    item_id: str          # anúncio, MLB… — o que a API de listas recebe
    url: str              # endereço do produto (com esquema)
    titulo: str


@dataclass(frozen=True)
class ListaLida:
    lista_id: str
    nome: str
    perfil: str
    dono_id: str
    total: Optional[int]  # o que o Mercado Livre declara; None = não declarou
    itens: Tuple[ItemLista, ...]
    link: str             # o link curto da própria lista (o dela, não o nosso)
    alem_do_teto: int = 0  # declarados além do teto: as páginas deles NÃO foram pedidas
    cortados: int = 0      # lidos, distintos e cortados pelo teto
    faltaram: int = 0      # declarados (dentro do teto) que não chegaram como produto distinto
    excedentes: int = 0    # chegaram MAIS produtos distintos do que o declarado
    repetidos: int = 0     # cartões com anúncio já visto (resposta inconsistente)
    ilegiveis: int = 0     # cartões sem anúncio MLB… ou sem URL de produto
    teto: int = 0

    @property
    def truncada(self) -> bool:
        """A leitura parou ANTES do fim, no teto: não se sabe o que há depois."""
        return self.alem_do_teto > 0 or self.cortados > 0

    @property
    def contagem_confiavel(self) -> bool:
        """O total é conhecido e a resposta bate com ele: nem repetido, nem
        produto a mais. Sem isso não se sabe quantos produtos existem."""
        return self.total is not None and self.repetidos == 0 and self.excedentes == 0

    @property
    def integral(self) -> bool:
        """TODOS os itens declarados foram lidos, são distintos e foram
        entendidos. Só uma lista integral pode ser copiada: o resto seria
        cópia parcial calada."""
        return (self.contagem_confiavel and not self.truncada
                and self.faltaram == 0 and self.ilegiveis == 0)

    def motivo(self) -> str:
        """Por que não é integral, em uma linha ("" se é)."""
        partes = []
        if self.total is None:
            partes.append("total de itens não informado (página e JSON)")
        if self.truncada:
            declarado = (str(max(self.total, len(self.itens) + self.cortados))
                         if self.total is not None else "?")
            partes.append(f"{len(self.itens)}/{declarado} lidos (teto {self.teto})")
        if self.faltaram:
            partes.append(f"{self.faltaram} declarado(s) e não exibido(s)")
        if self.excedentes:
            partes.append(f"inconsistente: {self.excedentes} produto(s) além dos "
                          f"{self.total} declarados")
        if self.repetidos:
            partes.append(f"{self.repetidos} cartão(ões) repetido(s)")
        if self.ilegiveis:
            partes.append(f"{self.ilegiveis} item(ns) ilegível(is)")
        return " · ".join(partes)


# ══════════════════════════════════════════════════════════════════
# PURAS
# ══════════════════════════════════════════════════════════════════
def _titulo(card: dict) -> str:
    for comp in card.get("components") or ():
        if isinstance(comp, dict) and comp.get("type") == "title":
            texto = (comp.get("title") or {}).get("text")
            if isinstance(texto, str):
                return texto.strip()
    return ""


def _classificar(cards: Any, vistos: set) -> Tuple[Tuple[ItemLista, ...], int, int]:
    """(itens válidos NOVOS, cartões ilegíveis, cartões repetidos).

    Item sem id de anúncio `MLB…` ou sem URL de PRODUTO é ILEGÍVEL —
    nunca se adivinha o que é, e ele é CONTADO (quem copia precisa saber
    que a cópia não seria inteira). REPETIDO (anúncio já visto, nesta
    página ou em outra) é contado à parte: nunca vale como produto
    distinto — senão a contagem fecharia com um produto faltando."""
    saida, ilegiveis, repetidos = [], 0, 0
    for card in cards if isinstance(cards, list) else ():
        if not isinstance(card, dict):
            ilegiveis += 1
            continue
        meta = card.get("metadata") or {}
        item_id = str(meta.get("id") or "").strip().upper()
        url = descoberta._com_esquema(descoberta._desescapar(str(meta.get("url") or "")))
        if not _RE_ITEM.match(item_id) or links.cenario_de(url) != links.CENARIO_PRODUTO:
            ilegiveis += 1
            continue
        if item_id in vistos:
            repetidos += 1
            continue
        vistos.add(item_id)
        saida.append(ItemLista(item_id=item_id, url=url, titulo=_titulo(card)))
    return tuple(saida), ilegiveis, repetidos


def itens_de(cards: Any) -> Tuple[ItemLista, ...]:
    """Itens válidos de uma lista de polycards, na ordem, sem repetir."""
    return _classificar(cards, set())[0]


def estado_da_pagina(documento: str) -> Optional[dict]:
    """`appProps.pageProps` da página da lista, ou None.

    O mesmo extrator da descoberta (chaves balanceadas, string e
    escape respeitados), com o marcador da página de lista."""
    if not documento:
        return None
    for atributos, corpo in descoberta._RE_SCRIPT.findall(documento):
        if descoberta._RE_SRC.search(atributos) or '"listId"' not in corpo:
            continue
        for m in re.finditer(r"=\s*(\{)", corpo):
            fim = descoberta._fim_do_objeto(corpo, m.start(1))
            if fim <= 0:
                continue
            cru = corpo[m.start(1):fim]
            if '"listId"' not in cru:
                continue
            try:
                obj = json.loads(cru)
            except Exception:
                continue
            props = descoberta._descer(obj, ("appProps", "pageProps"))
            if isinstance(props, dict) and props.get("listId"):
                return props
    return None


def normalizar(texto: str) -> str:
    """Sem acento, sem pontuação, sem caixa, espaço único."""
    base = unicodedata.normalize("NFKD", texto or "")
    base = "".join(c for c in base if not unicodedata.combining(c)).casefold()
    return " ".join(re.sub(r"[^0-9a-z]+", " ", base).split())


def item_do_texto(texto: str, itens: Tuple[ItemLista, ...]) -> Optional[ItemLista]:
    """O ÚNICO item cujo título completo está no texto, ou None.

    Dois itens do mesmo produto (mesma URL) contam como um. Título
    curto não prova nada e é ignorado."""
    alvo = f" {normalizar(texto)} "
    achados = {}
    for item in itens:
        titulo = normalizar(item.titulo)
        if len(titulo.split()) < _MIN_PALAVRAS or len(titulo.replace(" ", "")) < _MIN_LETRAS:
            continue
        if f" {titulo} " in alvo:
            chave = links.extrai_identidade(item.url).id_produto
            achados.setdefault(chave, item)
    return next(iter(achados.values())) if len(achados) == 1 else None


_RE_URL = re.compile(r"https?://\S+|\b(?:www\.)?\w[\w.-]*\.(?:la|com|br)/\S*", re.I)
_RE_PRECO = re.compile(r"R\$\s*(\d{1,3}(?:\.\d{3})*|\d+)(?:,(\d{2}))?", re.I)


def precos(texto: str) -> set:
    """Valores em reais escritos no texto (R$ 56,90 → '56,90'), sem repetir."""
    return {f"{m.group(1).replace('.', '')},{m.group(2) or '00'}"
            for m in _RE_PRECO.finditer(texto or "")}


def oferta_individual(texto: str) -> Optional[str]:
    """Marca de uma oferta INDIVIDUAL cujo produto não foi reconhecido na
    lista, ou None quando a mensagem é GENÉRICA.

    Por que existe: o mesmo link de lista serve mensagens de produtos
    diferentes. Quando o título não casa com nenhum item (abreviado,
    reescrito), a identidade não pode cair na lista sozinha — duas ofertas
    diferentes virariam uma. A mensagem de UMA oferta anuncia UM preço;
    a de lista não anuncia nenhum, ou anuncia vários.

      exatamente um preço → oferta individual: a marca é o texto da
        mensagem SEM links, SEM números e sem acento/pontuação/caixa
        (mudar o preço não muda a oferta; outro produto muda); cópia do
        mesmo texto em outro grupo dá a mesma marca;
      nenhum ou vários preços → None (genérica: a identidade é a lista).

    Na dúvida, o erro escolhido é o de NÃO fundir: duas ofertas
    diferentes nunca recebem a mesma marca; dois textos da mesma oferta
    escritos de jeitos diferentes podem receber marcas diferentes."""
    if len(precos(texto)) != 1:
        return None
    base = normalizar(_RE_URL.sub(" ", texto or ""))
    base = " ".join(p for p in base.split() if not p.isdigit() and not any(c.isdigit() for c in p))
    if len(base.replace(" ", "")) < _MIN_LETRAS:
        return None
    return hashlib.sha1(base.encode("utf-8")).hexdigest()[:12]


# ══════════════════════════════════════════════════════════════════
# REDE (anônima)
# ══════════════════════════════════════════════════════════════════
async def _pedir(sessao_http: aiohttp.ClientSession, url: str,
                 json_: bool = False) -> Tuple[int, str, str]:
    """(status, url_final, corpo). Erro de rede levanta; o chamador
    decide. Teto de bytes e prazo da descoberta."""
    cabecalhos = dict(descoberta._CABECALHOS)
    if json_:
        cabecalhos["Accept"] = "application/json"
    async with config._SEM_HTTP, asyncio.timeout(_TIMEOUT_S):
        async with sessao_http.get(url, headers=cabecalhos, allow_redirects=True,
                                   timeout=aiohttp.ClientTimeout(total=None)) as resp:
            corpo = await resp.text(errors="ignore")
            return resp.status, str(resp.url), corpo[:descoberta._TETO_BYTES + 1]


def total_declarado(valor: Any) -> Optional[int]:
    """Total de itens como o Mercado Livre escreve: inteiro ≥ 0 (ou texto
    só de dígitos). Ausente, negativo, fracionário, booleano ou texto →
    None. Nunca vira zero por conta própria."""
    if isinstance(valor, bool):
        return None
    if isinstance(valor, int):
        return valor if valor >= 0 else None
    if isinstance(valor, str) and valor.strip().isdigit():
        return int(valor.strip())
    return None


async def _total_pelo_json(lista_id: str, perfil: str, dono: str,
                           sessao_http: aiohttp.ClientSession) -> Optional[int]:
    """2ª fonte do total: pagination.total_results do JSON da 1ª página da
    MESMA lista. None se não confirmar a lista ou não trouxer o total."""
    consulta = urlencode({"idList": lista_id, "limit": _POR_PAGINA, "page": 1,
                          "profilePath": perfil, "userId": dono})
    try:
        status, _, corpo = await _pedir(sessao_http, f"{_API_PAGINAS}?{consulta}", json_=True)
        dados = json.loads(corpo) if status == 200 else None
    except Exception as exc:                            # noqa: BLE001
        log_nrm.warning(f"🛒 ML lista: total pelo JSON falhou ({type(exc).__name__})")
        return None
    if not isinstance(dados, dict) or str(dados.get("id") or "").lower() != lista_id:
        return None
    return total_declarado((dados.get("pagination") or {}).get("total_results"))


def endereco(perfil: str, lista_id: str, oferta: str = "") -> str:
    """Endereço da lista. `oferta` (a marca de `oferta_individual`) vai
    na query: é o que separa, na identidade, duas ofertas da mesma lista."""
    base = f"{_BASE}/social/{perfil}/lists/{lista_id}"
    return f"{base}?oferta={oferta}" if oferta else base


async def ler_pagina(url: str, sessao_http: aiohttp.ClientSession):
    """(url_final, pageProps) de uma página de lista, ou (url_final, None).
    Nunca levanta."""
    try:
        status, final, corpo = await _pedir(sessao_http, url)
    except Exception as exc:                            # noqa: BLE001
        log_nrm.warning(f"🛒 ML lista: página falhou ({type(exc).__name__})")
        return "", None
    if status != 200 or len(corpo) > descoberta._TETO_BYTES:
        log_nrm.warning(f"🛒 ML lista: página HTTP {status} ou acima do teto")
        return final, None
    return final, estado_da_pagina(corpo)


async def ler(perfil: str, lista_id: str, sessao_http: aiohttp.ClientSession,
              teto: Optional[int] = None) -> Optional[ListaLida]:
    """A lista lida até o teto, ou None.

    None quando a página não confirma a MESMA lista, quando falta o
    dono, ou quando qualquer página seguinte falha. Lista MAIOR que o
    teto (ou com item ilegível) volta com `integral` falso e o motivo:
    quem chama decide — e a lista própria não copia lista que não leu
    inteira. Nunca levanta."""
    teto = int(teto if teto is not None else _TETO_ITENS)
    lista_id = (lista_id or "").lower()
    if not _RE_UUID.match(lista_id):
        return None
    _, props = await ler_pagina(endereco(perfil, lista_id), sessao_http)
    if props is None or str(props.get("listId") or "").lower() != lista_id:
        log_nrm.info("🛒 ML lista: estado da página não confirma a lista")
        return None
    dono = str(props.get("listOwnerId") or props.get("userId") or "").strip()
    perfil_real = str(props.get("profilePath") or perfil).strip()
    if not dono.isdigit() or not perfil_real:
        log_nrm.info("🛒 ML lista: página sem dono")
        return None
    # O total NUNCA vira zero por ausência: zero leria só a 1ª página e
    # diria "inteira". Sem ele na página, a 2ª fonte é o JSON da 1ª página
    # (pagination.total_results); sem nenhum dos dois, a lista não é
    # integral — não se sabe quantos produtos existem.
    total = total_declarado(props.get("totalItems"))
    if total is None:
        total = await _total_pelo_json(lista_id, perfil_real, dono, sessao_http)

    vistos: set = set()
    itens, ilegiveis, repetidos = _classificar(props.get("polycards"), vistos)
    itens = list(itens)
    paginas = math.ceil(min(total, teto) / _POR_PAGINA) if total is not None else 1
    for pagina in range(2, paginas + 1):
        consulta = urlencode({"idList": lista_id, "limit": _POR_PAGINA, "page": pagina,
                              "profilePath": perfil_real, "userId": dono})
        try:
            status, _, corpo = await _pedir(sessao_http, f"{_API_PAGINAS}?{consulta}", json_=True)
            dados = json.loads(corpo) if status == 200 else None
        except Exception as exc:                        # noqa: BLE001
            log_nrm.warning(f"🛒 ML lista: página {pagina} falhou ({type(exc).__name__})")
            return None
        if not isinstance(dados, dict) or str(dados.get("id") or "").lower() != lista_id:
            log_nrm.warning(f"🛒 ML lista: página {pagina} não confirma a lista")
            return None
        novos, n_ilegiveis, n_repetidos = _classificar((dados.get("item") or {}).get("polycards"), vistos)
        itens.extend(novos)
        ilegiveis += n_ilegiveis
        repetidos += n_repetidos

    return ListaLida(
        lista_id=lista_id,
        nome=str(props.get("listName") or "").strip(),
        perfil=perfil_real,
        dono_id=dono,
        total=total,
        itens=tuple(itens[:teto]),
        link=descoberta._desescapar(str(props.get("shareLink") or "")),
        alem_do_teto=max(0, total - teto) if total is not None else 0,
        cortados=max(0, len(itens) - teto),
        faltaram=(max(0, min(total, teto) - (len(itens) + ilegiveis))
                  if total is not None else 0),
        excedentes=(max(0, (len(itens) + ilegiveis) - total)
                    if total is not None else 0),
        repetidos=repetidos,
        ilegiveis=ilegiveis,
        teto=teto,
    )
