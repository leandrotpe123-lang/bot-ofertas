"""
SONDA — o que a API oficial de afiliados da Shopee entrega sobre OFERTAS.

Diagnóstico, só leitura. Responde, com a chave do dono, o que a pesquisa
pública de 24/12/2026 não conseguiu provar (as fontes eram de terceiros):

  1. ACESSO     a conta pode CONSULTAR ofertas? (hoje o bot só gera link)
  2. ESQUEMA    quais consultas existem — e se alguma fala de CUPOM ou FEED
  3. PREÇO      productOfferV2 traz preço mínimo, máximo e desconto?
  4. REPETIÇÃO  o mesmo item, perguntado de novo pelo id, vem com o mesmo
                preço? (é a conferência antes de avisar uma oferta)
  5. CATÁLOGO   listItemFeeds/getItemFeedData entregam o catálogo em massa?
                (é o que evita ficar perguntando produto por produto)

NÃO FAZ: não gera link, não publica, não grava em disco, não abre o
Telegram, não toca o banco e não importa nada do bot. Só biblioteca padrão.
Nunca envia `mutation` (`_enviar` recusa).

PROTEÇÃO CONTRA BLOQUEIO
A chave é a MESMA que o bot usa para gerar link. Se a sonda estourasse o
limite da conta, a conversão de link do bot poderia parar junto. Por isso:
  - no máximo _MAX_CHAMADAS por execução, com _PAUSA_S entre elas;
  - nenhuma repetição automática;
  - no primeiro sinal de limite (código 10030 ou HTTP 429) a sonda PARA.

REGRA DE SEGREDO
AppID, senha e assinatura nunca são impressos, nem se a Shopee os devolver.
São duas camadas: o que vem de fora passa por `_limpo`, e TODA linha passa
por `sem_segredo` antes de sair (`executar`). Uma impressão nova que esqueça
a primeira ainda cai na segunda.

CÓDIGO DE SAÍDA
0 sempre que a sonda rodou, mesmo que a Shopee recuse: a resposta está no
texto. Saída diferente de 0 faz a Railway rodar de novo (padrão "On Failure",
até 10 vezes), e cada volta gastaria o limite da chave. 2 = faltam as chaves,
e nenhuma chamada saiu.

Execução: no serviço `achador` da Railway (CLAUDE.md §2), nunca no worker.
    python -u testes_ml/sonda_shopee_ofertas.py
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Dict, List, Optional, Tuple

_ENDPOINT = "https://open-api.affiliate.shopee.com.br/graphql"
_MAX_CHAMADAS = 10
_PAUSA_S = 3.0
_PRAZO_S = 15.0
_ITENS_POR_PAGINA = 50
_LIMITE_ATINGIDO = 10030

# Campos de interesse, na ordem de impressão. A consulta só pede os que o
# esquema da conta declara; sem esquema, pede os que a documentação de
# terceiros confirma.
_CAMPOS_OFERTA = (
    "itemId", "productName", "priceMin", "priceMax", "price",
    "priceDiscountRate", "sales", "ratingStar", "productCatIds", "shopId",
    "shopName", "shopType", "commissionRate", "periodStartTime",
    "periodEndTime",
)
_CAMPOS_SEM_ESQUEMA = (
    "itemId", "productName", "priceMin", "priceMax", "priceDiscountRate",
    "sales", "ratingStar", "shopName", "periodStartTime", "periodEndTime",
)
_PALAVRAS_CUPOM = ("voucher", "coupon", "promo")
_ESCALARES = frozenset({"SCALAR", "ENUM"})

Transporte = Callable[[bytes, Dict[str, str]], Tuple[int, str]]


class Parar(Exception):
    """A sonda encerra aqui; o motivo já está pronto para impressão."""


def _transporte_real(corpo: bytes, cabecalhos: Dict[str, str]) -> Tuple[int, str]:
    pedido = urllib.request.Request(
        _ENDPOINT, data=corpo, headers=cabecalhos, method="POST")
    try:
        with urllib.request.urlopen(pedido, timeout=_PRAZO_S) as resposta:
            return resposta.status, resposta.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as erro:
        return erro.code, erro.read().decode("utf-8", "replace")


class Cliente:
    def __init__(self, app_id: str, senha: str, transporte: Transporte,
                 dormir: Callable[[float], None] = time.sleep,
                 agora: Callable[[], float] = time.time) -> None:
        self._app_id = app_id
        self._senha = senha
        self._transporte = transporte
        self._dormir = dormir
        self._agora = agora
        self.chamadas = 0
        self._segredos = [s for s in (senha, app_id) if s]

    def sem_segredo(self, texto: Any) -> str:
        saida = str(texto)
        for segredo in self._segredos:
            saida = saida.replace(segredo, "***")
        return saida

    def _limpo(self, texto: Any, tamanho: int = 220) -> str:
        """Texto de fora numa linha só. O corte vem depois da troca, para não
        sobrar pedaço de segredo."""
        return " ".join(self.sem_segredo(texto).split())[:tamanho]

    def _enviar(self, consulta: str) -> Tuple[Optional[dict], str]:
        """(dados, "") no sucesso; (None, motivo) quando a Shopee recusa.
        Levanta Parar no limite da conta ou no teto da sonda."""
        if not consulta.lstrip().startswith("{"):
            raise ValueError("a sonda só envia consulta anônima de leitura")
        if self.chamadas >= _MAX_CHAMADAS:
            raise Parar(f"teto da sonda: {_MAX_CHAMADAS} chamadas")
        if self.chamadas:
            self._dormir(_PAUSA_S)
        self.chamadas += 1

        corpo = json.dumps({"query": consulta}, separators=(",", ":"))
        ts = str(int(self._agora()))
        assinatura = hashlib.sha256(
            f"{self._app_id}{ts}{corpo}{self._senha}".encode()).hexdigest()
        self._segredos.append(assinatura)
        cabecalhos = {
            "Authorization": (f"SHA256 Credential={self._app_id},"
                              f"Timestamp={ts},Signature={assinatura}"),
            "Content-Type": "application/json",
        }
        try:
            status, texto = self._transporte(corpo.encode(), cabecalhos)
        except Exception as erro:
            return None, f"rede: {type(erro).__name__}"
        if status == 429:
            raise Parar("a Shopee pediu para diminuir (HTTP 429)")
        try:
            resposta = json.loads(texto)
        except ValueError:
            return None, f"HTTP {status}, resposta que não é JSON"
        if not isinstance(resposta, dict):
            return None, f"HTTP {status}, resposta em formato inesperado"

        erros = resposta.get("errors")
        if erros:
            primeiro = erros[0] if isinstance(erros, list) else erros
            if not isinstance(primeiro, dict):
                return None, self._limpo(primeiro)
            extra = primeiro.get("extensions")
            extra = extra if isinstance(extra, dict) else {}
            codigo = extra.get("code")
            if str(codigo) == str(_LIMITE_ATINGIDO):
                raise Parar(f"limite da conta atingido (código {codigo})")
            detalhe = extra.get("message") or primeiro.get("message") or ""
            return None, f"código {self._limpo(codigo, 20)}: {self._limpo(detalhe)}"
        dados = resposta.get("data")
        if not isinstance(dados, dict):
            return None, f"HTTP {status}, sem dados"
        return dados, ""

    consultar = _enviar


# ── Leitura do esquema ────────────────────────────────────────────
def _nome_do_tipo(tipo: Any) -> Tuple[str, str]:
    """(nome, espécie) por baixo de NON_NULL e LIST."""
    while isinstance(tipo, dict) and tipo.get("ofType"):
        tipo = tipo["ofType"]
    tipo = tipo if isinstance(tipo, dict) else {}
    return tipo.get("name") or "?", tipo.get("kind") or "?"


_TIPO = "type{name kind ofType{name kind ofType{name kind ofType{name kind}}}}"


def ler_consultas(cliente: Cliente) -> Tuple[Dict[str, dict], str]:
    dados, motivo = cliente.consultar(
        "{__schema{queryType{fields{name args{name %s} %s}}}}" % (_TIPO, _TIPO))
    if dados is None:
        return {}, motivo
    campos = (((dados.get("__schema") or {}).get("queryType") or {})
              .get("fields") or [])
    return {c["name"]: c for c in campos if c.get("name")}, ""


def ler_campos(cliente: Cliente, tipo: str) -> Dict[str, Tuple[str, str]]:
    """Campo → (nome do tipo, espécie), do tipo pedido."""
    dados, _ = cliente.consultar(
        '{__type(name:"%s"){fields{name %s}}}' % (tipo, _TIPO))
    campos = ((dados or {}).get("__type") or {}).get("fields") or []
    return {c["name"]: _nome_do_tipo(c.get("type")) for c in campos
            if c.get("name")}


# ── Preço ─────────────────────────────────────────────────────────
def _numero(valor: Any) -> Optional[float]:
    try:
        return float(valor)
    except (TypeError, ValueError):
        return None


def resumo_precos(itens: List[dict]) -> Dict[str, int]:
    """Quantos itens têm preço, e em quantos o mais barato do anúncio está
    muito abaixo do mais caro — a cor barata, ou a variação-isca."""
    com_preco = variacao = isca = com_desconto = 0
    for item in itens:
        minimo, maximo = _numero(item.get("priceMin")), _numero(item.get("priceMax"))
        if minimo:
            com_preco += 1
        if minimo and maximo and maximo > minimo:
            variacao += 1
            isca += minimo < maximo * 0.5
        com_desconto += bool(_numero(item.get("priceDiscountRate")))
    return {"itens": len(itens), "com_preco": com_preco,
            "com_desconto": com_desconto, "preco_varia": variacao,
            "minimo_abaixo_da_metade": isca}


def _nos(dados: Optional[dict], consulta: str) -> List[dict]:
    nos = ((dados or {}).get(consulta) or {}).get("nodes") or []
    return [n for n in nos if isinstance(n, dict)]


# ── Roteiro ───────────────────────────────────────────────────────
def executar(cliente: Cliente, saida: Callable[[str], None] = print) -> Dict[str, Any]:
    def diz(linha: str) -> None:
        saida(cliente.sem_segredo(linha))

    achado: Dict[str, Any] = {
        "acesso": False, "consultas": [], "cupom": [], "precos": {},
        "repetiu": None, "feeds": None, "linhas_do_feed": None, "parou": ""}
    try:
        _roteiro(cliente, diz, achado)
    except Parar as fim:
        achado["parou"] = str(fim)
        diz(f"PAROU: {fim}")
    except Exception as erro:
        # Só o tipo: a mensagem pode carregar o que a Shopee mandou.
        achado["parou"] = f"resposta inesperada ({type(erro).__name__})"
        diz(f"PAROU: {achado['parou']}")
    diz(f"SONDA_SHOPEE|FIM|chamadas={cliente.chamadas}|acesso={achado['acesso']}"
        f"|cupom={achado['cupom'] or 'nao'}|precos={achado['precos'] or 'nao'}"
        f"|repetiu={achado['repetiu']}|feeds={achado['feeds']}"
        f"|linhas_do_feed={achado['linhas_do_feed']}|parou={achado['parou'] or 'nao'}")
    return achado


def _roteiro(cliente: Cliente, diz: Callable[[str], None],
             achado: Dict[str, Any]) -> None:
    diz("1) ESQUEMA")
    consultas, motivo = ler_consultas(cliente)
    achado["consultas"] = sorted(consultas)
    if consultas:
        for nome in sorted(consultas):
            argumentos = ", ".join(a["name"] for a in consultas[nome].get("args") or [])
            diz(f"   {cliente._limpo(nome)}({cliente._limpo(argumentos)})")
        achado["cupom"] = sorted(n for n in consultas
                                 if any(p in n.lower() for p in _PALAVRAS_CUPOM))
        diz(f"   consulta de cupom: {achado['cupom'] or 'nenhuma'}")
    else:
        diz(f"   a conta não mostra o esquema — {motivo}")

    diz("2) OFERTAS")
    campos: Tuple[str, ...] = _CAMPOS_SEM_ESQUEMA
    if "productOfferV2" in consultas:
        conexao, _ = _nome_do_tipo(consultas["productOfferV2"].get("type"))
        no = ler_campos(cliente, conexao).get("nodes", ("", ""))[0]
        declarados = ler_campos(cliente, no) if no else {}
        if declarados:
            diz(f"   campos da oferta: {cliente._limpo(', '.join(sorted(declarados)), 2000)}")
            campos = tuple(c for c in _CAMPOS_OFERTA if c in declarados) or campos
    selecao = " ".join(campos)
    dados, motivo = cliente.consultar(
        "{productOfferV2(sortType:2,page:1,limit:%d){nodes{%s}"
        "pageInfo{page limit hasNextPage}}}" % (_ITENS_POR_PAGINA, selecao))
    if dados is None:
        diz(f"   recusada — {motivo}")
    else:
        achado["acesso"] = True
        itens = _nos(dados, "productOfferV2")
        achado["precos"] = resumo_precos(itens)
        diz(f"   {achado['precos']}")
        for item in itens[:5]:
            diz("   " + " | ".join(
                f"{cliente._limpo(c, 40)}={cliente._limpo(item.get(c), 60)}" for c in campos))
        _conferir_de_novo(cliente, diz, achado, itens)

    diz("3) CATÁLOGO EM MASSA")
    if consultas and "listItemFeeds" not in consultas:
        diz("   a conta não tem listItemFeeds")
        return
    _catalogo(cliente, diz, achado, consultas)


def _conferir_de_novo(cliente: Cliente, diz: Callable[[str], None],
                      achado: Dict[str, Any], itens: List[dict]) -> None:
    alvo = next((i for i in itens
                 if str(i.get("itemId", "")).isdigit() and _numero(i.get("priceMin"))),
                None)
    if alvo is None:
        return
    dados, motivo = cliente.consultar(
        "{productOfferV2(itemId:%s){nodes{itemId priceMin priceMax}}}" % alvo["itemId"])
    nos = _nos(dados, "productOfferV2")
    if not nos:
        diz(f"   conferência por id: sem resposta — {motivo or 'lista vazia'}")
        return
    achado["repetiu"] = _numero(nos[0].get("priceMin")) == _numero(alvo["priceMin"])
    diz(f"   conferência por id: {cliente._limpo(alvo['priceMin'], 40)}"
        f" -> {cliente._limpo(nos[0].get('priceMin'), 40)}")


def _catalogo(cliente: Cliente, diz: Callable[[str], None],
              achado: Dict[str, Any], consultas: Dict[str, dict]) -> None:
    lista = "feeds"
    campos: List[str] = ["datafeedId", "datafeedName", "totalCount", "date"]
    if consultas:
        conexao, _ = _nome_do_tipo(consultas["listItemFeeds"].get("type"))
        declarados = ler_campos(cliente, conexao)
        lista = next((n for n, (_, especie) in declarados.items()
                      if especie == "OBJECT" and n != "pageInfo"), lista)
        do_feed = ler_campos(cliente, declarados[lista][0]) if lista in declarados else {}
        campos = [n for n, (_, especie) in do_feed.items()
                  if especie in _ESCALARES] or campos
    dados, motivo = cliente.consultar(
        "{listItemFeeds(feedMode:FULL){%s{%s}}}" % (lista, " ".join(campos)))
    if dados is None:
        diz(f"   listItemFeeds recusada — {motivo}")
        return
    feeds = (dados.get("listItemFeeds") or {}).get(lista) or []
    feeds = [f for f in feeds if isinstance(f, dict)]
    achado["feeds"] = len(feeds)
    diz(f"   catálogos disponíveis: {len(feeds)}")
    for feed in feeds[:8]:
        diz("   " + " | ".join(
            f"{cliente._limpo(c, 40)}={cliente._limpo(feed.get(c), 60)}" for c in campos))

    chave = next((c for c in campos if c.lower().endswith("feedid")), "")
    if not feeds or not chave or not feeds[0].get(chave):
        return
    dados, motivo = cliente.consultar(
        "{getItemFeedData(%s:%s,offset:0,limit:5){rows{columns updateType}"
        "pageInfo{totalCount hasMore}}}" % (chave, json.dumps(str(feeds[0][chave]))))
    if dados is None:
        diz(f"   getItemFeedData recusada — {motivo}")
        return
    linhas = (dados.get("getItemFeedData") or {}).get("rows") or []
    achado["linhas_do_feed"] = len(linhas)
    for linha in linhas[:2]:
        diz(f"   linha: {cliente._limpo(linha, 900)}")


def main() -> int:
    app_id = os.environ.get("SHOPEE_APP_ID", "")
    senha = os.environ.get("SHOPEE_SECRET", "")
    if not app_id or not senha:
        print("SONDA_SHOPEE|SEM_CHAVE|faltam SHOPEE_APP_ID e SHOPEE_SECRET")
        return 2
    executar(Cliente(app_id, senha, _transporte_real))
    return 0


if __name__ == "__main__":
    sys.exit(main())
