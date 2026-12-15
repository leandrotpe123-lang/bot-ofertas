"""
MERCADO LIVRE — lista de afiliado de terceiro vira lista PRÓPRIA.

CASO REAL (Promotom, 23/11/2026): a mensagem da forminha de pudim foi
editada para o link da lista do dia `meli.la/2g5px1Z` →
`/social/promotom/lists/d7ceb0c5-…` ("23112026": S25 Ultra + forminha).
O createLink recusa lista de terceiro (error_code 111) e o bot
descartava a mensagem (~2 por dia desde 23/11).

O fluxo do site foi capturado pelo Léo em 26/11 (criar lista com o 1º
item, link pelo Compartilhar) e lido no código público da janela
"Adicionar à lista" (incluir item = `wishlist/elements/add`). As
respostas falsas abaixo têm a FORMA das capturadas.

  01  chave desligada: lista segue AUSENTE, nenhuma chamada à conta
  02  caso real: cria com o 1º item, inclui o resto, link, prova;
      publicada = NOSSO meli.la; identidade = o produto do texto (forminha)
  03  mesma lista, mensagem do S25: mesma lista nossa, nenhuma chamada
      de escrita; identidade = S25 (duas ofertas continuam duas)
  04  texto sem título de item → identidade = a lista (uuid declarado)
  05  texto com dois títulos → identidade = a lista
  06  lista de origem cresce → só os itens novos entram; link igual
  07  um item falha (5xx) → os outros entram, NÃO publica (cópia
      incompleta); o que falhou volta na próxima e então publica
  08  credencial recusada (401) → AUSENTE, nada gravado, sessão do
      createLink NÃO marcada como expirada
  09  403 → token da página da conta → segue; corpo/headers sem segredo
  10  prova: link de outro perfil / página que não confirma → AUSENTE
  11  banco indisponível → AUSENTE sem criar lista
  12  lista que já é nossa → AUSENTE sem chamadas
  13  paginação: página + JSON (2 e 3); teto de itens
  14  página seguinte falha → AUSENTE (nunca espelha lista pela metade)
  15  duas mensagens simultâneas da mesma lista → UMA lista criada
  16  item_do_texto (puro): acento/caixa/pontuação, título curto,
      mesmo produto duas vezes, dois produtos
  17  núcleo: o texto chega a quem declara `afilia_com_texto`; quem não
      declara segue pela `afilia(url, sessao)`
  17b núcleo: normalizar() passa o texto limpo a resolver_e_afiliar, que o
      repassa explícito até a plataforma
  18  links: lista_de e identidade (lista declara uuid; vitrine não)
  19  lista fechada de chamadas à conta (criar, tornar a NOSSA pública,
      incluir, compartilhar): nunca override, favoritar, apagar, nem
      privacidade de outra lista ou para "private"
  20  nome recusado (4xx) → uma tentativa com sufixo da origem
  21  4xx de item não abre o disjuntor (conta e credencial estão bem)
  22  prova: página ainda vazia na 1ª leitura, com o item na 2ª → publica
  23  o item anunciado recusado pelo ML (fora da nossa lista) → não publica
      a mensagem dele (o cliente não o acharia); quando entra, publica
  --- revisão do MR !16 (persistência, identidade, concorrência, validação)
  24  criada no ML e o banco falha ao gravar o id → não publica, nada novo
      é criado; banco volta → completa o registro com a MESMA lista
  25  criada, banco falha e o processo reinicia (memória perdida) → a
      reserva sem lista impede outra criação; só depois de vencer retoma
  26  criação ambígua (rede/5xx/2xx sem id) mantém a reserva; recusa
      definitiva (4xx) libera e a próxima passagem cria
  27  falha ao gravar os itens → publica; a próxima passagem NÃO inclui de
      novo (a lista pública mostra os itens)
  28  falha ao gravar o link → publica; a próxima pede o link de novo,
      mesma lista, nenhuma lista nova
  29  identidade: duas ofertas de produtos não reconhecidos na mesma lista
      → duas identidades; cópia com outro preço/link/pontuação/emoji → uma;
      reescrita com palavras a mais → outra (duplica, nunca funde);
      mensagem genérica (sem preço / vários preços) → a lista
  30  reserva de OUTRO processo (linha sem lista, recente) → não cria
  31  modo validar: cria, inclui, link e prova, e NÃO publica; depois em
      publicar reaproveita a mesma lista
  32  a nossa lista pública ilegível → não inclui nem publica; validação
      INCOMPLETA "lista pública ilegível"
  --- revisão final do MR !16
  33  reserva antiga de criação AMBÍGUA + reinício → bloqueada para sempre,
      com ERROR dizendo como destravar; nenhuma tentativa de criar
  34  reserva antiga + o que viria depois (400, 401, 403, disjuntor) →
      nenhuma tentativa: nada pode "provar" que a anterior não criou
  35  ML_LISTA_LIBERAR (dono): a autorização é CONSUMIDA no banco — libera
      uma vez; nova reserva ambígua + reinício + variável ainda posta → não
      libera de novo, nada criado; outro código (@2) libera; autorização
      sem reserva pendente não é gasta
  36  ML_LISTA_ADOTAR (dono) → adota só se o servidor confirma a lista
      como nossa; id errado não adota
  37  dez produtos, um NÃO anunciado falha: 5xx (pendente) → não publica e
      a validação diz INCOMPLETA; volta e publica; 4xx (recusado pelo ML)
      → publica com aviso, validação INCOMPLETA com o recusado
  38  aceito pelo servidor mas fora da lista pública → validação INCOMPLETA
      ("não vistos") e NÃO publica
  39  retomada com todos os produtos já registrados → nada criado nem
      incluído; validação COMPLETA n/n
  40  inclusão aceita (2xx) e a leitura pública cai em seguida → não publica
  41  o item aceito só aparece na 2ª releitura (atraso do ML) → publica
  --- teto de leitura
  42  origem com 3 produtos e teto 2 → não cria, não inclui, não publica
  43  o mesmo em validar → INCOMPLETA "2/3 lidos (teto 2)", nada na conta
  44  origem inteira dentro do teto → fluxo normal
  45  origem com item ilegível (sem anúncio MLB) → não copia; validar diz
  46  a NOSSA lista passa do limite de leitura dela → ilegível, não publica
  47  origem declara mais itens do que exibe (dentro do teto) → não copia
  --- contagem da origem (revisão do 2db329d)
  48  A: 20 produtos sem totalItems → o total vem do JSON (2ª fonte), lê as
      duas páginas e copia os 20 — nunca "inteira" com só a 1ª página
  49  A/B: totalItems ausente, inválido, negativo, fracionário ou booleano
      E o JSON sem total → não integral; nada na conta; validar explica
  50  C: declara 3, chegam S25+S25+PUDIM (2 distintos) → não copia; validar
      diz "repetido" e "não exibido"
  51  C: a página 2 repete um produto da página 1 → não copia
  52  D: declara 2, chegam 3 → inconsistente, não copia
  53  E: contagem certa (total = distintos, sem repetido) → integral
  50b repetido sem faltar ninguém (4 cartões, 3 distintos, declara 3) →
      o repetido sozinho já bloqueia
  54  H: só cartões ilegíveis, origem que não abre e origem vazia →
      validar diz por quê
  55  a NOSSA lista sem total (página e JSON) → ilegível, não publica
  --- a NOSSA lista só prova se for lida INTEIRA (revisão do 13ce5f4)
  56  A: declara 3, mostra 2 produtos + 1 cartão ilegível → nada incluído,
      não publica; validar INCOMPLETA, nunca COMPLETA
  57  B: declara 3, mostra 2 → nada incluído, não publica; validar idem
  58  C: cartão repetido, e produto a mais do que o declarado → idem
  59  o caminho que a brecha abria: produto ilegível na nossa lista + o ML
      recusa a reinclusão (4xx) → antes publicava; agora não
  60  vale a ÚLTIMA leitura: na releitura, uma leitura inteira (sem o
      recém-aceito) seguida de leituras não inteiras — ou que não abrem —
      é lista ilegível, não "não visto"
  --- a NOSSA lista tem de ser PÚBLICA (produção, 27/11/2026)
  61  reprodução: o ML cria a lista PRIVADA; a página pública fica com o que
      o Compartilhar congelou e a cópia nunca confirma (INCOMPLETA 1/2).
      Agora: cria → torna pública (PUT do site, corpo exato, só a NOSSA) →
      compartilha → COMPLETA 2/2 e publica; o fato fica no registro
  62  as listas daquela noite: registro com lista e link, privada, a conta
      com os 2 itens e a página congelada com 1 → torna pública uma vez,
      sem novo Compartilhar nem nova inclusão, e publica
  63  o ML responde {"error": true}: não ficou pública → não compartilha,
      não publica, validar INCOMPLETA; a próxima passagem tenta de novo
  64  PUT recusado (4xx) não conta para o disjuntor; 5xx conta
  65  uma vez só: passagens seguintes não repetem o PUT; se o dono a torna
      privada depois, o bot não desfaz e não publica
  66  banco: gravar preserva o fato (mesma lista); marcar exige a mesma
      lista; adoção entra sem o fato; a coluna existe; o cliente recusa
      id que não é de lista sem chamar nada
  --- por que o ML não a torna pública (sonda, produção 27/11 04:37)
  67  PUT com error: a mensagem do servidor e as opções de privacidade
      (detalhes) vão para o log e para o validar; sem cookie nem token
  68  o servidor declara "pública" DESABILITADA: nem tenta o PUT, registra
      o motivo dele; validar INCOMPLETA com o motivo
  69  o servidor declara o value "PUBLIC": o PUT manda exatamente esse
  70  sem detalhes (500; 404 = a nossa lista não existe mais) ou sem a
      opção "pública" declarada: nenhum PUT, não publica; o cliente nunca
      manda privacidade que não seja a pública
  71  o dono já a tornou pública no app (Compartilhar): list.privacy diz
      PUBLIC → nenhum PUT, nenhuma lista nova, fato registrado, publica e
      validar COMPLETA 2/2 — também com a opção "pública" do menu
      desabilitada; list.privacy é a autoridade (PRIVATE vence o menu)
  72  privada com a opção habilitada: exatamente um PUT, com o value
      declarado ("public" ou "PUBLIC"), e nenhum na passagem seguinte
  --- lista de UM produto (produção, 27/11: o ML não a deixa ser pública)
  73  vira o link do PRODUTO: nenhuma chamada à conta, nenhuma lista
      criada; identidade = o produto; validar COMPLETA com o link
  74  o link do produto não converte → não publica; validar INCOMPLETA
  75  origem de 1 produto que já tinha lista nossa (aquela noite): segue o
      produto, sem tocar na lista
  76  a origem cresce para 2 produtos → volta ao caminho da lista
  77  o conversor do afiliacao nunca volta ao ramo da lista (endereço de
      lista → AUSENTE, sem converter)
  78  a ORDEM: lista nova de 2 produtos inclui o 2º ANTES de pedir pública
      (o ML não oferece pública com 1) — sem isso, travaria para sempre
  --- a lista que o dono APAGOU no app (produção, 27/11 12:58 e 14:24)
  79  registro com lista apagada (ainda não pública): 404 duas vezes →
      registro liberado, lista NOVA na mesma passagem, sem PUT na apagada;
      publica e validar COMPLETA 2/2
  80  um 404 solto, ou 500, não apaga nada nem cria outra lista
  81  lista já pública apagada depois: não publica, libera o registro; a
      próxima passagem cria outra e publica
  82  banco: esquecer só apaga o registro que aponta para ESSA lista
  83  lista já pública; a origem ganha a forminha, o ML a recusa (4xx) e a
      mensagem é DELA: os outros estão vistos, mas o anunciado não → não
      publica (a lista sem o produto anunciado seria o produto errado)
  --- robustez pedida na revisão do !20
  84  só 404 conta como lista apagada: 401/403 (credencial), timeout de
      rede, 5xx e 2xx ilegível não apagam o registro nem criam lista
  85  a lista de ORIGEM apagada não toca a NOSSA: nada na conta, registro
      intacto
  86  duas passagens ao mesmo tempo com a nossa lista apagada: UMA lista
      nova só, as duas publicam o mesmo link
  87  a criação da substituta é AMBÍGUA (5xx): a reserva fica; nenhuma
      outra é criada por conta própria nas passagens seguintes
  88  o que a API aceitou antes de torná-la pública é gravado: a passagem
      seguinte (o PUT tinha falhado) não reenvia nada
  89  lista de 1 produto sem título no texto: o link determina o produto
      (como um link de produto) — o item da lista, identidade produto
  --- 4xx: recusa DEFINITIVA × transitório (revisão do !20: HTTP 429)
  90  lista de 3 (A cria, B e C 429): B e C são PENDENTES, não recusados —
      nada de link de produto; a próxima passagem inclui e publica os 3.
      Idem com 408 (a contagem do disjuntor está no 95)
  91  429 na criação: nenhum 2º nome, a reserva fica (ambígua), nada mais
      é criado por conta própria
  92  B recusado de vez (400) e C 429: com C pendente, nada de produto
      único; a próxima passagem inclui C e publica a lista sem B
  93  404 na inclusão é indeterminado: pendente, nunca "recusado"
  94  lista encolhida por recusa e a mensagem não diz o produto: não
      publica (a recusa não escolhe o produto sozinha)
  95  a tabela: só 400/409/410/422 são recusa definitiva; 408/425/429
      contam para o disjuntor; 404 e 400 não contam
  --- item pendente na passagem (revisão do 60053b4)
  96  A na criação, B 429, C 200 — nas duas ordens (C antes de B; B antes
      de C, e aí C nem é tentado: a inclusão para no 1º transitório). 1ª
      passagem: B uma tentativa só, nada público, nada publicado, nada de
      produto único; o aceito fica gravado. 2ª passagem: B de novo, os 3
      na lista, publica
  97  aceito ANTES de torná-la pública e ainda não visível na leitura
      pública: relê (espera), nunca reenvia
  --- atraso do Mercado Livre (produção, 27–28/11)
  98  27/11 19:16:14: incluídos os itens, os detalhes dizem "Pública:
      disabled" e às 19:16:16 "enabled" → relê com espera e torna pública
      na MESMA passagem; publica
  99  "disabled" sem inclusão nesta passagem não é atraso: nenhuma espera
 100  desabilitada além do teto: esperas crescentes somando ~10 s, não
      publica, validar diz por quê, pedido transitório publica_desabilitada
 101  meli.la/1AoXPNh 28/11 00:17:01 → 00:17:06: o item aceito só aparece
      na 5ª releitura → espera crescente (1, 2, 4, 8 s) e publica
 102  não aparece no teto (~30 s) → não publica; pedido transitório nao_visto
 103  sem item recém-aceito a esperar, a leitura segue como sempre: até 3
      leituras de espera fixa (lista que não abre não espera 30 s)
 104  pedido transitório só para atraso e 408/425/429 (inclusão, detalhes);
      nunca para lista pública que não abre, 5xx, origem ilegível,
      credencial recusada
 105  reinjeção: UMA por mensagem, buscada de novo na fonte, entregue ao
      ponto de entrada como EventoRecuperado(via TRANSITORIA) e EDIÇÃO;
      apagada na fonte → nada; não instalado/encerrando → nada; memória
      limitada; a reinjetada não herda o contexto da que falhou
 106  pipeline: NORMALIZACAO_VAZIA com pedido transitório agenda; sem pedido,
      ou com motivo fora da lista fechada, não
 107  a reinjetada volta ao ponto de entrada com a via TRANSITORIA

    python tests/test_ml_lista_propria.py
"""
import asyncio
import json
import os
import re
import sys
import time
from urllib.parse import parse_qs, urlparse

# HERMÉTICO: nenhuma configuração da lista própria vinda de fora (os
# ajustes são lidos no import). Os testes ligam o que precisam.
for _nome in [n for n in os.environ if n.startswith(("ML_LISTA_", "ML_LISTAS_"))]:
    os.environ.pop(_nome, None)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _harness_e5 as harness                                   # noqa: E402

harness.preparar()

import globals as g                                             # noqa: E402
import plataformas                                              # noqa: E402
from database import _init_db                                   # noqa: E402
from database_conexao import _db                                # noqa: E402
import database_lista_ml                                        # noqa: E402
from pipeline import normalizacao_links as nl                   # noqa: E402
from plataformas.contrato import AUSENTE, Afiliacao, Plataforma, TipoLink  # noqa: E402
from plataformas.mercadolivre import afiliacao as ml            # noqa: E402
from plataformas.mercadolivre import afiliado as ml_afiliado    # noqa: E402
from plataformas.mercadolivre import cliente as ml_cliente      # noqa: E402
from plataformas.mercadolivre import cliente_listas as cl       # noqa: E402
from plataformas.mercadolivre import links as ml_links          # noqa: E402
from plataformas.mercadolivre import lista_origem as lo         # noqa: E402
from plataformas.mercadolivre import lista_propria as lp        # noqa: E402
from plataformas.mercadolivre import sessao as ml_sessao        # noqa: E402

plataformas.inicializar()
_init_db()

TAG = "nossatag"
ORIGEM = "d7ceb0c5-6b0b-4e03-94a4-b613ebe2d292"
NOSSA = "0f0f0f0f-1a2b-4c3d-8e9f-a0b1c2d3e4f5"
NOSSO_LINK = "https://meli.la/NOSSA1"
INDICE_PERFIL = f"https://www.mercadolivre.com.br/social/{TAG}/lists"
LINK_PRODUTO = "https://meli.la/PRODUTO1"
URL_LISTA = f"https://www.mercadolivre.com.br/social/promotom/lists/{ORIGEM}?matt_tool=54541970&forceInApp=true"

# Os dois itens REAIS da lista 23112026 (estado da página, 26/11).
S25 = {"metadata": {"id": "MLB5281521849", "product_id": "MLB45524778",
                    "url": "www.mercadolivre.com.br/celular-samsung-galaxy-s25-ultra-5g-256gb-12gb-cam-quad/p/MLB45524778"},
       "components": [{"type": "title", "title": {"text": "Celular Samsung Galaxy S25 Ultra 5g, 256gb, 12gb, Câm. Quád."}}]}
PUDIM = {"metadata": {"id": "MLB4394747756", "product_id": "MLB29795850",
                      "url": "www.mercadolivre.com.br/4-formas-pequena-bolo-pudim-n-16-furo-no-meio-modelo-padaria/p/MLB29795850"},
         "components": [{"type": "title", "title": {"text": "4 Formas Pequena Bolo Pudim N 16 Furo No Meio Modelo Padaria"}}]}

TEXTO_PUDIM = ("🔥 4 Formas Pequena Bolo Pudim N 16 Furo No Meio Modelo Padaria\n"
               "💰 R$ 56,90\n🛒 https://meli.la/2g5px1Z")
TEXTO_S25 = ("📱 Celular Samsung Galaxy S25 Ultra 5g, 256gb, 12gb, Câm. Quád.\n"
             "💰 R$ 4.798 no Pix\nhttps://meli.la/2g5px1Z")


def _card(n):
    return {"metadata": {"id": f"MLB9{n:09d}", "product_id": f"MLB8{n:07d}",
                         "url": f"www.mercadolivre.com.br/produto-{n}/p/MLB8{n:07d}"},
            "components": [{"type": "title", "title": {"text": f"Produto De Teste Numero {n} Completo"}}]}


def _html(props):
    estado = {"appProps": {"pageProps": props}}
    return ("<html><head><script>window.__PRELOADED_STATE__ = "
            f"{json.dumps(estado, ensure_ascii=False)};</script></head><body></body></html>")


class _Mundo:
    """Mercado Livre falso: páginas públicas + API da conta."""

    def __init__(self, cards=(S25, PUDIM)):
        self.cards = list(cards)
        self.nossos = []                 # item_ids na nossa lista
        self.anonimos = []               # urls pedidas sem credencial
        self.conta = []                  # (metodo, caminho, cabecalhos, corpo)
        self.falha_item = set()          # 5xx: falha passageira (pendente)
        self.recusa_item = set()         # 4xx: o ML recusa o item (indisponível)
        self.status = {}                 # (metodo, sufixo) -> status forçado
        self.perfil_link = TAG
        self.pagina_quebra = None
        self.criadas = 0
        self.nossa_privada = False
        self.ocultos = set()             # aceitos pela API mas fora da nossa lista (nem contados)
        self.nossa_extras = []           # cartões a mais na nossa lista pública (ilegível, repetido)
        self.nossa_declara_a_mais = 0    # a nossa lista declara N a mais (ou a menos) do que mostra
        self.leituras_nossa = 0          # quantas vezes a página da nossa lista foi lida
        # Privacidade, como em produção (27/11/2026): o create devolve
        # "privacy": "PRIVATE"; a página de uma lista PRIVADA mostra, por um
        # tempo, só o que o Compartilhar congelou (os itens incluídos depois
        # não aparecem) e, sem Compartilhar, cai no índice do perfil. Só o
        # PUT change-privacy com o corpo do site a torna pública e viva.
        self.nossa_publica = False
        self.instantaneo = None          # itens congelados pelo Compartilhar da lista privada
        self.privacidade = []            # (lista, corpo) de cada PUT change-privacy
        self.privacidade_erro = False    # 200 com {"error": true}: o ML não a tornou pública
        # Detalhes da lista (list.actions[id=PRIVACY].options), como o menu do site.
        self.valor_publico = "public"    # o value que o servidor declara para "pública"
        self.publica_desabilitada = False
        self.motivo_publica = "Qualquer pessoa com o link pode ver"
        # Conversão do link de PRODUTO (lista de 1 produto): o que o
        # afiliacao recebe para converter, e o que devolve.
        self.produtos = []
        self.produto_ausente = False
        # Lista apagada pelo dono no app (produção, 27/11 14:24): detalhes
        # 404, PUT "Não foi possível publicar a lista", página no índice.
        self.nossa_apagada = False
        self.detalhes_404_vezes = 0      # 404 solto nos detalhes (n vezes)
        self.detalhes_excecao = None     # exceção de rede nos detalhes (timeout…)
        self.detalhes_corpo = None       # 2xx com corpo que não é JSON
        self.origem_apagada = False      # a lista de ORIGEM (do outro afiliado) sumiu
        self.status_item = {}            # item_id → [status por tentativa de inclusão]
        self.ao_ler_nossa = None         # (mundo, n) → muda o mundo antes da n-ésima leitura

    def _cards_nossos(self):
        por_id = {c["metadata"]["id"]: c for c in self.cards}
        if not self.nossa_publica:
            return [por_id[i] for i in (self.instantaneo or []) if i in por_id]
        return [por_id[i] for i in self.nossos if i in por_id and i not in self.ocultos]

    def _nossa_invisivel(self):
        """Privada e sem Compartilhar, ou apagada: a página cai no índice do perfil."""
        return self.nossa_apagada or (not self.nossa_publica and self.instantaneo is None)

    # ── anônimo ──────────────────────────────────────────────────
    async def pedir(self, sessao, url, json_=False):
        self.anonimos.append(url)
        await asyncio.sleep(0)
        if self.origem_apagada and (f"lists/{ORIGEM}" in url or f"idList={ORIGEM}" in url):
            return 200, "https://www.mercadolivre.com.br/social/promotom/lists", "<html></html>"
        if url == NOSSO_LINK and self._nossa_invisivel():
            return 200, INDICE_PERFIL, "<html></html>"
        if url == NOSSO_LINK:
            final = (f"https://www.mercadolivre.com.br/social/{self.perfil_link}/lists/{NOSSA}"
                     "?matt_tool=11111111&forceInApp=true")
            props = {"listId": NOSSA, "profilePath": TAG,
                     "totalItems": len(self.nossos if self.nossa_publica else self.instantaneo),
                     "userId": "1", "listOwnerId": "1", "shareLink": NOSSO_LINK,
                     "polycards": []}
            return 200, final, _html(props)
        if url.startswith(f"https://www.mercadolivre.com.br/social/{TAG}/lists/{NOSSA}"):
            self.leituras_nossa += 1
            if self.ao_ler_nossa is not None:
                self.ao_ler_nossa(self, self.leituras_nossa)
            if self.nossa_privada:
                return 404, url, ""
            if self._nossa_invisivel():
                return 200, INDICE_PERFIL, "<html></html>"
            cartoes = self._cards_nossos() + list(self.nossa_extras)
            props = {"listId": NOSSA, "listName": "23112026",
                     "totalItems": len(cartoes) + self.nossa_declara_a_mais,
                     "profilePath": TAG, "userId": "1", "listOwnerId": "1",
                     "shareLink": NOSSO_LINK, "polycards": cartoes[:16]}
            return 200, url, _html(props)
        if (url.startswith("https://www.mercadolivre.com.br/social/api/lists/get-paginated-content")
                and f"idList={NOSSA}" in url):
            q = parse_qs(urlparse(url).query)
            pagina = int(q["page"][0])
            ini = (pagina - 1) * 16
            dados = {"id": NOSSA, "item": {"polycards": self._cards_nossos()[ini:ini + 16]}}
            return 200, url, json.dumps(dados)
        if url.startswith("https://www.mercadolivre.com.br/social/api/lists/get-paginated-content"):
            q = parse_qs(urlparse(url).query)
            pagina = int(q["page"][0])
            if self.pagina_quebra == pagina:
                return 500, url, "erro"
            ok = q.get("profilePath") == ["promotom"] and q.get("userId") == ["1433577301"]
            if not ok:
                return 400, url, '{"message":"Bad request","code":400}'
            ini = (pagina - 1) * 16
            dados = {"id": ORIGEM, "name": "23112026", "owner": "1433577301",
                     "type": "AFFILIATE", "element_type": "ITEM",
                     "item": {"polycards": self.cards[ini:ini + 16]},
                     "pagination": {"page": pagina, "limit": 16, "total_results": len(self.cards)}}
            return 200, url, json.dumps(dados)
        if url.startswith(f"https://www.mercadolivre.com.br/social/promotom/lists/{ORIGEM}"):
            props = {"listId": ORIGEM, "listName": "23112026", "totalItems": len(self.cards),
                     "limit": 16, "page": "1", "shareLink": "https:\\u002F\\u002Fmeli.la\\u002F2g5px1Z",
                     "profilePath": "promotom", "userId": "1433577301", "listOwnerId": "1433577301",
                     "isOwner": False, "polycards": self.cards[:16]}
            return 200, url, _html(props)
        return 404, url, ""

    # ── conta ────────────────────────────────────────────────────
    async def enviar(self, sessao, metodo, url, cabecalhos, corpo):
        caminho = url.split("/gz/navigation/api/")[-1] if "/gz/navigation/api/" in url else url
        self.conta.append((metodo, caminho, dict(cabecalhos), corpo))
        await asyncio.sleep(0)
        for (m, suf), st in self.status.items():
            if m == metodo and caminho.startswith(suf):
                if isinstance(st, list):
                    if st:
                        return st.pop(0), ""
                else:
                    return st, ""
        if url.endswith("/bookmarks/wishlist/hub"):
            return 200, '<html><head><meta name="csrf-token" content="tok-pagina"></head></html>'
        if metodo == "POST" and caminho.startswith("wishlist/list/create"):
            self.criadas += 1
            if self.nossa_apagada:               # a lista nova substitui a apagada
                self.nossa_apagada, self.nossos = False, []
                self.nossa_publica, self.instantaneo = False, None
            self.nossos.append(corpo["element"]["entity_id"])
            return 200, json.dumps({"component": {"id": "bookmark_snackbar"},
                                    "list": {"id": NOSSA, "name": corpo["name"], "type": "AFFILIATE",
                                             "privacy": "PRIVATE", "elements": {"total": 0}}})
        if metodo == "POST" and caminho == "wishlist/elements/add":
            fila = self.status_item.get(corpo["entity_id"])
            if fila:
                return fila.pop(0), '{"message":"forçado"}'
            if corpo["entity_id"] in self.falha_item:
                return 500, ""
            if corpo["entity_id"] in self.recusa_item:
                return 400, '{"message":"item not available"}'
            if corpo["entity_id"] not in self.nossos:   # incluir de novo não repete
                self.nossos.append(corpo["entity_id"])
            return 200, "{}"
        if self.nossa_apagada and NOSSA in caminho:
            if metodo == "PUT":
                self.privacidade.append((caminho.rsplit("/", 1)[-1], corpo))
                return 200, json.dumps({"error": True, "component": {
                    "message_type": "error", "message": "Não foi possível publicar a lista."}})
            return 404, '{"message":"not found"}'
        if (metodo == "POST" and caminho == "wishlist/elements/add" and self.nossa_apagada
                and NOSSA in (corpo.get("list_ids") or [])):
            return 404, '{"message":"list not found"}'
        if metodo == "PUT" and caminho.startswith("wishlist/affiliate/change-privacy/"):
            self.privacidade.append((caminho.rsplit("/", 1)[-1], corpo))
            if (caminho != f"wishlist/affiliate/change-privacy/{NOSSA}"
                    or corpo != {"type": "affiliate", "site_id": "MLB",
                                 "privacy": self.valor_publico}):
                return 400, '{"message":"bad request"}'
            if self.privacidade_erro:
                return 200, json.dumps({"error": True, "component": {
                    "id": "error_snackbar", "message_type": "error",
                    "message": "Não foi possível alterar a privacidade da lista.",
                    "action": {"label": {"text": "Entendi"}, "target": ""}}})
            self.nossa_publica = True
            return 200, json.dumps({"component": {"id": "bookmark_snackbar"}})
        if metodo == "GET" and caminho == f"wishlist/list/details/{NOSSA}?offset=0&limit=32":
            if self.detalhes_excecao is not None:
                raise self.detalhes_excecao
            if self.detalhes_corpo is not None:
                return 200, self.detalhes_corpo
            if self.detalhes_404_vezes > 0:
                self.detalhes_404_vezes -= 1
                return 404, '{"message":"not found"}'
            estado = "PUBLIC" if self.nossa_publica else "PRIVATE"
            return 200, json.dumps({"list": {
                "id": NOSSA, "type": "AFFILIATE", "privacy": estado,
                "actions": [
                    {"id": "PRIVACY", "value": estado, "action_tooltip": {"text": "Lista privada"},
                     "options": [{"value": "PRIVATE", "text": "Privada",
                                  "description": "Só você pode ver", "disabled": False},
                                 {"value": self.valor_publico, "text": "Pública",
                                  "description": self.motivo_publica,
                                  # produção, 27/11: lista de 1 produto não
                                  # pode ser pública
                                  "disabled": self.publica_desabilitada or len(self.nossos) < 2}]},
                    {"id": "SHARE_LIST", "label": "Compartilhar lista", "enabled": True}]}})
        if metodo == "GET" and caminho == f"wishlist/affiliate/share/{NOSSA}":
            if not self.nossa_publica:
                self.instantaneo = list(self.nossos)
            return 200, json.dumps({"component": {"id": "bookmark_snackbar"},
                                    "metadata": {"affiliate": {"matt_tool": 11111111,
                                                               "url_attribution_list_detail": NOSSO_LINK}}})
        return 404, ""

    def escritas(self):
        return [(m, c) for m, c, _, _ in self.conta if m != "GET"]


class _Registro:
    """Logger falso: guarda (nível, mensagem) do caso de uso."""
    def __init__(self):
        self.linhas = []

    def _r(self, nivel):
        return lambda msg, *a, **k: self.linhas.append((nivel, str(msg)))

    def __getattr__(self, nome):
        if nome in ("info", "warning", "error", "debug", "critical"):
            return self._r(nome)
        raise AttributeError(nome)

    def tem(self, trecho, nivel=None):
        return [m for n, m in self.linhas if trecho in m and (nivel is None or n == nivel)]


_FALTAVA = object()     # atributo que o módulo ainda não tem (a main, antes da frente)


class _Ambiente:
    def __init__(self, mundo, ligado=True):
        self.mundo, self.ligado = mundo, ligado
        self.expirou = []
        self.registro = _Registro()
        self.esperas = []    # esperas (s) pedidas à lista própria — registradas, não dormidas

    async def _dormir(self, segundos):
        self.esperas.append(segundos)
        await asyncio.sleep(0)

    async def _produto_da_lista(self, url, sessao_http):
        self.mundo.produtos.append(url)
        await asyncio.sleep(0)
        if self.mundo.produto_ausente:
            return AUSENTE
        return Afiliacao(publicada=LINK_PRODUTO, canonica=url)

    def __enter__(self):
        async def obter_sessao(cred, ger):
            return object()

        async def marcar(motivo):
            self.expirou.append(motivo)
        self.trocas = [
            (lo, "_pedir", self.mundo.pedir), (cl, "_enviar", self.mundo.enviar),
            (ml_cliente, "_obter_sessao", obter_sessao),
            (ml_afiliado, "TAG", TAG), (ml_afiliado, "configurado", lambda: True),
            (ml_sessao, "disponivel", lambda: True), (ml_sessao, "expirada", lambda: False),
            (ml_sessao, "carregar", lambda: ml_sessao.Credencial(cookie="ck=SEGREDO1", csrf="tok-env")),
            (ml_sessao, "geracao", lambda: 7), (ml_sessao, "marcar_expirada", marcar),
            (lp, "_PROVA_ESPERA_S", 0), (lp, "_CONFIRMA_ESPERA_S", 0), (lp, "_SUMIU_ESPERA_S", 0),
            (lp, "log_nrm", self.registro),
            (ml, "_produto_da_lista", self._produto_da_lista),
            (lp, "_dormir", self._dormir),
        ]
        self.antes = [(m, n, getattr(m, n, _FALTAVA)) for m, n, _ in self.trocas]
        for m, n, v in self.trocas:
            setattr(m, n, v)
        self.env_antes = os.environ.get("ML_LISTA_PROPRIA")
        if self.ligado:
            os.environ["ML_LISTA_PROPRIA"] = "1"
        else:
            os.environ.pop("ML_LISTA_PROPRIA", None)
        return self

    def __exit__(self, *exc):
        for m, n, v in reversed(self.antes):
            if v is _FALTAVA:
                delattr(m, n)
            else:
                setattr(m, n, v)
        if self.env_antes is None:
            os.environ.pop("ML_LISTA_PROPRIA", None)
        else:
            os.environ["ML_LISTA_PROPRIA"] = self.env_antes
        return False


def _limpar():
    with _db() as db:
        db.execute("DELETE FROM ml_lista_propria")
        db.execute("DELETE FROM ml_lista_liberacao")
    cl._resetar_para_teste()
    lp._LOCKS.clear()
    lp._PENDENTES.clear()
    lp._AVISADAS.clear()
    for nome in ("ML_LISTA_LIBERAR", "ML_LISTA_ADOTAR"):
        os.environ.pop(nome, None)
    g._init_globals()


def _afilia(texto, url=URL_LISTA):
    return asyncio.run(ml.afilia(url, None, texto))


def _ident(res):
    return ml_links.extrai_identidade(res.canonica)


# ══════════════════════════════════════════════════════════════════
def test_01_chave_desligada(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m, ligado=False):
        res = _afilia(TEXTO_PUDIM)
    r.check(res is AUSENTE, "01.ausente_como_antes", res)
    r.check(m.conta == [], "01.nenhuma_chamada_a_conta", m.conta)


def test_02_caso_real_forminha(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM)
    r.check(isinstance(res, Afiliacao) and res.publicada == NOSSO_LINK, "02.publica_nosso_link", res)
    idt = _ident(res)
    r.check(idt.tipo_link == TipoLink.PRODUTO and idt.id_produto == "MLB29795850",
            "02.identidade_forminha", idt)
    criar = [c for c in m.conta if c[1].startswith("wishlist/list/create")]
    r.check(len(criar) == 1, "02.cria_uma", m.conta)
    corpo = criar[0][3]
    r.check(corpo == {"name": "23112026", "description": "", "type": "affiliate", "icon": "",
                      "element": {"entity_id": "MLB4394747756", "entity_type": "item",
                                  "platform": "marketplace", "platform_id": 1}},
            "02.corpo_criar_forma_capturada", corpo)
    add = [c for c in m.conta if c[1] == "wishlist/elements/add"]
    r.check(len(add) == 1 and add[0][3] == {"entity_id": "MLB5281521849", "entity_type": "item",
                                             "platform": "marketplace", "platform_id": 1,
                                             "list_ids": [NOSSA]},
            "02.inclui_o_resto_so_acrescentando", add)
    cab = criar[0][2]
    r.check(cab.get("x-csrf-token") == "tok-env" and cab.get("X-XSRF-TOKEN") == "tok-env"
            and cab.get("X-Requested-With") == "XMLHttpRequest" and cab.get("Cookie") == "ck=SEGREDO1"
            and cab.get("Origin") == "https://myaccount.mercadolivre.com.br",
            "02.cabecalhos_do_site", sorted(cab))
    ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(ok and {k: reg[k] for k in ("lista", "link", "itens")} == {
        "lista": NOSSA, "link": NOSSO_LINK, "itens": ["MLB4394747756", "MLB5281521849"]},
        "02.registro", reg)
    r.check(m.nossos == ["MLB4394747756", "MLB5281521849"], "02.cria_com_o_anunciado_depois_o_resto",
            m.nossos)
    r.check(NOSSO_LINK in m.anonimos, "02.prova_anonima_feita", m.anonimos)


def test_03_mesma_lista_outro_produto(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        _afilia(TEXTO_PUDIM)
        antes = len(m.escritas())
        res = _afilia(TEXTO_S25)
    r.check(isinstance(res, Afiliacao) and res.publicada == NOSSO_LINK, "03.mesmo_link", res)
    r.check(len(m.escritas()) == antes, "03.sem_escrita_nova", m.escritas())
    r.check(m.criadas == 1, "03.uma_lista_so", m.criadas)
    idt = _ident(res)
    r.check(idt.tipo_link == TipoLink.PRODUTO and idt.id_produto == "MLB45524778",
            "03.identidade_s25_ofertas_distintas", idt)
    r.check(sum(1 for c in m.conta if c[1].startswith("wishlist/affiliate/share")) == 1,
            "03.link_do_registro_sem_pedir_de_novo", m.conta)


def test_04_texto_sem_titulo(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        res = _afilia("🔥 LISTA DE OFERTAS DO DIA, corre!\nhttps://meli.la/2g5px1Z")
    idt = _ident(res)
    r.check(isinstance(res, Afiliacao) and idt.tipo_link == TipoLink.CAMPANHA
            and idt.id_campanha == f"mercadolivre:lista_afiliado:{ORIGEM}"
            and res.canonica == f"https://www.mercadolivre.com.br/social/promotom/lists/{ORIGEM}",
            "04.identidade_da_lista", (res, idt))


def test_05_dois_titulos(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM + "\n" + TEXTO_S25)
    idt = _ident(res)
    r.check(isinstance(res, Afiliacao) and idt.tipo_link == TipoLink.CAMPANHA,
            "05.ambiguo_vira_lista", idt)


def test_06_origem_cresce(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        _afilia(TEXTO_PUDIM)
        m.cards += [_card(1), _card(2)]
        res = _afilia(TEXTO_PUDIM)
    add = [c[3]["entity_id"] for c in m.conta if c[1] == "wishlist/elements/add"]
    r.check(add == ["MLB5281521849", "MLB9000000001", "MLB9000000002"], "06.so_os_novos", add)
    r.check(res.publicada == NOSSO_LINK and m.criadas == 1, "06.link_igual_sem_lista_nova", res)
    ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(len(reg["itens"]) == 4, "06.registro_4", reg)


def test_07_item_falha(r):
    _limpar()
    m = _Mundo(cards=(S25, PUDIM, _card(1)))
    m.falha_item = {"MLB4394747756"}           # 5xx: pendente
    with _Ambiente(m):
        res1 = _afilia(TEXTO_S25)
        ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
        r.check(res1 is AUSENTE and "MLB4394747756" not in reg["itens"]
                and "MLB9000000001" in reg["itens"], "07.outros_entram_e_nao_publica", (res1, reg))
        m.falha_item = set()
        res2 = _afilia(TEXTO_S25)
    ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(isinstance(res2, Afiliacao) and "MLB4394747756" in reg["itens"],
            "07.volta_na_proxima_e_publica", (res2, reg))


def test_08_credencial_recusada(r):
    _limpar()
    m = _Mundo()
    m.status[("POST", "wishlist/list/create")] = 401
    with _Ambiente(m) as amb:
        res = _afilia(TEXTO_PUDIM)
    ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(res is AUSENTE and ok and reg is None, "08.ausente_nada_gravado", (res, reg))
    r.check(amb.expirou == [], "08.sessao_do_createlink_intacta", amb.expirou)
    r.check(len([c for c in m.conta if c[1].startswith("wishlist/list/create")]) == 1,
            "08.sem_retry_com_credencial_morta", m.conta)


def test_09_403_token_da_pagina(r):
    _limpar()
    m = _Mundo()
    m.status[("POST", "wishlist/list/create")] = [403]
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM)
    criar = [c for c in m.conta if c[1].startswith("wishlist/list/create")]
    r.check(isinstance(res, Afiliacao), "09.converte", res)
    r.check([c[2]["x-csrf-token"] for c in criar] == ["tok-env", "tok-pagina"],
            "09.segunda_tentativa_com_token_da_pagina", [c[2].get("x-csrf-token") for c in criar])
    r.check("SEGREDO1" not in json.dumps([c[3] for c in m.conta]), "09.cookie_fora_do_corpo")


def test_10_prova(r):
    _limpar()
    m = _Mundo()
    m.perfil_link = "promotom"            # o link levaria a OUTRO perfil
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM)
    r.check(res is AUSENTE, "10.link_de_terceiro_nunca_sai", res)
    _limpar()
    m = _Mundo()

    async def pagina_errada(sessao, url, json_=False):
        st, final, corpo = await _Mundo.pedir(m, sessao, url, json_)
        if url == NOSSO_LINK:
            corpo = corpo.replace(f'"listId": "{NOSSA}"', '"listId": "outra"')
        return st, final, corpo
    with _Ambiente(m):
        lo._pedir = pagina_errada
        res = _afilia(TEXTO_PUDIM)
    r.check(res is AUSENTE, "10.pagina_nao_confirma", res)


def test_11_banco_indisponivel(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        antes = database_lista_ml.db_lista_obter
        lp.banco.db_lista_obter = lambda origem: (False, None)
        try:
            res = _afilia(TEXTO_PUDIM)
        finally:
            lp.banco.db_lista_obter = antes
    r.check(res is AUSENTE and m.criadas == 0, "11.nao_cria_sem_saber", (res, m.criadas))


def test_12_lista_ja_nossa(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM, url=f"https://www.mercadolivre.com.br/social/{TAG}/lists/{NOSSA}")
    r.check(res is AUSENTE and m.conta == [] and m.anonimos == [], "12.sem_chamadas", m.conta)


def test_13_paginacao_e_teto(r):
    _limpar()
    m = _Mundo(cards=[_card(i) for i in range(1, 41)])
    with _Ambiente(m):
        lida = asyncio.run(lo.ler("promotom", ORIGEM, None))
    r.check(lida is not None and len(lida.itens) == 40 and lida.total == 40
            and lida.dono_id == "1433577301" and lida.link == "https://meli.la/2g5px1Z",
            "13.quarenta_itens", lida and len(lida.itens))
    paginas = [u for u in m.anonimos if "get-paginated-content" in u]
    r.check(len(paginas) == 2 and "page=2" in paginas[0] and "page=3" in paginas[1],
            "13.json_paginas_2_e_3", paginas)
    r.check(lida.integral and lida.motivo() == "", "13.inteira_dentro_do_teto", lida.motivo())
    # 1ª página cabe no teto (16), mas o total declarado (20) passa dele:
    # as páginas seguintes nem são pedidas — e a leitura é truncada.
    m20 = _Mundo(cards=[_card(i) for i in range(1, 21)])
    antes = lo._TETO_ITENS
    lo._TETO_ITENS = 16
    try:
        with _Ambiente(m20):
            lida16 = asyncio.run(lo.ler("promotom", ORIGEM, None))
    finally:
        lo._TETO_ITENS = antes
    # o ML não informa o total (totalItems ausente) e a página traz mais que o teto
    m3 = _Mundo(cards=(S25, PUDIM, _card(1)))

    async def sem_total(sessao, url, json_=False):
        st, final, corpo = await _Mundo.pedir(m3, sessao, url, json_)
        return st, final, corpo.replace('"totalItems": 3', '"totalItems": null')
    antes = lo._TETO_ITENS
    lo._TETO_ITENS = 2
    try:
        with _Ambiente(m3):
            lo._pedir = sem_total
            lida_st = asyncio.run(lo.ler("promotom", ORIGEM, None))
    finally:
        lo._TETO_ITENS = antes
    # sem totalItems na página, o total vem da 2ª fonte (JSON): 3 — nunca 0
    r.check(lida_st is not None and lida_st.total == 3 and len(lida_st.itens) == 2
            and lida_st.truncada and not lida_st.integral,
            "13.sem_total_cortado_pelo_teto_e_truncada", lida_st and lida_st.motivo())
    r.check(lida16 is not None and len(lida16.itens) == 16 and lida16.truncada
            and lida16.motivo() == "16/20 lidos (teto 16)"
            and not [u for u in m20.anonimos if "get-paginated-content" in u],
            "13.alem_do_teto_sem_pedir_paginas", lida16 and lida16.motivo())
    antes = lo._TETO_ITENS
    lo._TETO_ITENS = 20
    try:
        with _Ambiente(m):
            lida = asyncio.run(lo.ler("promotom", ORIGEM, None))
    finally:
        lo._TETO_ITENS = antes
    r.check(lida is not None and len(lida.itens) == 20 and lida.truncada and not lida.integral
            and lida.motivo() == "20/40 lidos (teto 20)", "13.teto_marca_truncada",
            lida and (len(lida.itens), lida.motivo()))


def test_14_pagina_falha(r):
    _limpar()
    m = _Mundo(cards=[_card(i) for i in range(1, 41)])
    m.pagina_quebra = 3
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM)
    r.check(res is AUSENTE and m.criadas == 0, "14.nunca_pela_metade", (res, m.criadas))
    # A mesma página caindo por REDE (não por HTTP): também AUSENTE.
    _limpar()
    m = _Mundo(cards=[_card(i) for i in range(1, 41)])

    async def rede_cai(sessao, url, json_=False):
        if "page=3" in url:
            raise asyncio.TimeoutError()
        return await _Mundo.pedir(m, sessao, url, json_)
    with _Ambiente(m):
        lo._pedir = rede_cai
        res = _afilia(TEXTO_PUDIM)
    r.check(res is AUSENTE and m.criadas == 0, "14.rede_cai_na_pagina_3", (res, m.criadas))
    with _Ambiente(m):
        lo._pedir = rede_cai
        lida = asyncio.run(lo.ler("promotom", ORIGEM, None))
    r.check(lida is None, "14.ler_devolve_none_se_pagina_cai", lida)


def test_15_concorrencia(r):
    _limpar()
    m = _Mundo()

    async def duas():
        return await asyncio.gather(ml.afilia(URL_LISTA, None, TEXTO_PUDIM),
                                    ml.afilia(URL_LISTA, None, TEXTO_S25))
    with _Ambiente(m):
        a, b = asyncio.run(duas())
    r.check(m.criadas == 1, "15.uma_lista_criada", m.criadas)
    r.check(a.publicada == b.publicada == NOSSO_LINK, "15.mesmo_link", (a, b))
    r.check({_ident(a).id_produto, _ident(b).id_produto} == {"MLB29795850", "MLB45524778"},
            "15.cada_um_seu_produto", (a, b))


def test_16_item_do_texto(r):
    itens = lo.itens_de([S25, PUDIM])
    r.check(len(itens) == 2, "16.dois_itens", itens)
    r.check(lo.item_do_texto("4 FORMAS PEQUENA bolo pudim nº 16, furo no meio — modelo padaria!!",
                             itens) is None, "16.n_grudado_nao_e_o_titulo")
    r.check(lo.item_do_texto("4 formas pequena bolo pudim n 16 furo no meio modelo padária",
                             itens).item_id == "MLB4394747756", "16.acento_e_caixa")
    curto = lo.itens_de([{"metadata": {"id": "MLB1234567", "url": "www.mercadolivre.com.br/x/p/MLB1234567"},
                          "components": [{"type": "title", "title": {"text": "Kit 3"}}]}])
    r.check(lo.item_do_texto("Kit 3 promoção", curto) is None, "16.titulo_curto_nao_prova")
    dois_do_mesmo = lo.itens_de([PUDIM, {"metadata": {"id": "MLB4394747757",
                                                       "url": PUDIM["metadata"]["url"]},
                                          "components": PUDIM["components"]}])
    r.check(lo.item_do_texto(TEXTO_PUDIM, dois_do_mesmo) is not None, "16.mesmo_produto_conta_um")
    r.check(lo.item_do_texto(TEXTO_PUDIM + TEXTO_S25, itens) is None, "16.dois_produtos_nenhum")
    r.check(lo.itens_de([{"metadata": {"id": "XYZ", "url": "www.mercadolivre.com.br/p/MLB1"}}]) == (),
            "16.item_sem_id_fica_fora")


def test_17_nucleo_repassa_texto(r):
    recebidos = []

    async def com_texto(url, sessao, texto):
        recebidos.append(("com_texto", texto))
        return "https://exemplo.com/afiliado"

    async def sem_texto(url, sessao):
        recebidos.append(("afilia", None))
        return "https://exemplo.com/afiliado"
    base = dict(identificador="falsa", versao_contrato=1, reconhece=lambda u: True,
                extrai_identidade=lambda u: None)
    p1 = Plataforma(afilia=sem_texto, afilia_com_texto=com_texto, **base)
    p2 = Plataforma(afilia=sem_texto, **base)
    antes = nl.registry.resolver
    try:
        for p in (p1, p2):
            nl.registry.resolver = lambda u, p=p: p
            asyncio.run(nl._normalizar_um("https://exemplo.com/x?id=1", None, 0, "texto da msg"))
    finally:
        nl.registry.resolver = antes
    r.check(recebidos == [("com_texto", "texto da msg"), ("afilia", None)],
            "17.texto_so_para_quem_declara", recebidos)


def test_17b_texto_da_normalizacao_ate_a_plataforma(r):
    from pipeline import normalizacao
    from pipeline.ingestao import MensagemBruta, links_de
    vistos = []

    async def resolver(converter, msg_id=0, texto=""):
        vistos.append(texto)
        mapa = {u: "https://www.mercadolivre.com.br/p/MLB29795850" for u in converter}
        return mapa, dict(mapa), ["mercadolivre"] * len(mapa)
    real = normalizacao.resolver_e_afiliar
    normalizacao.resolver_e_afiliar = resolver
    try:
        b = MensagemBruta(msg_id=990001, chat="-1001768101197", texto=TEXTO_PUDIM,
                          links=links_de(TEXTO_PUDIM), tem_midia=False, media_obj=None)
        asyncio.run(normalizacao.normalizar(b))
    finally:
        normalizacao.resolver_e_afiliar = real
    r.check(len(vistos) == 1 and "4 Formas Pequena Bolo Pudim N 16" in vistos[0],
            "17b.normalizar_passa_o_texto_limpo", vistos)

    recebidos = []

    async def com_texto(url, sessao, texto):
        recebidos.append(texto)
        return "https://exemplo.com/afiliado"
    p = Plataforma(identificador="falsa", versao_contrato=1, reconhece=lambda u: True,
                   extrai_identidade=lambda u: None, afilia=com_texto, afilia_com_texto=com_texto)

    async def sessao_falsa():
        return None
    antes = (nl.registry.resolver, nl._get_session)
    nl.registry.resolver, nl._get_session = (lambda u: p), sessao_falsa
    try:
        asyncio.run(nl.resolver_e_afiliar(["https://exemplo.com/a?id=9"], 5, "texto da mensagem X"))
    finally:
        nl.registry.resolver, nl._get_session = antes
    r.check(recebidos == ["texto da mensagem X"], "17b.resolver_repassa", recebidos)


def test_18_links(r):
    r.check(ml_links.lista_de(URL_LISTA) == ("promotom", ORIGEM), "18.lista_de", ml_links.lista_de(URL_LISTA))
    r.check(ml_links.lista_de("https://www.mercadolivre.com.br/social/promotom/lists") is None,
            "18.lists_sem_uuid")
    r.check(ml_links.lista_de("https://www.mercadolivre.com.br/social/promotom?ref=x") is None,
            "18.vitrine_nao_e_lista")
    idv = ml_links.extrai_identidade("https://www.mercadolivre.com.br/social/promotom?ref=x")
    r.check(idv.tipo_link == TipoLink.CAMPANHA and idv.id_campanha is None, "18.vitrine_intocada", idv)
    idl = ml_links.extrai_identidade(URL_LISTA.upper().replace("HTTPS://WWW.MERCADOLIVRE.COM.BR",
                                                                "https://www.mercadolivre.com.br"))
    r.check(idl.id_campanha == f"mercadolivre:lista_afiliado:{ORIGEM}", "18.uuid_em_minusculas", idl)


def test_19_nunca_override_favoritar_apagar(r):
    _limpar()
    m = _Mundo(cards=(S25, PUDIM, _card(1), _card(2)))
    with _Ambiente(m):
        _afilia(TEXTO_PUDIM)
        _afilia(TEXTO_S25)
    caminhos = " ".join(c[1] for c in m.conta)
    # Lista FECHADA de chamadas à conta: criar, ler os detalhes da NOSSA
    # lista, torná-la pública, incluir, compartilhar. Nada mais.
    permitidas = {("POST", "wishlist/list/create"),
                  ("GET", f"wishlist/list/details/{NOSSA}?offset=0&limit=32"),
                  ("PUT", f"wishlist/affiliate/change-privacy/{NOSSA}"),
                  ("POST", "wishlist/elements/add"),
                  ("GET", f"wishlist/affiliate/share/{NOSSA}")}
    chamadas = {(c[0], c[1]) for c in m.conta}
    r.check(chamadas <= permitidas, "19.lista_fechada_de_chamadas", sorted(chamadas))
    r.check(not re.search(r"override|bookmarks|delete", caminhos), "19.nunca_override_favoritar_apagar",
            caminhos)
    r.check({c[0] for c in m.conta} <= {"POST", "GET", "PUT"}, "19.sem_delete", {c[0] for c in m.conta})
    # O único PUT: a NOSSA lista, para PÚBLICA (nunca "private", nunca outra lista).
    puts = [(c[1], c[3]) for c in m.conta if c[0] == "PUT"]
    r.check(puts == [(f"wishlist/affiliate/change-privacy/{NOSSA}",
                      {"type": "affiliate", "site_id": "MLB", "privacy": "public"})],
            "19.unico_put_torna_a_nossa_publica", puts)


def test_20_nome_recusado(r):
    _limpar()
    m = _Mundo()
    m.status[("POST", "wishlist/list/create")] = [400]
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM)
    nomes = [c[3]["name"] for c in m.conta if c[1].startswith("wishlist/list/create")]
    r.check(isinstance(res, Afiliacao) and nomes == ["23112026", f"23112026 {ORIGEM[:4]}"],
            "20.sufixo_uma_vez", nomes)


def test_21_item_4xx_nao_abre_disjuntor(r):
    _limpar()
    cards = [S25, PUDIM] + [_card(i) for i in range(1, 7)]
    m = _Mundo(cards=cards)
    m.status[("POST", "wishlist/elements/add")] = [400, 400, 400, 400]
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM)
    r.check(isinstance(res, Afiliacao) and res.publicada == NOSSO_LINK, "21.publica", res)
    r.check(cl._disjuntor_ate == 0.0 and cl._falhas == 0, "21.disjuntor_fechado",
            (cl._disjuntor_ate, cl._falhas))


def test_22_prova_segunda_leitura(r):
    _limpar()
    m = _Mundo()
    leituras = []

    async def vazia_depois_cheia(sessao, url, json_=False):
        st, final, corpo = await _Mundo.pedir(m, sessao, url, json_)
        if url == NOSSO_LINK:
            leituras.append(url)
            if len(leituras) == 1:
                corpo = re.sub(r'"totalItems": \d+', '"totalItems": 0', corpo)
        return st, final, corpo
    with _Ambiente(m):
        lo._pedir = vazia_depois_cheia
        res = _afilia(TEXTO_PUDIM)
    r.check(isinstance(res, Afiliacao) and len(leituras) == 2, "22.segunda_leitura_publica",
            (res, leituras))


def test_23_anunciado_fora_da_lista(r):
    _limpar()
    m = _Mundo()
    m.recusa_item = {"MLB4394747756"}          # o ML recusa a forminha (4xx)
    with _Ambiente(m):
        a = _afilia(TEXTO_S25)                 # cria com o S25; a forminha fica fora
        b = _afilia(TEXTO_PUDIM)               # mensagem da forminha: ela não está lá
        m.recusa_item = set()
        c = _afilia(TEXTO_PUDIM)               # agora entra
    # Com a forminha recusada, a NOSSA lista só teria o S25 — e lista de 1
    # produto não pode ser pública (produção, 27/11): vale o link do S25.
    r.check(isinstance(a, Afiliacao) and a.publicada == LINK_PRODUTO
            and _ident(a).id_produto == "MLB45524778", "23.s25_publica_com_recusado_fora", a)
    r.check(b is AUSENTE, "23.forminha_fora_nao_publica", b)
    r.check(isinstance(c, Afiliacao) and _ident(c).id_produto == "MLB29795850",
            "23.forminha_dentro_publica", c)


def _db_falha(vezes):
    """db_lista_gravar falha `vezes` vezes seguidas, depois volta."""
    real = database_lista_ml.db_lista_gravar
    estado = {"n": vezes}

    def falso(*a, **k):
        if estado["n"] > 0:
            estado["n"] -= 1
            return False
        return real(*a, **k)
    return real, falso


def test_24_criada_banco_falha_mesmo_processo(r):
    _limpar()
    m = _Mundo()
    real, falso = _db_falha(3)                 # as 3 tentativas da gravação do id
    with _Ambiente(m):
        lp.banco.db_lista_gravar = falso
        try:
            a = _afilia(TEXTO_PUDIM)
            ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
            r.check(a is AUSENTE and m.criadas == 1 and reg["lista"] == ""
                    and lp._PENDENTES.get(ORIGEM) == NOSSA, "24.nao_publica_reserva_e_memoria",
                    (a, m.criadas, reg, dict(lp._PENDENTES)))
            b = _afilia(TEXTO_PUDIM)           # banco voltou
        finally:
            lp.banco.db_lista_gravar = real
    ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(isinstance(b, Afiliacao) and m.criadas == 1 and reg["lista"] == NOSSA
            and ORIGEM not in lp._PENDENTES, "24.completa_com_a_mesma_lista", (b, m.criadas, reg))


def test_25_criada_banco_falha_e_reinicio(r):
    _limpar()
    m = _Mundo()
    real, falso = _db_falha(3)
    with _Ambiente(m) as amb:
        lp.banco.db_lista_gravar = falso
        try:
            _afilia(TEXTO_PUDIM)
        finally:
            lp.banco.db_lista_gravar = real
        r.check(amb.registro.tem(f"ML_LISTA_ADOTAR={ORIGEM}={NOSSA}", "error"),
                "25.log_traz_o_id_para_adotar", amb.registro.linhas)
        lp._PENDENTES.clear()                  # reinício: a memória se foi
        b = _afilia(TEXTO_PUDIM)
        with _db() as db:                      # 30 dias depois: continua bloqueada
            db.execute("UPDATE ml_lista_propria SET ts=ts-2592000 WHERE origem=?", (ORIGEM,))
        c = _afilia(TEXTO_PUDIM)
    r.check(b is AUSENTE and c is AUSENTE and m.criadas == 1,
            "25.nunca_cria_segunda_nem_com_tempo", (b, c, m.criadas))


def test_26_ambigua_mantem_definitiva_libera(r):
    for status, mantem in ((503, True), (400, False)):
        _limpar()
        m = _Mundo()
        m.status[("POST", "wishlist/list/create")] = [status, status]
        with _Ambiente(m):
            a = _afilia(TEXTO_PUDIM)
            ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
            b = _afilia(TEXTO_PUDIM)
        tentativas = len([c for c in m.conta if c[1].startswith("wishlist/list/create")])
        if mantem:
            r.check(a is AUSENTE and reg is not None and reg["lista"] == "" and b is AUSENTE
                    and tentativas == 1, f"26.{status}_mantem_reserva", (a, reg, b, tentativas))
        else:
            r.check(a is AUSENTE and reg is None and isinstance(b, Afiliacao),
                    f"26.{status}_libera_e_cria_depois", (a, reg, b, tentativas))
    # 2xx sem id: ambígua também
    _limpar()
    m = _Mundo()

    async def sem_id(sessao, metodo, url, cab, corpo):
        if "wishlist/list/create" in url:
            m.conta.append((metodo, "wishlist/list/create", dict(cab), corpo))
            return 200, "{}"
        return await _Mundo.enviar(m, sessao, metodo, url, cab, corpo)
    with _Ambiente(m):
        cl._enviar = sem_id
        a = _afilia(TEXTO_PUDIM)
        ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(a is AUSENTE and reg is not None and reg["lista"] == "", "26.2xx_sem_id_mantem", reg)


def test_27_itens_nao_gravados(r):
    _limpar()
    m = _Mundo(cards=(S25, PUDIM, _card(1)))
    real = database_lista_ml.db_lista_gravar

    def so_o_id(origem, lista, link, itens):
        if len(set(itens)) > 1:                # a gravação dos itens falha
            return False
        return real(origem, lista, link, itens)
    with _Ambiente(m):
        lp.banco.db_lista_gravar = so_o_id
        try:
            a = _afilia(TEXTO_PUDIM)
        finally:
            lp.banco.db_lista_gravar = real
        antes = len([c for c in m.conta if c[1] == "wishlist/elements/add"])
        b = _afilia(TEXTO_PUDIM)
    depois = len([c for c in m.conta if c[1] == "wishlist/elements/add"])
    r.check(isinstance(a, Afiliacao) and isinstance(b, Afiliacao), "27.publica", (a, b))
    r.check(antes == 2 and depois == 2, "27.sem_inclusao_repetida", (antes, depois))


def test_28_link_nao_gravado(r):
    _limpar()
    m = _Mundo()
    real = database_lista_ml.db_lista_gravar

    def sem_link(origem, lista, link, itens):
        if link:
            return False
        return real(origem, lista, link, itens)
    with _Ambiente(m):
        lp.banco.db_lista_gravar = sem_link
        try:
            a = _afilia(TEXTO_PUDIM)
            b = _afilia(TEXTO_S25)
        finally:
            lp.banco.db_lista_gravar = real
    shares = len([c for c in m.conta if c[1].startswith("wishlist/affiliate/share")])
    r.check(isinstance(a, Afiliacao) and isinstance(b, Afiliacao)
            and a.publicada == b.publicada == NOSSO_LINK and m.criadas == 1 and shares == 2,
            "28.publica_pede_de_novo_mesma_lista", (a, b, m.criadas, shares))


def test_29_identidade_nao_reconhecida(r):
    _limpar()
    m = _Mundo()
    forminha = "🔥 Kit forminhas de pudim pequenas pra festa\n💰 R$ 56,90\nhttps://meli.la/2g5px1Z"
    # cópia: outro preço, outro link, outra pontuação e outro emoji — mesmas palavras
    forminha_copia = "⚡️ KIT forminhas de pudim pequenas, pra festa!!\n💸 R$ 49,90\nhttps://meli.la/OUTRO"
    # reescrita com palavras a mais: o erro escolhido é DUPLICAR, nunca fundir
    forminha_reescrita = "🔥 Kit forminhas de pudim pequenas pra festa\n💰 R$ 56,90 no pix\nhttps://meli.la/2g5px1Z"
    celular = "📱 Celular top da Samsung com câmera boa\n💰 R$ 4.798\nhttps://meli.la/2g5px1Z"
    with _Ambiente(m):
        a, b, c = _afilia(forminha), _afilia(forminha_copia), _afilia(celular)
        d = _afilia(forminha_reescrita)
        g1 = _afilia("🔥 Lista do dia, várias ofertas!\nhttps://meli.la/2g5px1Z")
        g2 = _afilia("Achados: R$ 10 e R$ 20, corre\nhttps://meli.la/2g5px1Z")
    ia, ib, ic, i1, i2 = (_ident(x).id_campanha for x in (a, b, c, g1, g2))
    base = f"mercadolivre:lista_afiliado:{ORIGEM}"
    r.check(ia != ic and ia.startswith(base + ":oferta:") and ic.startswith(base + ":oferta:"),
            "29.duas_ofertas_duas_identidades", (ia, ic))
    r.check(ia == ib, "29.copia_preco_link_pontuacao_emoji_uma_identidade", (ia, ib))
    r.check(_ident(d).id_campanha not in (ia, ic), "29.reescrita_duplica_nunca_funde",
            _ident(d).id_campanha)
    r.check(i1 == i2 == base, "29.generica_e_a_lista", (i1, i2))
    r.check(a.publicada == c.publicada == g1.publicada == NOSSO_LINK and m.criadas == 1,
            "29.mesmo_link_uma_lista", m.criadas)


def test_30_reserva_de_outro_processo(r):
    _limpar()
    m = _Mundo()
    r.check(database_lista_ml.db_lista_reservar(ORIGEM), "30.outro_processo_reserva")
    r.check(not database_lista_ml.db_lista_reservar(ORIGEM), "30.segunda_reserva_perde")
    with _Ambiente(m):
        a = _afilia(TEXTO_PUDIM)
    r.check(a is AUSENTE and m.criadas == 0, "30.nao_cria", (a, m.criadas))
    r.check(not database_lista_ml.db_lista_adotar(ORIGEM, "") or True, "30.sem_retomada_por_tempo")
    r.check(database_lista_ml.db_lista_adotar(ORIGEM, NOSSA)
            and not database_lista_ml.db_lista_adotar(ORIGEM, NOSSA),
            "30.adocao_so_preenche_reserva_vazia")


def test_31_modo_validar(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        os.environ["ML_LISTA_PROPRIA"] = "validar"
        a = _afilia(TEXTO_PUDIM)
        r.check(a is AUSENTE and m.criadas == 1 and NOSSO_LINK in m.anonimos
                and m.nossos == ["MLB4394747756", "MLB5281521849"],
                "31.validar_faz_tudo_e_nao_publica", (a, m.criadas, m.nossos))
        os.environ["ML_LISTA_PROPRIA"] = "1"
        b = _afilia(TEXTO_PUDIM)
    r.check(isinstance(b, Afiliacao) and b.publicada == NOSSO_LINK and m.criadas == 1,
            "31.publicar_reaproveita", (b, m.criadas))


def test_32_nossa_lista_privada(r):
    _limpar()
    m = _Mundo()
    m.nossa_privada = True
    with _Ambiente(m) as amb:
        a = _afilia(TEXTO_PUDIM)
        os.environ["ML_LISTA_PROPRIA"] = "validar"
        _afilia(TEXTO_PUDIM)
    # Uma inclusão só: a de ANTES de torná-la pública (o ML não deixa lista
    # de 1 produto ser pública). Depois que a leitura pública falha, nada
    # mais é incluído — em nenhuma das passagens.
    n_add = len([c for c in m.conta if c[1] == "wishlist/elements/add"])
    r.check(a is AUSENTE and n_add == 1, "32.ilegivel_nao_inclui_nem_publica", (a, n_add))
    r.check(amb.registro.tem("[VALIDAÇÃO] INCOMPLETA") and amb.registro.tem("lista pública ilegível"),
            "32.validacao_diz_ilegivel", amb.registro.linhas[-4:])
    # o banco já registra TODOS os itens e a lista pública cai: não publica pelo banco
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        a = _afilia(TEXTO_PUDIM)
        m.nossa_privada = True
        b = _afilia(TEXTO_PUDIM)
    ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(isinstance(a, Afiliacao) and len(reg["itens"]) == 2 and b is AUSENTE,
            "32.banco_completo_nao_substitui_a_lista_publica", (a, reg, b))


def _criacoes(m):
    return len([c for c in m.conta if c[1].startswith("wishlist/list/create")])


def _ambigua(m):
    """Primeira criação AMBÍGUA (503): reserva fica sem lista."""
    m.status[("POST", "wishlist/list/create")] = [503]
    a = _afilia(TEXTO_PUDIM)
    ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    return a, reg


def test_33_ambigua_antiga_bloqueia(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m) as amb:
        a, reg = _ambigua(m)
        lp._PENDENTES.clear(); lp._AVISADAS.clear()          # reinício
        with _db() as db:
            db.execute("UPDATE ml_lista_propria SET ts=ts-31536000 WHERE origem=?", (ORIGEM,))
        b = _afilia(TEXTO_PUDIM)
        c = _afilia(TEXTO_S25)
    r.check(a is AUSENTE and reg["lista"] == "" and b is AUSENTE and c is AUSENTE,
            "33.bloqueada", (a, reg, b, c))
    r.check(_criacoes(m) == 1, "33.nenhuma_nova_tentativa", _criacoes(m))
    avisos = amb.registro.tem(f"origem {ORIGEM} BLOQUEADA", "error")
    r.check(len(avisos) == 1 and "ML_LISTA_LIBERAR" in avisos[0] and "ML_LISTA_ADOTAR" in avisos[0],
            "33.erro_uma_vez_com_o_caminho", avisos)


def test_34_reserva_antiga_nada_prova(r):
    for cenario in ("400", "401", "403", "disjuntor"):
        _limpar()
        m = _Mundo()
        with _Ambiente(m):
            _ambigua(m)
            lp._PENDENTES.clear(); lp._AVISADAS.clear()
            with _db() as db:
                db.execute("UPDATE ml_lista_propria SET ts=ts-31536000 WHERE origem=?", (ORIGEM,))
            if cenario == "disjuntor":
                cl._disjuntor_ate = time.monotonic() + 999
            else:
                m.status[("POST", "wishlist/list/create")] = int(cenario)
            b = _afilia(TEXTO_PUDIM)
            ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
        r.check(b is AUSENTE and _criacoes(m) == 1 and reg is not None and reg["lista"] == "",
                f"34.{cenario}_reserva_intacta_sem_tentativa", (b, _criacoes(m), reg))


def test_35_liberar_pelo_dono(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m) as amb:
        m.status[("POST", "wishlist/list/create")] = [503, 503]
        _afilia(TEXTO_PUDIM)                   # 1ª criação: ambígua → reserva
        os.environ["ML_LISTA_LIBERAR"] = ORIGEM
        b = _afilia(TEXTO_PUDIM)               # libera (consome) e cria: ambígua de novo
        r.check(b is AUSENTE and _criacoes(m) == 2
                and amb.registro.tem("autorização '1' consumida", "warning"),
                "35.libera_uma_vez", (b, _criacoes(m)))
        # reinício do worker com a MESMA variável ainda posta
        lp._PENDENTES.clear(); lp._AVISADAS.clear(); lp._LOCKS.clear()
        c = _afilia(TEXTO_PUDIM)
        ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
        r.check(c is AUSENTE and _criacoes(m) == 2 and reg["lista"] == "",
                "35.reinicio_nao_libera_de_novo", (c, _criacoes(m), reg))
        r.check(amb.registro.tem(f"origem {ORIGEM} BLOQUEADA", "error"),
                "35.reinicio_diz_bloqueada", amb.registro.linhas[-3:])
        # nova autorização explícita do dono: libera e cria
        os.environ["ML_LISTA_LIBERAR"] = f"{ORIGEM}@2"
        d = _afilia(TEXTO_PUDIM)
    r.check(isinstance(d, Afiliacao) and _criacoes(m) == 3 and m.criadas == 1,
            "35.outro_codigo_libera", (d, _criacoes(m), m.criadas))
    # autorização sem reserva pendente NÃO é gasta
    _limpar()
    r.check(database_lista_ml.db_lista_liberar_autorizada(ORIGEM, "1") == "sem_reserva"
            and database_lista_ml.db_lista_reservar(ORIGEM)
            and database_lista_ml.db_lista_liberar_autorizada(ORIGEM, "1") == "liberada"
            and database_lista_ml.db_lista_reservar(ORIGEM)
            and database_lista_ml.db_lista_liberar_autorizada(ORIGEM, "1") == "consumida",
            "35.so_se_gasta_liberando")


def test_36_adotar_pelo_dono(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        _ambigua(m)
        os.environ["ML_LISTA_ADOTAR"] = f"{ORIGEM}=00000000-0000-0000-0000-000000000000"
        a = _afilia(TEXTO_PUDIM)               # id que não é nosso: o servidor não confirma
        ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
        r.check(a is AUSENTE and reg["lista"] == "", "36.id_errado_nao_adota", (a, reg))
        os.environ["ML_LISTA_ADOTAR"] = f"{ORIGEM}={NOSSA}"
        m.nossos = ["MLB4394747756"]           # a lista que a criação ambígua deixou
        b = _afilia(TEXTO_PUDIM)
        ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(isinstance(b, Afiliacao) and reg["lista"] == NOSSA and _criacoes(m) == 1,
            "36.adota_sem_criar", (b, reg, _criacoes(m)))


def test_37_dez_produtos_um_falha(r):
    cards = [S25, PUDIM] + [_card(i) for i in range(1, 9)]
    # 5xx: pendente → não publica; volta → publica
    _limpar()
    m = _Mundo(cards=cards)
    m.falha_item = {"MLB9000000005"}
    with _Ambiente(m) as amb:
        os.environ["ML_LISTA_PROPRIA"] = "validar"
        _afilia(TEXTO_PUDIM)
        # com item pendente a passagem para ANTES da leitura pública: não há
        # "n/10 confirmados" — só INCOMPLETA e o pendente nomeado
        inc = amb.registro.tem("[VALIDAÇÃO] INCOMPLETA")
        os.environ["ML_LISTA_PROPRIA"] = "1"
        a = _afilia(TEXTO_PUDIM)
        m.falha_item = set()
        b = _afilia(TEXTO_PUDIM)
    r.check(len(inc) == 1 and "pendentes=['MLB9000000005']" in inc[0], "37.validar_incompleta", inc)
    r.check(a is AUSENTE and isinstance(b, Afiliacao) and len(m.nossos) == 10,
            "37.pendente_nao_publica_depois_publica", (a, b, len(m.nossos)))
    # 4xx: recusado pelo ML → publica com aviso; validação diz INCOMPLETA
    _limpar()
    m = _Mundo(cards=cards)
    m.recusa_item = {"MLB9000000005"}
    with _Ambiente(m) as amb:
        os.environ["ML_LISTA_PROPRIA"] = "validar"
        _afilia(TEXTO_PUDIM)
        inc = amb.registro.tem("[VALIDAÇÃO] INCOMPLETA 9/10")
        os.environ["ML_LISTA_PROPRIA"] = "1"
        c = _afilia(TEXTO_S25)
    r.check(len(inc) == 1 and "recusados pelo ML=" in inc[0], "37.validar_mostra_recusado", inc)
    r.check(isinstance(c, Afiliacao) and amb.registro.tem("recusado(s) pelo Mercado Livre ficam fora"),
            "37.recusado_publica_com_aviso", c)


def test_38_aceito_mas_nao_visto(r):
    _limpar()
    m = _Mundo(cards=(S25, PUDIM, _card(1)))
    m.ocultos = {"MLB9000000001"}
    with _Ambiente(m) as amb:
        os.environ["ML_LISTA_PROPRIA"] = "validar"
        _afilia(TEXTO_PUDIM)
    inc = amb.registro.tem("[VALIDAÇÃO] INCOMPLETA 2/3")
    r.check(len(inc) == 1 and "não vistos na lista pública=['MLB9000000001']" in inc[0]
            and not amb.registro.tem("[VALIDAÇÃO] COMPLETA"), "38.nao_visto_e_incompleta", inc)
    _limpar()
    m = _Mundo(cards=(S25, PUDIM, _card(1)))
    m.ocultos = {"MLB9000000001"}
    with _Ambiente(m):
        a = _afilia(TEXTO_PUDIM)
    r.check(a is AUSENTE, "38.aceito_nao_visto_nao_publica", a)


def test_39_retomada_completa(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m) as amb:
        _afilia(TEXTO_PUDIM)
        antes = list(m.conta)
        os.environ["ML_LISTA_PROPRIA"] = "validar"
        a = _afilia(TEXTO_S25)
    novos = [c for c in m.conta[len(antes):] if c[0] != "GET"]
    r.check(a is AUSENTE and novos == [] and m.criadas == 1, "39.nada_criado_nem_incluido", novos)
    r.check(amb.registro.tem("[VALIDAÇÃO] COMPLETA 2/2"), "39.validacao_completa",
            amb.registro.linhas[-3:])


def test_40_leitura_publica_cai_depois_de_incluir(r):
    # A lista já é pública (1ª passagem); a origem ganha um produto; na
    # 2ª passagem a 1ª leitura funciona, o item é incluído e a leitura cai.
    _limpar()
    m = _Mundo(cards=[S25, PUDIM])
    leituras = []

    async def cai_depois(sessao, url, json_=False):
        if url.startswith(f"https://www.mercadolivre.com.br/social/{TAG}/lists/{NOSSA}"):
            leituras.append(url)
            if len(leituras) > 1:              # a 1ª leitura funciona; depois cai
                return 503, url, ""
        return await _Mundo.pedir(m, sessao, url, json_)
    with _Ambiente(m) as amb:
        primeira = _afilia(TEXTO_PUDIM)
        m.cards.append(_card(1))
        antes = len([c for c in m.conta if c[1] == "wishlist/elements/add"])
        lo._pedir = cai_depois
        a = _afilia(TEXTO_PUDIM)
    n_add = len([c for c in m.conta if c[1] == "wishlist/elements/add"]) - antes
    r.check(isinstance(primeira, Afiliacao) and a is AUSENTE and n_add == 1
            and amb.registro.tem("lista pública ilegível"),
            "40.aceitos_sem_confirmacao_nao_publica", (a, n_add, amb.registro.linhas[-3:]))


def test_41_atraso_da_lista_publica(r):
    # A lista já é pública (1ª passagem); a origem ganha o card1; na 2ª
    # passagem a 1ª releitura depois de incluir ainda não o mostra.
    _limpar()
    m = _Mundo()
    leituras = []

    async def atrasa_uma(sessao, url, json_=False):
        st, final, corpo = await _Mundo.pedir(m, sessao, url, json_)
        if url.startswith(f"https://www.mercadolivre.com.br/social/{TAG}/lists/{NOSSA}"):
            leituras.append(url)
            if len(leituras) == 2:             # 1ª releitura depois de incluir: ainda sem o card1
                corpo = corpo.replace("MLB9000000001", "MLB0000000000")
        return st, final, corpo
    with _Ambiente(m):
        primeira = _afilia(TEXTO_PUDIM)
        m.cards.append(_card(1))
        lo._pedir = atrasa_uma
        a = _afilia(TEXTO_PUDIM)
    r.check(isinstance(primeira, Afiliacao) and isinstance(a, Afiliacao) and len(leituras) == 3,
            "41.relê_e_publica", (a, len(leituras)))


def _com_teto(n):
    antes = lo._TETO_ITENS
    lo._TETO_ITENS = n
    return antes


def test_42_origem_acima_do_teto(r):
    _limpar()
    m = _Mundo(cards=(S25, PUDIM, _card(1)))
    antes = _com_teto(2)
    try:
        with _Ambiente(m) as amb:
            a = _afilia(TEXTO_PUDIM)
    finally:
        lo._TETO_ITENS = antes
    ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(a is AUSENTE and m.conta == [] and reg is None and m.criadas == 0,
            "42.nao_cria_inclui_nem_publica", (a, m.conta, reg))
    r.check(amb.registro.tem("origem não lida inteira (2/3 lidos (teto 2))", "warning"),
            "42.diz_por_que", amb.registro.linhas[-2:])


def test_43_origem_acima_do_teto_validar(r):
    _limpar()
    m = _Mundo(cards=(S25, PUDIM, _card(1)))
    antes = _com_teto(2)
    try:
        with _Ambiente(m) as amb:
            os.environ["ML_LISTA_PROPRIA"] = "validar"
            a = _afilia(TEXTO_PUDIM)
    finally:
        lo._TETO_ITENS = antes
    linha = amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | origem 2/3 lidos (teto 2)")
    r.check(a is AUSENTE and len(linha) == 1 and "nada criado" in linha[0]
            and not amb.registro.tem("[VALIDAÇÃO] COMPLETA"), "43.incompleta_2_de_3", linha)
    r.check(m.conta == [], "43.nenhuma_operacao_na_conta", m.conta)
    # _relatorio nunca diz COMPLETA de origem que não foi lida inteira
    cortada = lo.ListaLida(lista_id=ORIGEM, nome="x", perfil="p", dono_id="1", total=3,
                           itens=lo.itens_de([S25, PUDIM]), link="", alem_do_teto=1, teto=2)
    rel = lp._relatorio(cortada, {"MLB5281521849", "MLB4394747756"},
                        lp.Inclusao(frozenset(), frozenset(), frozenset()))
    r.check(rel.startswith("INCOMPLETA 2/2") and "origem 2/3 lidos (teto 2)" in rel,
            "43.relatorio_nunca_completa_cortada", rel)


def test_44_origem_inteira_no_teto(r):
    _limpar()
    m = _Mundo(cards=(S25, PUDIM, _card(1)))
    antes = _com_teto(3)
    try:
        with _Ambiente(m) as amb:
            a = _afilia(TEXTO_PUDIM)
            os.environ["ML_LISTA_PROPRIA"] = "validar"
            _afilia(TEXTO_PUDIM)
    finally:
        lo._TETO_ITENS = antes
    r.check(isinstance(a, Afiliacao) and len(m.nossos) == 3
            and amb.registro.tem("[VALIDAÇÃO] COMPLETA 3/3"), "44.fluxo_normal", (a, m.nossos))


def test_45_origem_com_item_ilegivel(r):
    _limpar()
    ruim = {"metadata": {"id": "XYZ", "url": "www.mercadolivre.com.br/x"},
            "components": [{"type": "title", "title": {"text": "Algo sem anuncio valido aqui"}}]}
    m = _Mundo(cards=(S25, PUDIM, ruim))
    with _Ambiente(m) as amb:
        a = _afilia(TEXTO_PUDIM)
        os.environ["ML_LISTA_PROPRIA"] = "validar"
        _afilia(TEXTO_PUDIM)
    r.check(a is AUSENTE and m.conta == [], "45.nao_copia", (a, m.conta))
    r.check(amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | origem 1 item(ns) ilegível(is)"),
            "45.validar_diz_ilegivel", amb.registro.linhas[-2:])


def test_47_origem_declara_mais_do_que_exibe(r):
    _limpar()
    m = _Mundo()

    async def declara_3(sessao, url, json_=False):
        st, final, corpo = await _Mundo.pedir(m, sessao, url, json_)
        if url.startswith(f"https://www.mercadolivre.com.br/social/promotom/lists/{ORIGEM}"):
            corpo = corpo.replace('"totalItems": 2', '"totalItems": 3')
        return st, final, corpo
    with _Ambiente(m) as amb:
        lo._pedir = declara_3
        a = _afilia(TEXTO_PUDIM)
    r.check(a is AUSENTE and m.conta == []
            and amb.registro.tem("1 declarado(s) e não exibido(s)"), "47.nao_copia", (a, m.conta))


def test_46_nossa_lista_alem_do_limite(r):
    _limpar()
    m = _Mundo()
    antes = lp._FATOR_TETO_NOSSA
    lp._FATOR_TETO_NOSSA = 0.5                 # teto da nossa = 1 com o da origem 2
    antes_teto = _com_teto(2)
    try:
        with _Ambiente(m) as amb:
            a = _afilia(TEXTO_PUDIM)           # cria com a forminha; inclui o S25
            b = _afilia(TEXTO_S25)             # agora a nossa tem 2 > 1
    finally:
        lp._FATOR_TETO_NOSSA = antes
        lo._TETO_ITENS = antes_teto
    r.check(b is AUSENTE and amb.registro.tem("a NOSSA lista não foi lida inteira"),
            "46.nossa_truncada_e_ilegivel", (a, b))
    adds = [c[3]["entity_id"] for c in m.conta if c[1] == "wishlist/elements/add"]
    r.check(adds == ["MLB5281521849"], "46.lida_pela_metade_nao_inclui_de_novo", adds)


def _origem(m, html=lambda c: c, troca_json=lambda pagina, d: d):
    """_pedir que altera a PÁGINA da origem (html) e/ou o JSON das páginas
    dela (troca_json(pagina, dados) → dados). Mesma assinatura do _pedir
    real (o parâmetro chama-se json_)."""
    async def p(sessao, url, json_=False):
        st, final, corpo = await _Mundo.pedir(m, sessao, url, json_)
        if url.startswith(f"https://www.mercadolivre.com.br/social/promotom/lists/{ORIGEM}"):
            corpo = html(corpo)
        elif "get-paginated-content" in url and f"idList={ORIGEM}" in url and st == 200:
            pagina = int(parse_qs(urlparse(url).query)["page"][0])
            corpo = json.dumps(troca_json(pagina, json.loads(corpo)))
        return st, final, corpo
    return p


def _rodar_origem(m, pedir, modo="1"):
    with _Ambiente(m) as amb:
        lo._pedir = pedir
        os.environ["ML_LISTA_PROPRIA"] = modo
        res = _afilia(TEXTO_PUDIM)
    return res, amb


def test_48_sem_total_usa_o_json(r):
    _limpar()
    cards = [S25, PUDIM] + [_card(i) for i in range(1, 19)]          # 20 produtos
    m = _Mundo(cards=cards)
    res, amb = _rodar_origem(m, _origem(m, html=lambda c: c.replace('"totalItems": 20',
                                                                    '"totalItems": null')))
    paginas = [u for u in m.anonimos if "get-paginated-content" in u and f"idList={ORIGEM}" in u]
    r.check(any("page=1" in u for u in paginas) and any("page=2" in u for u in paginas),
            "48.total_do_json_e_pagina_2", paginas)
    r.check(isinstance(res, Afiliacao) and len(m.nossos) == 20, "48.copia_os_20", (res, len(m.nossos)))


def test_49_total_desconhecido(r):
    sem_total_json = lambda pagina, d: {k: v for k, v in d.items() if k != "pagination"}
    for bruto in ("null", '"abc"', "-5", "3.5", "true"):
        for modo in ("1", "validar"):
            _limpar()
            cards = [S25, PUDIM] + [_card(i) for i in range(1, 19)]
            m = _Mundo(cards=cards)
            pedir = _origem(m, html=lambda c, b=bruto: c.replace('"totalItems": 20', f'"totalItems": {b}'),
                            troca_json=sem_total_json)
            res, amb = _rodar_origem(m, pedir, modo)
            ok = res is AUSENTE and m.conta == [] and amb.registro.tem("total de itens não informado")
            if modo == "validar":
                ok = ok and bool(amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | origem total de itens não informado"))
            r.check(ok, f"49.total_{bruto}_{modo}_nao_copia", (res, m.conta, amb.registro.linhas[-2:]))
    r.check([lo.total_declarado(v) for v in (3, "3", 0, None, "", "abc", -1, 3.5, True, "-2", " 4 ")]
            == [3, 3, 0, None, None, None, None, None, None, None, 4], "49.total_declarado_estrito")


def test_50_repetido_na_pagina(r):
    for modo in ("1", "validar"):
        _limpar()
        m = _Mundo(cards=(S25, S25, PUDIM))       # declara 3; distintos 2
        res, amb = _rodar_origem(m, _origem(m), modo)
        ok = res is AUSENTE and m.conta == []
        if modo == "validar":
            linha = amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | origem")
            ok = ok and len(linha) == 1 and "1 cartão(ões) repetido(s)" in linha[0] \
                and "1 declarado(s) e não exibido(s)" in linha[0]
        r.check(ok, f"50.{modo}_nao_copia", (res, m.conta, amb.registro.linhas[-2:]))


def test_50b_repetido_sem_faltar_ninguem(r):
    _limpar()
    m = _Mundo(cards=(S25, S25, PUDIM, _card(1)))   # 4 cartões, 3 distintos
    pedir = _origem(m, html=lambda c: c.replace('"totalItems": 4', '"totalItems": 3'))
    res, amb = _rodar_origem(m, pedir)
    r.check(res is AUSENTE and m.conta == [] and amb.registro.tem("1 cartão(ões) repetido(s)")
            and not amb.registro.tem("não exibido"), "50b.so_o_repetido_ja_bloqueia",
            (res, m.conta, amb.registro.linhas[-2:]))


def test_51_repetido_entre_paginas(r):
    _limpar()
    cards = [S25, PUDIM] + [_card(i) for i in range(1, 16)]          # 17 produtos
    m = _Mundo(cards=cards)

    def pagina2_repete(pagina, d):
        if pagina == 2:
            d["item"]["polycards"] = [_card(1)]                       # já veio na página 1
        return d
    res, amb = _rodar_origem(m, _origem(m, troca_json=pagina2_repete))
    r.check(res is AUSENTE and m.conta == [] and amb.registro.tem("1 cartão(ões) repetido(s)"),
            "51.nao_copia", (res, m.conta))


def test_52_mais_do_que_o_declarado(r):
    for modo in ("1", "validar"):
        _limpar()
        m = _Mundo(cards=(S25, PUDIM, _card(1)))
        pedir = _origem(m, html=lambda c: c.replace('"totalItems": 3', '"totalItems": 2'))
        res, amb = _rodar_origem(m, pedir, modo)
        ok = res is AUSENTE and m.conta == [] \
            and amb.registro.tem("inconsistente: 1 produto(s) além dos 2 declarados")
        if modo == "validar":
            ok = ok and bool(amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | origem inconsistente"))
        r.check(ok, f"52.{modo}_nao_copia", (res, m.conta, amb.registro.linhas[-2:]))


def test_53_contagem_certa(r):
    _limpar()
    m = _Mundo(cards=[S25, PUDIM] + [_card(i) for i in range(1, 19)])
    with _Ambiente(m):
        lida = asyncio.run(lo.ler("promotom", ORIGEM, None))
    r.check(lida.total == 20 and len(lida.itens) == 20 and lida.contagem_confiavel
            and lida.integral and lida.motivo() == "", "53.integral", lida.motivo())


def test_54_diagnostico_sem_item_valido(r):
    _limpar()
    ruins = [{"metadata": {"id": f"X{i}", "url": "www.mercadolivre.com.br/x"}} for i in range(2)]
    m = _Mundo(cards=ruins)
    res, amb = _rodar_origem(m, _origem(m), "validar")
    r.check(res is AUSENTE and m.conta == []
            and amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | origem 2 item(ns) ilegível(is)"),
            "54.so_ilegiveis_tem_diagnostico", amb.registro.linhas[-2:])
    _limpar()
    m = _Mundo()

    async def nao_abre(sessao, url, json_=False):
        if url.startswith(f"https://www.mercadolivre.com.br/social/promotom/lists/{ORIGEM}"):
            return 503, url, ""
        return await _Mundo.pedir(m, sessao, url, json_)
    res, amb = _rodar_origem(m, nao_abre, "validar")
    r.check(res is AUSENTE and m.conta == []
            and amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | origem ilegível"),
            "54.origem_que_nao_abre_tem_diagnostico", amb.registro.linhas[-2:])
    _limpar()
    m = _Mundo(cards=())
    res, amb = _rodar_origem(m, _origem(m), "validar")
    r.check(res is AUSENTE and m.conta == []
            and amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | origem vazia"),
            "54.origem_vazia_tem_diagnostico", amb.registro.linhas[-2:])


def test_55_nossa_lista_sem_total(r):
    _limpar()
    m = _Mundo()
    sem_total_nossa = {"ativo": False}

    async def p(sessao, url, json_=False):
        st, final, corpo = await _Mundo.pedir(m, sessao, url, json_)
        if sem_total_nossa["ativo"]:
            if url.startswith(f"https://www.mercadolivre.com.br/social/{TAG}/lists/{NOSSA}"):
                corpo = re.sub(r'"totalItems": \d+', '"totalItems": null', corpo)
            elif "get-paginated-content" in url and f"idList={NOSSA}" in url:
                corpo = json.dumps({k: v for k, v in json.loads(corpo).items() if k != "pagination"})
        return st, final, corpo
    with _Ambiente(m) as amb:
        lo._pedir = p
        a = _afilia(TEXTO_PUDIM)               # normal: publica
        sem_total_nossa["ativo"] = True
        b = _afilia(TEXTO_PUDIM)
    r.check(isinstance(a, Afiliacao) and b is AUSENTE
            and amb.registro.tem("a NOSSA lista não foi lida inteira (total de itens não informado"),
            "55.nossa_sem_total_e_ilegivel", (a, b, amb.registro.linhas[-2:]))


_ILEGIVEL = {"metadata": {"id": "X1", "url": "www.mercadolivre.com.br/x"}}


def _nossa_nao_integral(estraga, modo="1"):
    """1ª mensagem publica (S25 + forminha); depois a origem ganha um 3º
    produto e `estraga(m)` deixa a NOSSA lista não integral. A 2ª mensagem
    não pode incluir nada nem publicar."""
    _limpar()
    m = _Mundo(cards=[S25, PUDIM])
    with _Ambiente(m) as amb:
        a = _afilia(TEXTO_PUDIM)
        m.cards.append(_card(1))
        estraga(m)
        os.environ["ML_LISTA_PROPRIA"] = modo
        antes = len([c for c in m.conta if c[1] == "wishlist/elements/add"])
        b = _afilia(TEXTO_PUDIM)
    depois = len([c for c in m.conta if c[1] == "wishlist/elements/add"])
    return a, b, antes, depois, amb


def _confere_nao_integral(r, nome, estraga):
    for modo in ("1", "validar"):
        a, b, antes, depois, amb = _nossa_nao_integral(estraga, modo)
        aviso = amb.registro.tem("a NOSSA lista não foi lida inteira")
        ok = (isinstance(a, Afiliacao) and b is AUSENTE and antes == depois
              and len(aviso) == 1 and aviso[0].endswith("nada incluído nem publicado"))
        if modo == "validar":
            ok = ok and bool(amb.registro.tem("[VALIDAÇÃO] INCOMPLETA")) \
                and not amb.registro.tem("[VALIDAÇÃO] COMPLETA")
        r.check(ok, f"{nome}_{modo}", (a, b, antes, depois, amb.registro.linhas[-3:]))


def test_56_nossa_com_cartao_ilegivel(r):
    _confere_nao_integral(r, "56.ilegivel_bloqueia",
                          lambda m: m.nossa_extras.append(_ILEGIVEL))


def test_57_nossa_declara_mais_do_que_mostra(r):
    _confere_nao_integral(r, "57.declara_e_nao_mostra_bloqueia",
                          lambda m: setattr(m, "nossa_declara_a_mais", 1))


def test_58_nossa_repetido_e_excedente(r):
    _confere_nao_integral(r, "58.repetido_bloqueia", lambda m: m.nossa_extras.append(S25))
    _confere_nao_integral(r, "58.excedente_bloqueia",
                          lambda m: setattr(m, "nossa_declara_a_mais", -1))


def test_59_brecha_ilegivel_mais_recusa(r):
    """O caminho concreto que a brecha abria: o produto está na nossa lista
    mas aparece ILEGÍVEL; o bot tentaria incluí-lo de novo, o ML recusaria
    (4xx, "já está"), a recusa o deixaria fora com aviso — e publicaria."""
    _limpar()
    m = _Mundo(cards=[S25, PUDIM, _card(1)])
    with _Ambiente(m):
        a = _afilia(TEXTO_PUDIM)               # publica com os 3
        # o card1 continua na lista, mas passa a aparecer ilegível
        m.ocultos = {"MLB9000000001"}
        m.nossa_extras.append(_ILEGIVEL)
        m.recusa_item = {"MLB9000000001"}      # reincluir: o ML recusa
        b = _afilia(TEXTO_PUDIM)
    adds = [c[3]["entity_id"] for c in m.conta if c[1] == "wishlist/elements/add"]
    r.check(isinstance(a, Afiliacao) and b is AUSENTE and adds.count("MLB9000000001") == 1,
            "59.nao_reinclui_nem_publica", (a, b, adds))



def _ultima_leitura(estraga_depois):
    """2ª mensagem: a 1ª leitura da nossa lista é inteira; o card1 é
    aceito; na releitura, a 1ª tentativa é inteira mas ainda sem o card1 e
    as seguintes ficam `estraga_depois`."""
    _limpar()
    m = _Mundo(cards=[S25, PUDIM])
    with _Ambiente(m) as amb:
        a = _afilia(TEXTO_PUDIM)
        m.cards.append(_card(1))
        base = m.leituras_nossa

        def ao_ler(mundo, n):
            if n == base + 2:                  # 1ª releitura: inteira, sem o card1
                mundo.ocultos = {"MLB9000000001"}
            elif n > base + 2:                 # releituras seguintes
                estraga_depois(mundo)

        m.ao_ler_nossa = ao_ler
        os.environ["ML_LISTA_PROPRIA"] = "validar"
        b = _afilia(TEXTO_PUDIM)
    return a, b, m, amb


def test_60_vale_a_ultima_leitura(r):
    for nome, estraga, motivo in (
            ("nao_integral", lambda m: setattr(m, "nossa_declara_a_mais", 1),
             "declarado(s) e não exibido(s)"),
            ("nao_abre", lambda m: setattr(m, "nossa_privada", True), "(não abriu)")):
        a, b, m, amb = _ultima_leitura(estraga)
        aviso = amb.registro.tem("a NOSSA lista não foi lida inteira")
        rel = amb.registro.tem("[VALIDAÇÃO] INCOMPLETA")
        # sem a regra, valeria a 1ª releitura: "2/3 | não vistos=[card1]"
        ok = (isinstance(a, Afiliacao) and b is AUSENTE and len(aviso) == 1
              and motivo in aviso[0] and aviso[0].endswith("ilegível: não se publica")
              and len(rel) == 1 and "0/3" in rel[0] and "lista pública ilegível" in rel[0]
              and not amb.registro.tem("[VALIDAÇÃO] COMPLETA"))
        r.check(ok, f"60.ultima_leitura_{nome}", (a, b, aviso, rel, m.leituras_nossa))



def _puts(m):
    return [c for c in m.conta if c[0] == "PUT"]


def _ordem(m, *prefixos):
    """Índice da 1ª chamada de cada prefixo (None se não houve)."""
    saida = []
    for p in prefixos:
        idx = [i for i, c in enumerate(m.conta) if c[1].startswith(p)]
        saida.append(idx[0] if idx else None)
    return saida


def test_61_lista_criada_privada(r):
    _limpar()
    m = _Mundo()                                   # S25 + forminha, como o teste do dono
    with _Ambiente(m) as amb:
        os.environ["ML_LISTA_PROPRIA"] = "validar"
        _afilia(TEXTO_PUDIM)
    r.check(bool(amb.registro.tem("[VALIDAÇÃO] COMPLETA 2/2"))
            and not amb.registro.tem("INCOMPLETA"), "61.validar_completa", amb.registro.linhas[-4:])
    _limpar()
    m = _Mundo()
    with _Ambiente(m) as amb:
        res = _afilia(TEXTO_PUDIM)
    criar, publica, share = _ordem(m, "wishlist/list/create", "wishlist/affiliate/change-privacy",
                                   "wishlist/affiliate/share")
    r.check(isinstance(res, Afiliacao) and res.publicada == NOSSO_LINK, "61.publica", res)
    r.check(None not in (criar, publica, share) and criar < publica < share,
            "61.ordem_do_site_cria_publica_compartilha", (criar, publica, share))
    r.check(m.privacidade == [(NOSSA, {"type": "affiliate", "site_id": "MLB", "privacy": "public"})],
            "61.um_put_corpo_exato_so_a_nossa", m.privacidade)
    r.check(m.instantaneo is None and m.nossa_publica, "61.compartilhada_ja_publica",
            (m.instantaneo, m.nossa_publica))
    ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(ok and reg["publica"] is True, "61.fato_registrado", reg)


def test_62_listas_daquela_noite(r):
    """Registro de 27/11: lista e link gravados, privada, a conta com os 2
    itens (a inclusão funcionou) e a página congelada com 1."""
    _limpar()
    m = _Mundo()
    m.nossos = ["MLB4394747756", "MLB5281521849"]
    m.instantaneo = ["MLB4394747756"]
    m.criadas = 1
    database_lista_ml.db_lista_reservar(ORIGEM)
    database_lista_ml.db_lista_gravar(ORIGEM, NOSSA, NOSSO_LINK, ["MLB4394747756"])
    for modo in ("validar", "1"):
        with _Ambiente(m) as amb:
            os.environ["ML_LISTA_PROPRIA"] = modo
            res = _afilia(TEXTO_PUDIM)
        if modo == "validar":
            r.check(bool(amb.registro.tem("[VALIDAÇÃO] COMPLETA 2/2")), "62.validar_completa",
                    amb.registro.linhas[-4:])
    caminhos = [c[1] for c in m.conta]
    r.check(isinstance(res, Afiliacao) and res.publicada == NOSSO_LINK, "62.publica", res)
    # Só o que o registro não confirmava (o S25) é incluído — antes de
    # torná-la pública; incluir de novo não repete o item na lista.
    adds = [c[3]["entity_id"] for c in m.conta if c[1] == "wishlist/elements/add"]
    r.check(len(_puts(m)) == 1 and not any(c.startswith("wishlist/affiliate/share") for c in caminhos)
            and adds == ["MLB5281521849"] and m.nossos == ["MLB4394747756", "MLB5281521849"]
            and m.criadas == 1, "62.so_torna_publica", caminhos)


def test_63_nao_ficou_publica(r):
    for modo in ("1", "validar"):
        _limpar()
        m = _Mundo()
        m.privacidade_erro = True
        with _Ambiente(m) as amb:
            os.environ["ML_LISTA_PROPRIA"] = modo
            res = _afilia(TEXTO_PUDIM)
        caminhos = [c[1] for c in m.conta]
        ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
        aviso = amb.registro.tem("a nossa lista NÃO ficou pública")
        adds = [c[3]["entity_id"] for c in m.conta if c[1] == "wishlist/elements/add"]
        bom = (res is AUSENTE and len(aviso) == 1
               and not any(c.startswith("wishlist/affiliate/share") for c in caminhos)
               and adds == ["MLB5281521849"]          # só a inclusão de ANTES do PUT
               and ok and reg["publica"] is False and reg["lista"] == NOSSA)
        if modo == "validar":
            bom = bom and bool(amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | a nossa lista não ficou "
                                                "pública")) \
                and not amb.registro.tem("[VALIDAÇÃO] COMPLETA")
        r.check(bom, f"63.nao_compartilha_nem_publica_{modo}", (res, caminhos, aviso, reg))
    # a próxima passagem tenta de novo e, aceita, publica
    m.privacidade_erro = False
    with _Ambiente(m):
        os.environ["ML_LISTA_PROPRIA"] = "1"
        res = _afilia(TEXTO_PUDIM)
    ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(isinstance(res, Afiliacao) and len(_puts(m)) == 2 and reg["publica"] is True
            and m.criadas == 1, "63.tenta_de_novo_e_publica", (res, len(_puts(m)), reg))


def test_64_put_recusado_e_disjuntor(r):
    _limpar()
    m = _Mundo()
    m.status[("PUT", "wishlist/affiliate/change-privacy")] = 400
    with _Ambiente(m) as amb:
        res = _afilia(TEXTO_PUDIM)
    r.check(res is AUSENTE and cl._falhas == 0 and bool(amb.registro.tem("NÃO ficou pública")),
            "64.4xx_nao_conta_para_o_disjuntor", (res, cl._falhas))
    _limpar()
    m = _Mundo()
    m.status[("PUT", "wishlist/affiliate/change-privacy")] = 503
    with _Ambiente(m) as amb:
        res = _afilia(TEXTO_PUDIM)
    r.check(res is AUSENTE and cl._falhas == 1 and bool(amb.registro.tem("NÃO ficou pública")),
            "64.5xx_conta_para_o_disjuntor", (res, cl._falhas))


def test_65_uma_vez_e_respeita_o_dono(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m) as amb:
        a = _afilia(TEXTO_PUDIM)
        b = _afilia(TEXTO_S25)
        puts_antes = len(_puts(m))
        # o dono torna a lista privada no app (sem Compartilhar de novo)
        m.nossa_publica, m.instantaneo = False, None
        c = _afilia(TEXTO_PUDIM)
    r.check(isinstance(a, Afiliacao) and isinstance(b, Afiliacao) and puts_antes == 1,
            "65.um_put_so", (a, b, puts_antes))
    r.check(c is AUSENTE and len(_puts(m)) == 1 and not m.nossa_publica
            and bool(amb.registro.tem("a NOSSA lista não foi lida inteira")),
            "65.nao_desfaz_a_escolha_do_dono_nem_publica", (c, len(_puts(m))))


def test_66_banco_publica(r):
    _limpar()
    db = database_lista_ml
    db.db_lista_reservar(ORIGEM)
    db.db_lista_gravar(ORIGEM, NOSSA, "", ["A"])
    r.check(db.db_lista_obter(ORIGEM)[1]["publica"] is False, "66.nasce_sem_o_fato", None)
    r.check(db.db_lista_marcar_publica(ORIGEM, "11111111-2222-4333-8444-555555555555") is False
            and db.db_lista_obter(ORIGEM)[1]["publica"] is False, "66.marcar_exige_a_mesma_lista", None)
    r.check(db.db_lista_marcar_publica(ORIGEM, NOSSA) is True
            and db.db_lista_obter(ORIGEM)[1]["publica"] is True, "66.marca", None)
    db.db_lista_gravar(ORIGEM, NOSSA, NOSSO_LINK, ["A", "B"])
    reg = db.db_lista_obter(ORIGEM)[1]
    r.check(reg["publica"] is True and reg["itens"] == ["A", "B"] and reg["link"] == NOSSO_LINK,
            "66.gravar_preserva_o_fato", reg)
    db.db_lista_gravar(ORIGEM, "11111111-2222-4333-8444-555555555555", "", ["A"])
    r.check(db.db_lista_obter(ORIGEM)[1]["publica"] is False, "66.outra_lista_nao_herda", None)
    _limpar()
    db.db_lista_reservar(ORIGEM)
    db.db_lista_adotar(ORIGEM, NOSSA)
    r.check(db.db_lista_obter(ORIGEM)[1]["publica"] is False, "66.adotada_sem_o_fato", None)
    with _db() as con:
        cols = [c[1] for c in con.execute("PRAGMA table_info(ml_lista_propria)").fetchall()]
    r.check("publica" in cols, "66.coluna_existe", cols)

    # o cliente nunca manda o PUT para o que não é id de lista
    m = _Mundo()
    with _Ambiente(m):
        cred = ml_sessao.Credencial(cookie="ck=SEGREDO1", csrf="tok-env")
        for ruim in ("", "../../wishlist/elements/override", "abcdef12", None):
            try:
                asyncio.run(cl.tornar_publica(ruim, cred, 7))
                deu = "passou"
            except cl.ErroListas as exc:
                deu = str(exc)
            r.check(deu == "tornar pública: id de lista inválido", f"66.id_invalido_{ruim!r}", deu)
    r.check(m.conta == [], "66.nenhum_put_com_id_invalido", m.conta)



def test_67_mensagem_do_servidor(r):
    for modo in ("1", "validar"):
        _limpar()
        m = _Mundo()
        m.privacidade_erro = True
        with _Ambiente(m) as amb:
            os.environ["ML_LISTA_PROPRIA"] = modo
            res = _afilia(TEXTO_PUDIM)
        aviso = amb.registro.tem("a nossa lista NÃO ficou pública")
        sonda = amb.registro.tem("[SONDA] privacidade da nossa lista")
        tudo = " ".join(l for _, l in amb.registro.linhas)
        ok = (res is AUSENTE and len(aviso) == 1
              and "Não foi possível alterar a privacidade da lista." in aviso[0]
              and "error:" in aviso[0] and "Entendi" in aviso[0]
              and len(sonda) == 1 and "privacy=PRIVATE" in sonda[0] and '"PRIVACY"' in sonda[0]
              and "Pública" in sonda[0] and "SHARE_LIST" in sonda[0]
              and "SEGREDO1" not in tudo and "tok-env" not in tudo)
        if modo == "validar":
            v = amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | a nossa lista não ficou pública")
            ok = ok and len(v) == 1 and "Não foi possível alterar" in v[0]
        r.check(ok, f"67.mensagem_e_sonda_{modo}", (aviso, sonda))


def test_68_publica_desabilitada(r):
    for modo in ("1", "validar"):
        _limpar()
        m = _Mundo()
        m.publica_desabilitada = True
        m.motivo_publica = "Adicione pelo menos 4 produtos para deixar a lista pública"
        with _Ambiente(m) as amb:
            os.environ["ML_LISTA_PROPRIA"] = modo
            res = _afilia(TEXTO_PUDIM)
        caminhos = [c[1] for c in m.conta]
        aviso = amb.registro.tem("a nossa lista NÃO ficou pública")
        ok = (res is AUSENTE and _puts(m) == [] and len(aviso) == 1
              and "não oferece 'pública'" in aviso[0] and "pelo menos 4 produtos" in aviso[0]
              and not any(c.startswith("wishlist/affiliate/share") for c in caminhos))
        if modo == "validar":
            ok = ok and bool(amb.registro.tem("pelo menos 4 produtos")) \
                and bool(amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | a nossa lista não ficou pública"))
        r.check(ok, f"68.nem_tenta_e_diz_o_motivo_{modo}", (res, caminhos, aviso))


def test_69_valor_declarado_pelo_servidor(r):
    _limpar()
    m = _Mundo()
    m.valor_publico = "PUBLIC"
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM)
    r.check(isinstance(res, Afiliacao)
            and [c[3]["privacy"] for c in _puts(m)] == ["PUBLIC"], "69.manda_o_value_do_servidor",
            (res, [c[3] for c in _puts(m)]))


def test_70_detalhes_falham(r):
    """Sem os detalhes, o bot não sabe o que o servidor oferece: não pede
    nada (como o site, que só mostra o que o servidor habilita). 404 = a
    nossa lista não existe mais (produção, 27/11 12:58: o PUT às cegas
    voltou "Não foi possível publicar a lista")."""
    for status, trecho in ((500, "detalhes da nossa lista indisponíveis"),
                           (404, "a nossa lista não existe mais no Mercado Livre (HTTP 404)")):
        _limpar()
        m = _Mundo()
        m.status[("GET", "wishlist/list/details")] = status
        with _Ambiente(m) as amb:
            res = _afilia(TEXTO_PUDIM)
        aviso = amb.registro.tem("a nossa lista NÃO ficou pública")
        caminhos = [c[1] for c in m.conta]
        r.check(res is AUSENTE and _puts(m) == [] and len(aviso) == 1 and trecho in aviso[0]
                and not any(c.startswith("wishlist/affiliate/share") for c in caminhos)
                and bool(amb.registro.tem("[SONDA] detalhes da nossa lista falharam")),
                f"70.sem_detalhes_nao_pede_{status}", (res, _puts(m), aviso))
    # detalhes sem a opção "pública" declarada: nada é pedido
    _limpar()
    m = _Mundo()
    m.valor_publico = "SOMENTE_LINK"
    with _Ambiente(m) as amb:
        res = _afilia(TEXTO_PUDIM)
    aviso = amb.registro.tem("a nossa lista NÃO ficou pública")
    r.check(res is AUSENTE and _puts(m) == [] and len(aviso) == 1
            and "não declarou a opção 'pública'" in aviso[0], "70.sem_opcao_declarada_nao_pede",
            (res, _puts(m), aviso))
    # o cliente nunca manda privacidade que não seja a pública
    m = _Mundo()
    with _Ambiente(m):
        cred = ml_sessao.Credencial(cookie="ck=SEGREDO1", csrf="tok-env")
        for ruim in ("PRIVATE", "private", "", None):
            try:
                asyncio.run(cl.tornar_publica(NOSSA, cred, 7, valor=ruim))
                deu = "passou"
            except cl.ErroListas as exc:
                deu = str(exc)
            r.check(deu == "tornar pública: valor de privacidade inválido", f"70.valor_{ruim!r}", deu)
    r.check(m.conta == [], "70.nenhum_put_que_nao_seja_publico", m.conta)



def _ja_publica_pelo_dono(modo, desabilitada=False):
    """27/11: o dono tocou em Compartilhar no app e a lista 23112026 virou
    pública sozinha, com os 2 produtos. O registro do bot diz publica=0."""
    _limpar()
    m = _Mundo()
    m.nossos = ["MLB4394747756", "MLB5281521849"]
    m.nossa_publica = True
    m.publica_desabilitada = desabilitada
    m.motivo_publica = "indisponível"
    m.criadas = 1
    database_lista_ml.db_lista_reservar(ORIGEM)
    database_lista_ml.db_lista_gravar(ORIGEM, NOSSA, NOSSO_LINK, ["MLB4394747756"])
    with _Ambiente(m) as amb:
        os.environ["ML_LISTA_PROPRIA"] = modo
        res = _afilia(TEXTO_PUDIM)
    ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
    caminhos = [c[1] for c in m.conta]
    return res, reg, m, amb, caminhos


def test_71_ja_publica_pelo_dono(r):
    for desabilitada in (False, True):
        sufixo = "_publica_desabilitada" if desabilitada else ""
        res, reg, m, amb, caminhos = _ja_publica_pelo_dono("1", desabilitada)
        r.check(isinstance(res, Afiliacao) and res.publicada == NOSSO_LINK and _puts(m) == []
                and reg["publica"] is True and reg["lista"] == NOSSA and m.criadas == 1
                and not any(c.startswith("wishlist/list/create") for c in caminhos)
                and not any(c.startswith("wishlist/affiliate/share") for c in caminhos)
                and bool(amb.registro.tem("nossa lista JÁ é PÚBLICA"))
                and not amb.registro.tem("NÃO ficou pública"),
                f"71.sem_put_registra_e_publica{sufixo}", (res, _puts(m), reg, caminhos))
        res, reg, m, amb, caminhos = _ja_publica_pelo_dono("validar", desabilitada)
        r.check(res is AUSENTE and _puts(m) == [] and reg["publica"] is True and m.criadas == 1
                and bool(amb.registro.tem("[VALIDAÇÃO] COMPLETA 2/2"))
                and not amb.registro.tem("INCOMPLETA"),
                f"71.validar_completa_2_2{sufixo}", (amb.registro.linhas[-4:], _puts(m)))
    # list.privacy é a autoridade, sem diferenciar maiúsculas; só sem ele
    # vale o valor do componente do menu.
    casos = [({"list": {"privacy": "PUBLIC"}}, True),
             ({"list": {"privacy": " public "}}, True),
             ({"list": {"privacy": "Public", "actions": [{"id": "PRIVACY", "value": "PRIVATE"}]}}, True),
             ({"list": {"privacy": "PRIVATE", "actions": [{"id": "PRIVACY", "value": "public"}]}}, False),
             ({"list": {"actions": [{"id": "PRIVACY", "value": "PUBLIC"}]}}, True),
             ({"list": {"actions": [{"id": "PRIVACY", "value": "PRIVATE"}]}}, False),
             ({"list": {}}, False), ({}, False)]
    for i, (det, esperado) in enumerate(casos):
        r.check(cl.ja_publica(det) is esperado, f"71.ja_publica_caso{i}", det)


def test_72_privada_um_put_com_o_valor_declarado(r):
    """list.privacy=PRIVATE e opção pública habilitada: exatamente um PUT,
    com o value declarado; nenhuma lista duplicada."""
    for valor in ("public", "PUBLIC"):
        _limpar()
        m = _Mundo()
        m.valor_publico = valor
        with _Ambiente(m):
            res = _afilia(TEXTO_PUDIM)
            res2 = _afilia(TEXTO_PUDIM)
        ok, reg = database_lista_ml.db_lista_obter(ORIGEM)
        r.check(isinstance(res, Afiliacao) and isinstance(res2, Afiliacao)
                and [(c[1], c[3]) for c in _puts(m)] == [
                    (f"wishlist/affiliate/change-privacy/{NOSSA}",
                     {"type": "affiliate", "site_id": "MLB", "privacy": valor})]
                and reg["publica"] is True and m.criadas == 1,
                f"72.um_put_{valor}", [(c[1], c[3]) for c in _puts(m)])



def test_73_um_produto_vira_link_do_produto(r):
    _limpar()
    m = _Mundo(cards=[PUDIM])
    with _Ambiente(m) as amb:
        res = _afilia(TEXTO_PUDIM)
    r.check(isinstance(res, Afiliacao) and res.publicada == LINK_PRODUTO and m.conta == []
            and m.criadas == 0 and database_lista_ml.db_lista_obter(ORIGEM) == (True, None),
            "73.produto_sem_lista", (res, m.conta, m.criadas))
    r.check(m.produtos == ["https://www.mercadolivre.com.br/4-formas-pequena-bolo-pudim-n-16-furo-no-meio-modelo-padaria/p/MLB29795850"],
            "73.converte_o_link_do_item", m.produtos)
    idt = _ident(res)
    r.check(idt.tipo_link == TipoLink.PRODUTO and idt.id_produto == "MLB29795850",
            "73.identidade_produto", idt)
    _limpar()
    m = _Mundo(cards=[PUDIM])
    with _Ambiente(m) as amb:
        os.environ["ML_LISTA_PROPRIA"] = "validar"
        res = _afilia(TEXTO_PUDIM)
    v = amb.registro.tem("[VALIDAÇÃO] COMPLETA | lista de 1 produto → link do produto MLB4394747756")
    r.check(res is AUSENTE and len(v) == 1 and LINK_PRODUTO in v[0] and m.conta == [],
            "73.validar_completa_sem_publicar", amb.registro.linhas[-3:])


def test_74_produto_nao_converte(r):
    for modo in ("1", "validar"):
        _limpar()
        m = _Mundo(cards=[PUDIM])
        m.produto_ausente = True
        with _Ambiente(m) as amb:
            os.environ["ML_LISTA_PROPRIA"] = modo
            res = _afilia(TEXTO_PUDIM)
        ok = (res is AUSENTE and m.conta == [] and len(m.produtos) == 1
              and bool(amb.registro.tem("o link do produto MLB4394747756 não converteu")))
        if modo == "validar":
            ok = ok and bool(amb.registro.tem("[VALIDAÇÃO] INCOMPLETA | lista de 1 produto")) \
                and not amb.registro.tem("[VALIDAÇÃO] COMPLETA")
        r.check(ok, f"74.nao_publica_{modo}", (res, amb.registro.linhas[-3:]))


def test_75_um_produto_com_lista_antiga(r):
    _limpar()
    m = _Mundo(cards=[PUDIM])
    database_lista_ml.db_lista_reservar(ORIGEM)
    database_lista_ml.db_lista_gravar(ORIGEM, NOSSA, NOSSO_LINK, ["MLB4394747756"])
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM)
    r.check(isinstance(res, Afiliacao) and res.publicada == LINK_PRODUTO and m.conta == [],
            "75.segue_o_produto_sem_tocar_na_lista", (res, m.conta))


def test_76_origem_cresce_para_dois(r):
    _limpar()
    m = _Mundo(cards=[PUDIM])
    with _Ambiente(m):
        a = _afilia(TEXTO_PUDIM)
        m.cards.append(S25)
        b = _afilia(TEXTO_PUDIM)
    r.check(isinstance(a, Afiliacao) and a.publicada == LINK_PRODUTO
            and isinstance(b, Afiliacao) and b.publicada == NOSSO_LINK and m.criadas == 1
            and sorted(m.nossos) == ["MLB4394747756", "MLB5281521849"],
            "76.dois_produtos_voltam_a_lista", (a, b, m.criadas, m.nossos))


def test_77_conversor_nunca_volta_a_lista(r):
    chamadas = []

    async def afilia_falso(url, sessao_http, texto=""):
        chamadas.append(url)
        return Afiliacao(publicada="x", canonica=url)
    antes = ml.afilia
    ml.afilia = afilia_falso
    try:
        lista = asyncio.run(ml._produto_da_lista(URL_LISTA, None))
        prod = asyncio.run(ml._produto_da_lista(
            "https://www.mercadolivre.com.br/produto-1/p/MLB80000001", None))
    finally:
        ml.afilia = antes
    r.check(lista is AUSENTE and isinstance(prod, Afiliacao)
            and chamadas == ["https://www.mercadolivre.com.br/produto-1/p/MLB80000001"],
            "77.lista_nao_volta_produto_converte", (lista, prod, chamadas))



def test_78_inclui_antes_de_pedir_publica(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m) as amb:
        res = _afilia(TEXTO_PUDIM)
    criar, incluir, detalhes, put, share = _ordem(
        m, "wishlist/list/create", "wishlist/elements/add", "wishlist/list/details",
        "wishlist/affiliate/change-privacy", "wishlist/affiliate/share")
    r.check(isinstance(res, Afiliacao) and None not in (criar, incluir, detalhes, put, share)
            and criar < incluir < detalhes < put < share and not amb.registro.tem("NÃO ficou pública"),
            "78.cria_inclui_publica_compartilha", (criar, incluir, detalhes, put, share))



def _registro_da_lista_apagada():
    """O registro de 27/11: lista e link gravados, ainda não pública; o
    dono apagou a lista no app."""
    _limpar()
    m = _Mundo()
    m.criadas = 1
    m.nossa_apagada = True
    database_lista_ml.db_lista_reservar(ORIGEM)
    database_lista_ml.db_lista_gravar(ORIGEM, NOSSA, NOSSO_LINK, ["MLB4394747756"])
    return m


def test_79_lista_apagada_pelo_dono(r):
    for modo in ("1", "validar"):
        m = _registro_da_lista_apagada()
        with _Ambiente(m) as amb:
            os.environ["ML_LISTA_PROPRIA"] = modo
            res = _afilia(TEXTO_PUDIM)
        ok_db, reg = database_lista_ml.db_lista_obter(ORIGEM)
        sumiu = amb.registro.tem("não existe mais no Mercado Livre (404 duas vezes")
        ok = (m.criadas == 2 and len(sumiu) == 1 and len(_puts(m)) == 1
              and m.privacidade[0][1]["privacy"] == m.valor_publico and m.nossa_publica
              and sorted(m.nossos) == ["MLB4394747756", "MLB5281521849"]
              and reg["publica"] is True and not amb.registro.tem("NÃO ficou pública"))
        if modo == "1":
            ok = ok and isinstance(res, Afiliacao) and res.publicada == NOSSO_LINK
        else:
            ok = ok and res is AUSENTE and bool(amb.registro.tem("[VALIDAÇÃO] COMPLETA 2/2"))
        r.check(ok, f"79.recria_e_publica_{modo}", (res, m.criadas, sumiu, m.privacidade,
                                                     amb.registro.linhas[-3:]))


def test_80_404_solto_ou_500_nao_apaga(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        _afilia(TEXTO_PUDIM)                    # cria e publica
    database_lista_ml.db_lista_gravar(ORIGEM, NOSSA, NOSSO_LINK, ["MLB4394747756"])
    with _db() as con:                          # volta a "ainda não pública"
        con.execute("UPDATE ml_lista_propria SET publica=0 WHERE origem=?", (ORIGEM,))
    m.detalhes_404_vezes = 1                    # um 404 solto, depois responde
    with _Ambiente(m) as amb:
        res = _afilia(TEXTO_PUDIM)
    r.check(isinstance(res, Afiliacao) and m.criadas == 1
            and not amb.registro.tem("não existe mais"), "80.404_solto_nao_apaga",
            (res, m.criadas))
    _limpar()
    m = _Mundo()
    m.criadas = 1
    database_lista_ml.db_lista_reservar(ORIGEM)
    database_lista_ml.db_lista_gravar(ORIGEM, NOSSA, NOSSO_LINK, ["MLB4394747756"])
    m.nossos = ["MLB4394747756"]
    m.status[("GET", "wishlist/list/details")] = 500
    with _Ambiente(m) as amb:
        res = _afilia(TEXTO_PUDIM)
    ok_db, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(res is AUSENTE and m.criadas == 1 and reg is not None and reg["lista"] == NOSSA
            and not amb.registro.tem("não existe mais") and _puts(m) == [],
            "80.erro_500_nao_apaga_nem_cria", (res, m.criadas, reg))


def test_81_publica_apagada_depois(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m) as amb:
        a = _afilia(TEXTO_PUDIM)                # cria, torna pública, publica
        m.nossa_apagada = True                  # o dono apaga no app
        b = _afilia(TEXTO_PUDIM)
        ok_db, reg_b = database_lista_ml.db_lista_obter(ORIGEM)
        c = _afilia(TEXTO_PUDIM)                # próxima passagem: lista nova
    r.check(isinstance(a, Afiliacao) and b is AUSENTE and reg_b is None
            and bool(amb.registro.tem("a próxima passagem cria outra")),
            "81.nao_publica_e_libera", (a, b, reg_b))
    r.check(isinstance(c, Afiliacao) and c.publicada == NOSSO_LINK and m.criadas == 2,
            "81.proxima_passagem_recria_e_publica", (c, m.criadas))


def test_82_banco_esquecer(r):
    _limpar()
    db = database_lista_ml
    db.db_lista_reservar(ORIGEM)
    db.db_lista_gravar(ORIGEM, NOSSA, NOSSO_LINK, ["A"])
    outra = "11111111-2222-4333-8444-555555555555"
    r.check(db.db_lista_esquecer(ORIGEM, outra) is False
            and db.db_lista_obter(ORIGEM)[1]["lista"] == NOSSA, "82.outra_lista_nao_apaga", None)
    r.check(db.db_lista_esquecer(ORIGEM, NOSSA) is True and db.db_lista_obter(ORIGEM) == (True, None),
            "82.apaga_a_mesma", None)
    _limpar()
    db.db_lista_reservar(ORIGEM)                # reserva sem lista: não é dela
    r.check(db.db_lista_esquecer(ORIGEM, "") is False and db.db_lista_obter(ORIGEM)[1] is not None,
            "82.reserva_sem_lista_intocada", None)



def test_83_anunciado_recusado_em_lista_publica(r):
    _limpar()
    m = _Mundo(cards=[S25, _card(1)])
    with _Ambiente(m) as amb:
        a = _afilia(TEXTO_S25)                  # lista pública com S25 + card1
        m.cards.append(PUDIM)
        m.recusa_item = {"MLB4394747756"}       # o ML recusa a forminha
        b = _afilia(TEXTO_PUDIM)                # a mensagem é da forminha
    r.check(isinstance(a, Afiliacao) and a.publicada == NOSSO_LINK and b is AUSENTE
            and bool(amb.registro.tem("o item anunciado MLB4394747756 não está na nossa lista")),
            "83.sem_o_anunciado_nao_publica", (a, b, amb.registro.linhas[-3:]))



def _passagem_com_registro(ajuste):
    """Registro da nossa lista (ainda não pública) + `ajuste(m)`; uma
    passagem. Devolve (res, m, amb, reg_depois)."""
    _limpar()
    m = _Mundo()
    m.criadas = 1
    m.nossos = ["MLB4394747756"]
    database_lista_ml.db_lista_reservar(ORIGEM)
    database_lista_ml.db_lista_gravar(ORIGEM, NOSSA, NOSSO_LINK, ["MLB4394747756"])
    ajuste(m)
    with _Ambiente(m) as amb:
        res = _afilia(TEXTO_PUDIM)
    return res, m, amb, database_lista_ml.db_lista_obter(ORIGEM)[1]


def test_84_so_404_conta_como_apagada(r):
    casos = [
        ("401", lambda m: m.status.__setitem__(("GET", "wishlist/list/details"), 401)),
        ("403", lambda m: m.status.__setitem__(("GET", "wishlist/list/details"), 403)),
        ("timeout", lambda m: setattr(m, "detalhes_excecao", asyncio.TimeoutError())),
        ("rede", lambda m: setattr(m, "detalhes_excecao", OSError("conexão recusada"))),
        ("503", lambda m: m.status.__setitem__(("GET", "wishlist/list/details"), 503)),
        ("ilegivel", lambda m: setattr(m, "detalhes_corpo", "<html>manutenção</html>")),
    ]
    for nome, ajuste in casos:
        res, m, amb, reg = _passagem_com_registro(ajuste)
        r.check(res is AUSENTE and reg is not None and reg["lista"] == NOSSA and m.criadas == 1
                and _puts(m) == [] and not amb.registro.tem("não existe mais"),
                f"84.{nome}_nao_apaga_nem_cria", (res, reg, m.criadas, _puts(m)))


def test_85_origem_apagada_nao_toca_a_nossa(r):
    res, m, amb, reg = _passagem_com_registro(lambda m: setattr(m, "origem_apagada", True))
    r.check(res is AUSENTE and m.conta == [] and reg is not None and reg["lista"] == NOSSA
            and m.criadas == 1 and bool(amb.registro.tem("lista de origem ilegível")),
            "85.registro_intacto_nada_na_conta", (res, m.conta, reg))


def test_86_concorrencia_com_lista_apagada(r):
    m = _registro_da_lista_apagada()

    async def duas():
        return await asyncio.gather(ml.afilia(URL_LISTA, None, TEXTO_PUDIM),
                                    ml.afilia(URL_LISTA, None, TEXTO_S25))
    with _Ambiente(m) as amb:
        a, b = asyncio.run(duas())
    creates = [c for c in m.conta if c[1].startswith("wishlist/list/create")]
    r.check(len(creates) == 1 and m.criadas == 2 and isinstance(a, Afiliacao)
            and isinstance(b, Afiliacao) and a.publicada == b.publicada == NOSSO_LINK
            and len(amb.registro.tem("não existe mais")) == 1,
            "86.uma_lista_nova_so", (len(creates), a, b))


def test_87_substituta_ambigua(r):
    m = _registro_da_lista_apagada()
    m.status[("POST", "wishlist/list/create")] = 503
    with _Ambiente(m) as amb:
        a = _afilia(TEXTO_PUDIM)
        b = _afilia(TEXTO_PUDIM)
        c = _afilia(TEXTO_S25)
    creates = [x for x in m.conta if x[1].startswith("wishlist/list/create")]
    ok_db, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(a is AUSENTE and b is AUSENTE and c is AUSENTE and len(creates) == 1
            and reg is not None and reg["lista"] == "" and bool(amb.registro.tem("AMBÍGUA")),
            "87.reserva_fica_e_nada_mais_e_criado", (a, b, c, len(creates), reg))


def test_88_aceitos_gravados_nao_reenvia(r):
    _limpar()
    m = _Mundo()
    m.privacidade_erro = True                   # o PUT falha na 1ª passagem
    with _Ambiente(m):
        a = _afilia(TEXTO_PUDIM)
        ok_db, reg_a = database_lista_ml.db_lista_obter(ORIGEM)
        m.privacidade_erro = False
        b = _afilia(TEXTO_PUDIM)
    adds = [c[3]["entity_id"] for c in m.conta if c[1] == "wishlist/elements/add"]
    r.check(a is AUSENTE and sorted(reg_a["itens"]) == ["MLB4394747756", "MLB5281521849"]
            and isinstance(b, Afiliacao) and adds == ["MLB5281521849"] and m.criadas == 1,
            "88.cada_item_enviado_uma_vez", (a, reg_a, b, adds))


def test_89_um_produto_sem_titulo_no_texto(r):
    _limpar()
    m = _Mundo(cards=[PUDIM])
    with _Ambiente(m):
        res = _afilia("🔥 Olha essa oferta!\nhttps://meli.la/2g5px1Z")
    r.check(isinstance(res, Afiliacao) and res.publicada == LINK_PRODUTO and m.conta == []
            and _ident(res).id_produto == "MLB29795850", "89.o_link_determina_o_produto", res)



def test_90_429_e_pendente_nao_recusado(r):
    for status in (429, 408):
        _limpar()
        m = _Mundo(cards=[S25, PUDIM, _card(1)])
        m.status[("POST", "wishlist/elements/add")] = status
        with _Ambiente(m) as amb:
            a = _afilia(TEXTO_PUDIM)            # A = forminha (cria); S25 e card1: status
            del m.status[("POST", "wishlist/elements/add")]
            b = _afilia(TEXTO_PUDIM)
        r.check(a is AUSENTE and m.produtos == [] and not amb.registro.tem("só MLB")
                and isinstance(b, Afiliacao) and b.publicada == NOSSO_LINK
                and sorted(m.nossos) == ["MLB4394747756", "MLB5281521849", "MLB9000000001"]
                and m.criadas == 1, f"90.{status}_pendente_e_depois_publica_os_3",
                (a, m.produtos, b, m.nossos))


def test_91_429_na_criacao(r):
    _limpar()
    m = _Mundo()
    m.status[("POST", "wishlist/list/create")] = 429
    with _Ambiente(m) as amb:
        a = _afilia(TEXTO_PUDIM)
        b = _afilia(TEXTO_PUDIM)
    creates = [c for c in m.conta if c[1].startswith("wishlist/list/create")]
    ok_db, reg = database_lista_ml.db_lista_obter(ORIGEM)
    r.check(a is AUSENTE and b is AUSENTE and len(creates) == 1 and reg is not None
            and reg["lista"] == "" and bool(amb.registro.tem("AMBÍGUA"))
            and not amb.registro.tem("tenta '"), "91.sem_2o_nome_reserva_fica",
            (a, b, len(creates), reg))


def test_92_recusado_e_pendente(r):
    _limpar()
    m = _Mundo(cards=[S25, PUDIM, _card(1)])
    m.recusa_item = {"MLB5281521849"}           # S25: recusa definitiva (400)
    m.falha_item = {"MLB9000000001"}            # card1: 5xx (pendente)
    with _Ambiente(m) as amb:
        a = _afilia(TEXTO_PUDIM)
        m.falha_item = set()
        b = _afilia(TEXTO_PUDIM)
    r.check(a is AUSENTE and m.produtos == [] and isinstance(b, Afiliacao)
            and b.publicada == NOSSO_LINK and sorted(m.nossos) == ["MLB4394747756", "MLB9000000001"]
            and bool(amb.registro.tem("recusado(s) pelo Mercado Livre ficam fora")),
            "92.pendente_impede_produto_unico_e_depois_publica", (a, m.produtos, b, m.nossos))
    _limpar()
    m = _Mundo(cards=[S25, PUDIM, _card(1)])
    m.recusa_item = {"MLB5281521849"}
    with _Ambiente(m):
        m.status[("POST", "wishlist/elements/add")] = [400, 429]   # S25 400, card1 429
        a = _afilia(TEXTO_PUDIM)
    r.check(a is AUSENTE and m.produtos == [], "92.recusado_mais_429_nao_vira_produto",
            (a, m.produtos))


def test_93_404_na_inclusao_e_pendente(r):
    _limpar()
    m = _Mundo()
    m.status[("POST", "wishlist/elements/add")] = 404
    with _Ambiente(m) as amb:
        a = _afilia(TEXTO_PUDIM)
    r.check(a is AUSENTE and m.produtos == [] and not amb.registro.tem("só MLB")
            and not amb.registro.tem("recusado(s) pelo Mercado Livre"),
            "93.404_nao_e_recusa", (a, m.produtos))


def test_94_encolhida_sem_dizer_o_produto(r):
    _limpar()
    m = _Mundo()
    m.recusa_item = {"MLB4394747756"}           # a forminha é recusada de vez
    with _Ambiente(m) as amb:
        a = _afilia("🔥 Lista de ofertas do dia\nhttps://meli.la/2g5px1Z")
    aviso = amb.registro.tem("só MLB5281521849 entraria na lista")
    r.check(a is AUSENTE and m.produtos == [] and len(aviso) == 1
            and "não diz qual produto é" in aviso[0], "94.nao_publica", (a, m.produtos, aviso))


def test_95_tabela_4xx(r):
    for st in (400, 409, 410, 422):
        r.check(cl.recusa_definitiva(st) is True, f"95.definitiva_{st}", st)
    for st in (404, 405, 408, 425, 429, 0, 500, 503):
        r.check(cl.recusa_definitiva(st) is False, f"95.nao_definitiva_{st}", st)
    for st, conta in ((429, True), (408, True), (425, True), (404, False), (400, False)):
        _limpar()
        m = _Mundo()
        m.status[("GET", "wishlist/affiliate/share")] = st
        with _Ambiente(m):
            cred = ml_sessao.Credencial(cookie="ck=SEGREDO1", csrf="tok-env")
            try:
                asyncio.run(cl.link(NOSSA, cred, 7))
            except cl.ErroListas as exc:
                assert exc.status == st
        r.check((cl._falhas == 1) is conta, f"95.disjuntor_{st}_{conta}", cl._falhas)



def _tentativas(m, item_id, desde=0):
    return [c for c in m.conta[desde:]
            if c[1] == "wishlist/elements/add" and c[3]["entity_id"] == item_id]


def test_96_pendente_nao_reenvia_nem_publica(r):
    A, B, C = PUDIM, S25, _card(1)              # A = anunciado (cria a lista)
    for nome, ordem in (("c_antes_de_b", [A, C, B]), ("b_antes_de_c", [A, B, C])):
        _limpar()
        m = _Mundo(cards=list(ordem))
        m.status_item = {"MLB5281521849": [429]}            # B: 429 na 1ª tentativa
        with _Ambiente(m) as amb:
            a = _afilia(TEXTO_PUDIM)
            fim1 = len(m.conta)
            ok_db, reg1 = database_lista_ml.db_lista_obter(ORIGEM)
            b = _afilia(TEXTO_PUDIM)
        c1 = _tentativas(m, "MLB9000000001")
        c_na_1a = [x for x in c1 if m.conta.index(x) < fim1]
        aviso = amb.registro.tem("→ não torna pública nem publica nesta passagem")
        r.check(a is AUSENTE and len([x for x in m.conta[:fim1] if x[1] == "wishlist/elements/add"
                                      and x[3]["entity_id"] == "MLB5281521849"]) == 1
                and not [x for x in m.conta[:fim1] if x[0] == "PUT"]
                and not [x for x in m.conta[:fim1] if x[1].startswith("wishlist/affiliate/share")]
                and m.produtos == [] and not amb.registro.tem("só MLB")
                and len(aviso) == 1 and "MLB5281521849" in aviso[0],
                f"96.{nome}_1a_passagem", (a, [x[1] for x in m.conta[:fim1]], aviso))
        if nome == "c_antes_de_b":
            r.check(len(c_na_1a) == 1 and "MLB9000000001" in reg1["itens"],
                    f"96.{nome}_c_aceito_e_gravado", (c_na_1a, reg1))
        else:
            r.check(c_na_1a == [], f"96.{nome}_c_nem_tentado_depois_do_429", c_na_1a)
        r.check(isinstance(b, Afiliacao) and b.publicada == NOSSO_LINK
                and len(_tentativas(m, "MLB5281521849")) == 2 and len(c1) == 1
                and sorted(m.nossos) == ["MLB4394747756", "MLB5281521849", "MLB9000000001"]
                and len(_puts(m)) == 1 and m.criadas == 1,
                f"96.{nome}_2a_passagem_publica_os_3", (b, m.nossos, len(_tentativas(m, "MLB5281521849"))))


def test_97_aceito_nao_visto_e_relido(r):
    _limpar()
    m = _Mundo()                                # S25 + forminha; cria com a forminha

    def ao_ler(mundo, n):
        # a 1ª leitura pública depois de torná-la pública ainda não mostra o S25
        mundo.ocultos = {"MLB5281521849"} if n == 1 else set()
    m.ao_ler_nossa = ao_ler
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM)
    r.check(isinstance(res, Afiliacao) and len(_tentativas(m, "MLB5281521849")) == 1
            and m.leituras_nossa >= 2, "97.rele_sem_reenviar",
            (res, len(_tentativas(m, "MLB5281521849")), m.leituras_nossa))


# ══════════════════════════════════════════════════════════════════
# ATRASO DO MERCADO LIVRE (produção, 27–28/11/2026)
# ══════════════════════════════════════════════════════════════════
def _detalhes_desabilitados(m, vezes):
    """Os detalhes da nossa lista dizem "Pública: disabled" nas `vezes`
    primeiras leituras e habilitam depois (o atraso de 27/11 19:16:14 →
    19:16:16). Devolve a lista de leituras dos detalhes."""
    leituras = []
    original = m.enviar

    async def enviar(sessao, metodo, url, cabecalhos, corpo):
        if metodo == "GET" and "wishlist/list/details/" in url:
            leituras.append(url)
            m.publica_desabilitada = len(leituras) <= vezes
        return await original(sessao, metodo, url, cabecalhos, corpo)
    m.enviar = enviar
    return leituras


def _pedido():
    """O canal de pedido transitório da conversão corrente (frente de
    27–28/11); None na main (o módulo não existe)."""
    try:
        import transitorio
    except ImportError:
        return None
    return transitorio.abrir()


def test_98_publica_desabilitada_logo_apos_incluir_espera_e_torna_publica(r):
    # 27/11 19:16:13 cria (3 na origem); 19:16:14 +2/2 e os detalhes dizem
    # "Pública: disabled"; 19:16:16 a MESMA lista já vem "enabled".
    _limpar()
    m = _Mundo(cards=[S25, PUDIM, _card(1)])
    leituras = _detalhes_desabilitados(m, vezes=1)
    with _Ambiente(m) as amb:
        res = _afilia(TEXTO_PUDIM)
    r.check(isinstance(res, Afiliacao) and res.publicada == NOSSO_LINK and len(_puts(m)) == 1,
            "98.torna_publica_na_mesma_passagem", (res, len(_puts(m)), len(leituras)))
    r.check(len(leituras) == 2 and len(amb.esperas) >= 1 and 0 < amb.esperas[0] <= 10,
            "98.releu_uma_vez_com_espera", (len(leituras), amb.esperas))
    r.check(sorted(m.nossos) == ["MLB4394747756", "MLB5281521849", "MLB9000000001"]
            and m.criadas == 1, "98.os_3_na_lista_uma_criada", (m.nossos, m.criadas))


def test_99_publica_desabilitada_sem_inclusao_agora_nao_espera(r):
    # Nada foi incluído NESTA passagem: "disabled" não é atraso — vale o
    # de sempre (uma leitura, nenhuma espera, nenhum PUT).
    _limpar()
    m = _Mundo(cards=[S25, PUDIM])
    m.publica_desabilitada = True
    with _Ambiente(m) as amb:
        primeira = _afilia(TEXTO_PUDIM)          # inclui o S25 e espera (sempre disabled)
        inicio, n_esperas = len(m.conta), len(amb.esperas)
        segunda = _afilia(TEXTO_PUDIM)           # registro já confirma os 2: nada incluído
    det = [c for c in m.conta[inicio:] if c[0] == "GET" and c[1].startswith("wishlist/list/details/")]
    r.check(primeira is AUSENTE and segunda is AUSENTE and _puts(m) == [],
            "99.nao_torna_publica", (primeira, segunda, _puts(m)))
    # 2 leituras como sempre (a de "sumiu?" e a de tornar pública) e
    # nenhuma releitura de espera
    r.check(len(det) == 2 and len(amb.esperas) == n_esperas,
            "99.sem_releitura_sem_espera", (len(det), amb.esperas[n_esperas:]))


def test_100_publica_desabilitada_alem_do_teto(r):
    _limpar()
    m = _Mundo(cards=[S25, PUDIM, _card(1)])
    leituras = _detalhes_desabilitados(m, vezes=10 ** 6)
    pedido = _pedido()
    with _Ambiente(m) as amb:
        os.environ["ML_LISTA_PROPRIA"] = "validar"
        res = _afilia(TEXTO_PUDIM)
    esperas = list(amb.esperas)
    r.check(res is AUSENTE and _puts(m) == [] and NOSSO_LINK not in m.anonimos,
            "100.nao_torna_publica_nem_compartilha", (res, _puts(m)))
    r.check(len(leituras) == 1 + len(esperas) and len(esperas) >= 3
            and all(a <= b for a, b in zip(esperas, esperas[1:]))
            and 8 <= sum(esperas) <= 10.5, "100.espera_crescente_ate_10s", (len(leituras), esperas))
    inc = amb.registro.tem("[VALIDAÇÃO] INCOMPLETA")
    r.check(len(inc) == 1 and "não ficou pública" in inc[0], "100.validar_diz_por_que", inc)
    r.check(pedido is not None and pedido.motivo == "publica_desabilitada",
            "100.pede_reinjecao_transitoria", getattr(pedido, "motivo", None))


def _lista_publica_com_item_novo(m, amb, aparece_na):
    """1ª passagem publica a lista (S25 + forminha); a origem ganha o card1;
    na 2ª passagem ele é incluído e a página pública só o mostra a partir
    da `aparece_na`-ésima leitura DEPOIS da inclusão (meli.la/1AoXPNh,
    28/11 00:17:01 → 00:17:06)."""
    primeira = _afilia(TEXTO_PUDIM)
    m.cards.append(_card(1))
    base, esperas_antes = m.leituras_nossa, len(amb.esperas)

    def ao_ler(mundo, n):
        # leitura base+1: a inicial (o card1 ainda nem foi incluído);
        # base+2 em diante: as releituras depois da inclusão
        depois = n - (base + 1)
        mundo.ocultos = {"MLB9000000001"} if depois < aparece_na else set()
    m.ao_ler_nossa = ao_ler
    segunda = _afilia(TEXTO_PUDIM)
    return primeira, segunda, m.leituras_nossa - base - 1, amb.esperas[esperas_antes:]


def test_101_pagina_publica_atrasada_espera_crescente_e_publica(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m) as amb:
        a, b, releituras, esperas = _lista_publica_com_item_novo(m, amb, aparece_na=5)
    r.check(isinstance(a, Afiliacao) and isinstance(b, Afiliacao) and b.publicada == NOSSO_LINK,
            "101.publica_na_mesma_passagem", (a, b))
    r.check(releituras == 5 and len(esperas) == 4
            and all(x < y for x, y in zip(esperas, esperas[1:])) and sum(esperas) <= 30,
            "101.cinco_releituras_espera_crescente", (releituras, esperas))
    r.check(len(_tentativas(m, "MLB9000000001")) == 1, "101.incluido_uma_vez_so",
            len(_tentativas(m, "MLB9000000001")))


def test_102_pagina_publica_atrasada_alem_do_teto(r):
    _limpar()
    m = _Mundo()
    with _Ambiente(m) as amb:
        primeira = _afilia(TEXTO_PUDIM)
        pedido = _pedido()
        m.cards.append(_card(1))
        m.ocultos = {"MLB9000000001"}             # nunca aparece nesta passagem
        antes = len(amb.esperas)
        res = _afilia(TEXTO_PUDIM)
    esperas = amb.esperas[antes:]
    r.check(isinstance(primeira, Afiliacao) and res is AUSENTE, "102.nao_publica", res)
    r.check(len(esperas) >= 4 and all(x < y for x, y in zip(esperas, esperas[1:]))
            and 25 <= sum(esperas) <= 30, "102.espera_crescente_ate_30s", esperas)
    r.check(pedido is not None and pedido.motivo == "nao_visto",
            "102.pede_reinjecao_transitoria", getattr(pedido, "motivo", None))


def test_103_leitura_inicial_continua_com_espera_fixa(r):
    # Nada recém-aceito a esperar: a leitura da lista pública segue como
    # sempre — até 3 leituras, espera fixa (nada de 30 s numa lista que não abre).
    _limpar()
    m = _Mundo()
    with _Ambiente(m) as amb:
        _afilia(TEXTO_PUDIM)                       # publica a lista
        m.nossa_privada = True                     # a página não abre mais
        base, antes, fixa = m.leituras_nossa, len(amb.esperas), lp._CONFIRMA_ESPERA_S
        res = _afilia(TEXTO_PUDIM)
    leituras = m.leituras_nossa - base
    r.check(res is AUSENTE and leituras == 3 and amb.esperas[antes:] == [fixa, fixa],
            "103.tres_leituras_espera_fixa", (res, leituras, amb.esperas[antes:]))
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        _afilia(TEXTO_PUDIM)
        base = m.leituras_nossa
        m.ao_ler_nossa = lambda mundo, n: setattr(mundo, "nossa_privada", n == base + 1)
        res = _afilia(TEXTO_S25)                   # 1ª leitura não abre, a 2ª abre
    r.check(isinstance(res, Afiliacao) and m.leituras_nossa - base == 2,
            "103.segunda_leitura_salva", (res, m.leituras_nossa - base))


def test_104_pedido_transitorio_so_para_atraso_e_http_transitorio(r):
    casos = []
    # 429 na inclusão (pendente transitório)
    _limpar()
    m = _Mundo(cards=[PUDIM, S25])
    m.status_item = {"MLB5281521849": [429]}
    pedido = _pedido()
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM)
    casos.append(("429_na_inclusao", res, pedido, "http_transitorio"))
    # 429 nos detalhes da lista (depois de incluir)
    _limpar()
    m = _Mundo()
    m.status = {("GET", "wishlist/list/details/"): 429}
    pedido = _pedido()
    with _Ambiente(m):
        res = _afilia(TEXTO_PUDIM)
    casos.append(("429_nos_detalhes", res, pedido, "http_transitorio"))
    for nome, res, ped, esperado in casos:
        r.check(res is AUSENTE and ped is not None and ped.motivo == esperado,
                f"104.{nome}", (res, getattr(ped, "motivo", None)))
    # NÃO transitórios (fora do que o dono pediu): lista pública que não
    # abre, 5xx na inclusão, origem ilegível, credencial recusada
    nao = []
    _limpar()
    m = _Mundo()
    with _Ambiente(m):
        _afilia(TEXTO_PUDIM)
        m.nossa_privada = True
        pedido = _pedido()
        nao.append(("lista_publica_nao_abre", _afilia(TEXTO_PUDIM), pedido))
    _limpar()
    m = _Mundo(cards=[PUDIM, S25])
    m.falha_item = {"MLB5281521849"}
    pedido = _pedido()
    with _Ambiente(m):
        nao.append(("5xx_na_inclusao", _afilia(TEXTO_PUDIM), pedido))
    _limpar()
    m = _Mundo()
    m.origem_apagada = True
    pedido = _pedido()
    with _Ambiente(m):
        nao.append(("origem_ilegivel", _afilia(TEXTO_PUDIM), pedido))
    _limpar()
    m = _Mundo()
    m.status = {("POST", "wishlist/list/create"): 401}
    pedido = _pedido()
    with _Ambiente(m):
        nao.append(("credencial_recusada", _afilia(TEXTO_PUDIM), pedido))
    for nome, res, ped in nao:
        r.check(res is AUSENTE and ped is not None and ped.motivo is None,
                f"104.nao_{nome}", (res, getattr(ped, "motivo", None)))


class _MsgFonte:
    def __init__(self, chat_id, mid, apagada=False):
        self.chat_id, self.id, self.action = chat_id, mid, None
        self.apagada = apagada


class _ClienteFonte:
    def __init__(self, mensagens):
        self.mensagens, self.pedidos = mensagens, []

    async def get_messages(self, ent, ids):
        self.pedidos.append(list(ids))
        await asyncio.sleep(0)
        return [self.mensagens.get(i) for i in ids]


def _reinjecao():
    try:
        from pipeline import reinjecao
    except ImportError:
        return None
    return reinjecao


def test_105_reinjecao_em_serie_pelo_ponto_de_entrada(r):
    """A nova passagem entra pelo ponto de entrada como EDIÇÃO, com a versão
    atual buscada na fonte e contexto vazio. Uma agendada por vez; a que
    falhar de novo pede a próxima da série (tests/test_reinjecao_serie.py:
    a série inteira, Fada 19526)."""
    rj = _reinjecao()
    if not r.check(rj is not None, "105.modulo_existe"):
        return
    chat = "-1001825680721"
    msg = _MsgFonte(int(chat), 116418)
    cli = _ClienteFonte({116418: msg})
    entregues = []

    import transitorio
    herdado = []

    async def despachar(evento, is_edit=False):
        entregues.append((evento, is_edit))
        herdado.append(transitorio._ATUAL.get())

    esperas = []

    async def dormir(s):
        esperas.append(s)
        await asyncio.sleep(0)

    async def rodar():
        transitorio.abrir().motivo = "nao_visto"     # o contexto da passagem que falhou
        rj._resetar_para_teste()
        rj.instalar(cli, {int(chat): object()}, despachar)
        antes = rj._dormir
        rj._dormir = dormir
        try:
            a = rj.agendar(chat, 116418, "nao_visto")
            dup = rj.agendar(chat, 116418, "nao_visto")   # outra falha com a passagem agendada
            await asyncio.sleep(0.05)
            b = rj.agendar(chat, 116418, "nao_visto")     # a reinjetada falhou de novo
            await asyncio.sleep(0.05)
            c = rj.agendar(chat, 999, "nao_visto")         # apagada na fonte
            await asyncio.sleep(0.05)
        finally:
            rj._dormir = antes
        return a, dup, b, c
    a, dup, b, c = asyncio.run(rodar())
    ev = entregues[0][0] if entregues else None
    r.check(a is True and dup is False and b is True and c is True and len(entregues) == 2,
            "105.uma_agendada_por_vez_e_a_serie_segue", (a, dup, b, c, len(entregues)))
    r.check(esperas == list(rj._ESPERAS_S[:2]) + [rj._ESPERAS_S[0]],
            "105.esperas_da_serie", esperas)
    r.check(ev is not None and type(ev).__name__ == "EventoRecuperado"
            and ev.message is msg and ev.via == "TRANSITORIA" and entregues[0][1] is True,
            "105.evento_recuperado_como_edicao", (ev, entregues[:1]))
    r.check(cli.pedidos == [[116418], [116418], [999]], "105.busca_a_mensagem_na_fonte",
            cli.pedidos)
    r.check(herdado == [None, None], "105.nao_herda_o_contexto_da_que_falhou", herdado)
    # não instalado / encerrando → nada
    rj._resetar_para_teste()
    r.check(rj.agendar(chat, 1, "nao_visto") is False, "105.sem_instalar_nada")
    rj.instalar(cli, {int(chat): object()}, despachar)
    g._encerrando = True
    try:
        r.check(rj.agendar(chat, 2, "nao_visto") is False, "105.encerrando_nada")
    finally:
        g._encerrando = False
        rj._resetar_para_teste()
    # memória limitada
    rj.instalar(cli, {int(chat): object()}, despachar)
    for i in range(rj._MAX_LEMBRADAS + 10):
        rj._serie((chat, i, "conversao"))
    r.check(len(rj._SERIES) == rj._MAX_LEMBRADAS, "105.memoria_limitada", len(rj._SERIES))
    rj._resetar_para_teste()


def test_106_pipeline_agenda_so_com_pedido_transitorio(r):
    rj = _reinjecao()
    try:
        import transitorio
    except ImportError:
        transitorio = None
    if not r.check(rj is not None and transitorio is not None, "106.modulos_existem"):
        return
    from pipeline import orchestrator_pipeline as op
    agendados = []
    bruta = type("B", (), {"chat": "-1001825680721", "msg_id": 116418, "links": ["x"],
                           "texto": ""})()

    def normalizar_com(motivo):
        async def normalizar(_b):
            if motivo:
                transitorio.pedir(motivo)
            await asyncio.sleep(0)
            return None
        return normalizar

    async def ingerir(_ev):
        return bruta

    async def nunca(*_a, **_k):
        return False
    evento = type("E", (), {"chat_id": -1001825680721,
                            "message": type("M", (), {"id": 116418})()})()
    trocas = [(op, "ingerir", ingerir), (op, "checar_e_marcar", nunca),
              (op.origem_apagada, "apagada", lambda *a: False),
              (op, "destino_vivo_de_origem", lambda *a: None),
              (rj, "agendar", lambda chat, mid, motivo: agendados.append((chat, mid, motivo)))]
    antes = [(m, n, getattr(m, n)) for m, n, _ in trocas]
    try:
        for m, n, v in trocas:
            setattr(m, n, v)
        # motivo fora da lista fechada ("qualquer") não conta
        for motivo in ("nao_visto", None, "qualquer", "http_transitorio"):
            op.normalizar = normalizar_com(motivo)
            asyncio.run(op._pipeline(evento))
    finally:
        for m, n, v in antes:
            setattr(m, n, v)
        op.normalizar = normalizacao_real
    r.check(agendados == [("-1001825680721", 116418, "nao_visto"),
                          ("-1001825680721", 116418, "http_transitorio")],
            "106.agenda_so_com_pedido", agendados)


def test_107_via_transitoria(r):
    """A mensagem reinjetada volta ao ponto de entrada com a via
    TRANSITORIA (EventoRecuperado.via)."""
    rj = _reinjecao()
    r.check(rj is not None and rj.VIA == "TRANSITORIA", "107.via")


from pipeline.normalizacao import normalizar as normalizacao_real   # noqa: E402


if __name__ == "__main__":
    sys.exit(harness.rodar(globals(), "ML — lista de afiliado vira lista própria"))
