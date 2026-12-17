"""
CURADORIA — hardware só vai ao canal com o AVAL de um canal avalista.

POR QUE EXISTE (Léo, 03/11/2026): Promotom, Fumotom e Samuel Felipe
despejam hardware de PC no canal — placa de vídeo, fonte, cooler, monitor
gamer… — quase sempre em vitrine, sem preço especial (~53 posts/dia, 20% do
@fullpromotion; medido nas prévias públicas de 27/10 a 03/11). O Fada
Promoções e o Nerd Ofertas só soltam esse tipo de produto quando o preço
vale. A regra: hardware de categoria vigiada só passa quando o MESMO
produto, na MESMA loja, sai também no Fada Promoções ou no Nerd Ofertas.

═══════════════════════════════════════════════════════════════════
A REGRA
═══════════════════════════════════════════════════════════════════
  · categoria vigiada: pipeline.curadoria_categoria (notebook e PC gamer
    ficam de fora; monitor é TODO monitor de computador — decisão do Léo,
    17/12/2026);
  · vale para todo post que não é CUPOM: produto e também "evento" (a
    natureza do post sem identidade de produto — campanha, busca,
    encurtador que não abriu, produto sem código); cupom segue o fluxo de
    sempre;
  · vale para TODA fonte monitorada, menos as ISENTAS — Fada Promoções, Fada
    dos Cupons e Oferta Convertida —, sempre pelo ID REAL do chat
    (config.GRUPO_ID / CURADORIA_ISENTOS); fonte nova entra retida;
  · AVALISTAS: o Fada Promoções (fonte comum: o post dele sai normal E é
    aval — config.CURADORIA_AVALISTAS_FONTE) e o Nerd Ofertas (canal só de
    sinal, config.GRUPOS_AVAL: o bot só LÊ; nada dele entra na fila nem vai
    ao canal). O aval dos DOIS é lido do post ORIGINAL, sem afiliar
    (_observar_aval): o do Fada não depende de a afiliação do post dele dar
    certo — se ela falhar, o post do Fada pode não sair, mas o aval fica.
    Fada dos Cupons e Oferta Convertida são isentas, mas não dão aval;
  · IDENTIDADE = o conjunto de produtos da VERSÃO ATUAL da mensagem (link
    de produto, só nas lojas de identidade exata — config.
    CURADORIA_LOJAS_AVAL: ASIN da Amazon, MLB do Mercado Livre, loja+item
    da Shopee —, com a loja na chave: "amazon|B0…"). Aval de QUALQUER
    produto atual solta a mensagem inteira; produto que a edição tirou não
    conta mais; título parecido não é aval; identidade incerta não é aval;
    mensagem SEM identidade exata nunca tem aval (fica segurada);
  · janela (config.CURADORIA_JANELA_S, 300 s) pelas DATAS do Telegram, nos
    dois sentidos, contada da ENTRADA de cada produto na mensagem (a data
    da mensagem; numa edição que traz produto novo, o edit_date dela):
      aval ANTES (até 300 s)  → a versão passa direto;
      aval DEPOIS (até 300 s) → a versão fica SEGURADA e o aval a SOLTA, na
                                hora em que o aval é visto;
      fora da janela → a segurada nunca vai ao canal;
  · EDIÇÃO de mensagem JÁ PUBLICADA: preço, cupom, texto — tudo que
    mantém os produtos que o post de destino já tem (o que ele exibe e a
    família dele) — segue normal. Produto NOVO de categoria vigiada passa
    pela mesma regra; sem aval, a edição fica PENDENTE e o post continua
    com o produto aprovado; o aval aplica a edição pelo caminho normal de
    edição (o mesmo post, nunca um segundo) — também depois de a mensagem
    passar de 1 h (trava EDIT_ANTIGO), se a edição é recente e há a prova;
  · passam SEM aval (decisão do Léo, 03/11): LISTA de produtos distintos com
    preço próprio (variante de cor/tamanho/capacidade e vendedor não contam
    — curadoria_categoria.produtos_com_preco); frase de DESTAQUE no texto da
    PRÓPRIA mensagem ("Ainda ativo!", "Bom preço!" — pipeline.destaque);
    retorno de oferta ("Voltando!" — pipeline.reativacao). Quem passa por
    exceção NUNCA vira aval. Na EXCEÇÃO só a mensagem original conta;
  · SINAL DA PRÓPRIA FONTE (decisão do Léo, 09/11/2026): a fonte comenta com
    sinal POSITIVO ("Precin nos monitores", "Preção" respondendo o post —
    pipeline.comentario_sinal.positivo) sobre mensagens SEGURADAS DELA: só
    as mensagens que o comentário identificou (o post respondido; no
    comentário solto, o lote de comentario_sinal.alvo_solto), só do mesmo
    chat, e cada uma só se a data do comentário está a até 300 s da
    referência dela (datas do Telegram: o lote de 10 min não alarga a
    janela). Operação própria no banco (db_curadoria_liberar_por_sinal,
    tabela curadoria_sinal): NÃO é aval, não grava curadoria_aval, não tem
    chave e não solta outro chat nem o mesmo produto em outra mensagem. A
    soltura é a MESMA do aval (liberando → reinjeção → portão). Quem chama
    é pipeline.comentarios (liberar_por_sinal). O sinal é da MENSAGEM, não
    da chave: como a frase de destaque no próprio texto, solta também a
    segurada sem identidade exata; e a edição da segurada depois do sinal
    volta a segurar (o portão só passa a reinjeção da versão soltada);
  · SINAL QUE É AVAL (decisão do Léo, 14/12/2026): o Samuel é só imagem
    (config.FONTES_SO_IMAGEM) — a mensagem dele nunca vira post, então o
    sinal dele sozinho não soltaria nada que chegue ao canal. Para a fonte
    de config.CURADORIA_SINAL_E_AVAL, o comentário positivo é TAMBÉM aval:
    os produtos das mensagens que ele identificou vão para curadoria_aval
    com a data do COMENTÁRIO, pelo mesmo caminho do aval do Fada/Nerd, e
    soltam a segurada do mesmo produto do Promotom/Fumotom (e valem para a
    que chegar até 300 s depois). A mensagem do Samuel sem comentário NÃO é
    aval (medido 07–14/12: 215 das 309 seguradas do Promotom/Fumotom tinham
    o mesmo produto no Samuel — ser aval por mensagem desmontaria a regra);
  · SINAL DO AVALISTA (decisão do Léo, 17/12/2026): o comentário POSITIVO
    do Nerd no próprio canal — a RESPOSTA ao post dele ("precinho",
    160206 → 160205; "PREÇÃO", 160269 → 160268) ou o SOLTO logo abaixo
    ("corre", 160133, 8 s depois do post) — é aval dos produtos do post de
    que fala, com a data do comentário, pelo caminho do sinal do Samuel
    (_aval_do_sinal): solta a segurada do mesmo produto de outra fonte.
    Comentário é mensagem SEM link de oferta (com link é post, como nas
    fontes); a política é a das fontes (comentario_sinal): link, @, o grupo
    falando de si, negação, fim de estoque e texto longo são recusados.
    Os produtos vêm do banco (o post do Nerd já foi lido): sem rede. Nada do
    Nerd é publicado — o comentário só é lido (_sinal_do_avalista);
  · EDIÇÃO DE POST ANTIGO do canal de aval (mais de 24 h) não é aval: o
    Nerd reedita em lote posts de 2024/2025, e cada edição chegava como
    aval de hoje (52093, "Monitor UltraGear LG 24" a R$ 449" de 30/11/2024,
    virou aval em 16/12/2026) — _EDICAO_ANTIGA_S;
  · ORDEM DA SOLTURA: a segurada da fonte só imagem sai DEPOIS da de quem
    cria o mesmo produto, quando a lane dela terminou (_liberar_em_ordem) —
    antes, saía primeiro (ordem do banco pelo id do chat), não achava post
    e a imagem se perdia.

═══════════════════════════════════════════════════════════════════
COMO SOLTA — reinjeção no ponto de entrada (CLAUDE.md §3)
═══════════════════════════════════════════════════════════════════
O aval marca a linha da segurada como `liberando` (database_curadoria, na
mesma transação que grava o aval) e uma task própria entrega a MESMA
versão a `processar` como EventoRecuperado com via CURADORIA — mensagem
nova (nunca publicada) ou edição (alteração pendente de post publicado) —,
e o pipeline de sempre faz o resto: travas, identidade, família, decisão,
publicação. Nenhum segundo caminho de escrita no canal. VELOCIDADE: a
versão guardada na memória quando foi segurada (a última, se a fonte
editou) sai na hora, sem nova consulta ao Telegram; só depois de um
reinício ela é buscada na fonte. O portão só a deixa passar se o conjunto
dela é exatamente o que o aval soltou.

A reinjeção de mensagem NOVA tem até ~7 min: a trava de frescor (120 s) e
a idempotência em memória a barrariam; a de EDIÇÃO pendente pode chegar
quando a mensagem já passou de 1 h (trava EDIT_ANTIGO). `reinjecao()` é a
única exceção às três travas, e exige as três provas juntas: via
CURADORIA, estado `liberando` ou `reavaliando` marcado há menos de
_PRAZO_LIBERACAO_S no banco, e a VERSÃO (edit_date, ou a data da mensagem)
dentro da janela.

═══════════════════════════════════════════════════════════════════
FALHA — fechada para o hardware vigiado
═══════════════════════════════════════════════════════════════════
Banco fora ou exceção interna nunca viram autorização. A versão de
hardware vigiado de fonte retentora fica BLOQUEADA, guardada SÓ NA
MEMÓRIA (fila limitada, _MAX_PENDENTES; o aval que não pôde ser gravado
também, _MAX_AVAIS_PENDENTES); a gravação é tentada de novo em
_REPOR_PRIMEIRO_S e a cada rodada; com o banco de volta, ela volta ao
ponto de entrada com a prova `reavaliando` e o portão a avalia de novo.
RISCO DOCUMENTADO: o que está só na memória NÃO é durável — um reinício
com o banco fora o perde (fica fora do canal; nada é publicado sem aval).
Os logs dizem isso em cada caso. Outras categorias, cupom e campanha nunca
passam pelo banco no portão e não são bloqueadas. Modo SOMBRA nunca
bloqueia.

═══════════════════════════════════════════════════════════════════
ROBUSTEZ
═══════════════════════════════════════════════════════════════════
  · sem corrida: "há aval para esta versão?" (grava o conjunto atual) e
    "há segurada para este aval?" rodam cada uma numa transação;
  · edição da segurada continua segurada (a janela do produto que
    PERMANECE não recomeça); produto novo entra com o edit_date dela;
    produto que sai não conta; o que sai e VOLTA é ocorrência nova (data da
    edição que o trouxe de volta: o aval da ocorrência antiga não vale);
  · a fonte apagou a segurada: nada sai (origem_apagada + busca na fonte);
  · reinício: avais e seguradas estão no banco; a liberação interrompida é
    retomada no boot; a que parou no caminho (_PRESA_S) é entregue de novo,
    até _MAX_REENTREGAS vezes; a leitura do canal de aval recomeça da
    janela;
  · canal de aval: mensagem NOVA e EDIÇÃO chegam NA HORA pelos handlers
    (NewMessage e MessageEdited) quando a conta segue o canal; cada VERSÃO
    (id + edit_date) é lida uma vez, inteira: o produto que permanece
    conserva a data, o acrescentado (ou que volta) entra pelo edit_date;
    update atrasado de versão mais velha é ignorado; leitura que falha em
    parte não tira produto. A leitura a cada _VARREDURA_S — TODA a janela,
    do mais novo ao mais velho, no boot e em toda rodada (rajada de
    qualquer tamanho até o teto de segurança, que tem log) — é a rede de
    segurança (update perdido) e respeita FloodWait; cada rodada LÊ o aval antes de
    expirar; o aval visto com até _ATRASO_MAX_S de atraso ainda solta;
  · identificação do aval que falhou (rede, encurtador que não abriu) é
    refeita (_REPETIR_S); a busca da segurada na fonte também (_BUSCA_
    REPETIR_S); falha persistente fecha sem inventar aval;
  · post de avalista com cabeçalho ("🚨 Produtos Tech…") vale pela primeira
    linha de produto com categoria (_categoria_aval);
  · relógio local atrás do Telegram (data "no futuro") não perde aval nem
    reinjeção;
  · a versão que SEGUE sem aval (exceção, identidade publicada preservada,
    deixou de ser hardware) fecha a linha (db_curadoria_seguiu): nenhum
    aval posterior reinjeta uma versão que a fonte já trocou;
  · modo SOMBRA: só registra; DESLIGADO: nada roda.

Dependências INJETADAS em `instalar` (cliente, fontes, canais de aval,
ponto de entrada): este módulo não importa a orquestração nem o cliente.
"""
from __future__ import annotations

import asyncio
import collections
import contextlib
import contextvars
import hashlib
import re
import time
from collections import OrderedDict
from typing import Callable, Dict, Iterable, List, Optional, Tuple

import cliente_http
import config
import globals as g
from database import (db_curadoria_avaliar, db_curadoria_chaves_atuais,
                      db_curadoria_desfecho,
                      db_curadoria_em_liberacao, db_curadoria_expirar,
                      db_curadoria_liberar_por_sinal,
                      db_curadoria_reavaliar, db_curadoria_registrar_aval,
                      db_curadoria_retomar, db_curadoria_seguiu, db_exibida,
                      db_ofertas_de_post)
from database_curadoria import (AVAL, AUSENTE, EDICAO, ERRO, FALHOU, LIBERACAO,
                                LIBERADA, NOVA, OBSOLETA, SUPERADA)
from logger import _idade_seg, log_ded
from pipeline import comentario_sinal, ingestao, origem_apagada
from pipeline.completude import EventoRecuperado
from pipeline.curadoria_categoria import categoria, produtos_com_preco
from pipeline.destaque import frase_de_destaque
from pipeline.identidade import username_de
from pipeline.publicacao_estado import destino_vivo_de_origem
from pipeline.reativacao import eh_reativacao
from plataformas import registry
from plataformas.contrato import AUSENTE as SEM_ID, TipoLink
from utils.categorias_universais import classificar_universal, eh_encurtador_generico
from utils.url_resolver import desencurtar

__all__ = ["instalar", "portao", "reinjecao", "encerrar", "fontes_sem_aval", "VIA",
           "liberar_por_sinal", "fim_da_segurada", "ativa"]

ATIVO, SOMBRA, DESLIGADO = "ATIVO", "SOMBRA", "DESLIGADO"
VIA = "CURADORIA"

# ── Parâmetros ────────────────────────────────────────────────────
# Folga para VER o aval depois da data dele (fila, rede, varredura de 15 s,
# reinício curto) e ainda soltar a segurada. Não alarga a regra: o par
# continua exigindo |data do aval − entrada do produto| <= 300 s; isto só
# evita que a demora em ENXERGAR um aval válido o perca. O produto mais
# velho que se solta entrou há 300 + 120 s.
_ATRASO_MAX_S = 120.0
# Validade da prova `liberando`/`reavaliando` para a admissão: a reinjeção
# acontece em segundos depois de marcada.
_PRAZO_LIBERACAO_S = 120.0
# Leitura dos avalistas (rede de segurança do handler): a cada 15 s, em
# páginas de 20, TUDO o que está dentro da janela (_janela + _ATRASO_MAX_S)
# — do mais novo ao mais velho. _PAGINAS_MAX só é teto de segurança
# (1.000 mensagens em ~7 min: acima do que um canal consegue postar); se for
# atingido, o log diz.
_VARREDURA_S = 15.0
_LOTE = 20
_PAGINAS_MAX = 50
_VISTOS_MAX = 2000
_DRENO_S = 5.0
# LISTA: a partir de quantos produtos DISTINTOS, cada um com preço próprio,
# o post é lista (passa sem aval).
_MIN_ITENS_LISTA = 2
# Links de uma mensagem do canal de aval que valem uma identificação (a
# lista de monitores do Nerd de 01/11, id 147989, tem 12).
_MAX_LINKS_AVAL = 16
# Identificação do aval que FALHOU (rede, encurtador que não abriu): novas
# tentativas depois destes atrasos. Cabe na folga _ATRASO_MAX_S.
_REPETIR_S = (5.0, 15.0)
# Busca da segurada na fonte (só depois de reinício): novas tentativas.
_BUSCA_REPETIR_S = (1.0, 3.0)
# Reinjeção marcada e que não chegou ao portão em _PRESA_S (prova perdida
# no banco, normalização que falhou): entregue de novo, até
# _MAX_REENTREGAS vezes; depois, `falhou`.
_PRESA_S = 30.0
_MAX_REENTREGAS = 3
# Banco fora: o que fica SÓ NA MEMÓRIA (não durável) e quando tentar de novo.
_MAX_PENDENTES = 500
_MAX_AVAIS_PENDENTES = 500
_REPOR_PRIMEIRO_S = 2.0
# Exceção interna que se repete na MESMA mensagem: depois de tantas, desiste
# (a mensagem fica fora do canal; o log diz).
_MAX_FALHAS = 5
# EDIÇÃO DE MENSAGEM ANTIGA do canal de aval não é aval. Produção, 15–17/12/
# 2026: o Nerd edita em LOTE posts de 2024 e 2025 (15 em 10 s em 15/12, às
# 12:56; ids 56154–56234 de 28/02/2025) e a edição chega como versão nova —
# o "Monitor Gamer UltraGear LG 24" a R$ 449" de 30/11/2024 (id 52093) virou
# aval em 16/12 às 20:32, e a "Fonte Gamdias 650W" de 20/07/2024 (id 44203)
# em 17/12 à 01:32, pelo edit_date. Aval é o avalista mostrando o preço
# AGORA; post de outro dia reeditado não é. 24 h preserva a edição do mesmo
# dia — o link acrescentado minutos depois (teste 58: 30 min) — e poupa a
# identificação (rede) de cada post velho da edição em lote.
_EDICAO_ANTIGA_S = 24 * 3600.0
# [Sinal do avalista] Memória curta das mensagens do canal só-sinal (Nerd),
# para o comentário SOLTO achar o post de que fala (comentario_sinal.
# alvo_solto) — o mesmo que pipeline.comentarios lembra de cada fonte.
_RECENTES_AVAL_MAX = 50
_TELEGRAM = re.compile(r"^(?:https?://)?(?:t\.me|telegram\.(?:me|dog))/|^tg://", re.I)


def _modo() -> str:
    return config.CURADORIA_MODO if config.CURADORIA_MODO in (ATIVO, SOMBRA) else DESLIGADO


def _janela() -> float:
    return float(config.CURADORIA_JANELA_S)


# "avais": canais SÓ DE SINAL (Nerd) — nunca publicam; "lidos": todo canal de
# onde o aval é LIDO sem afiliar (o Nerd e o Fada Promoções, que também é
# fonte e publica pelo caminho normal).
_estado: dict = {"cliente": None, "despachar": None, "fontes": {}, "avais": {},
                 "lidos": {}, "varredura": None, "barreira": None}
_TAREFAS: set = set()
_aberto = False
_vistos: Dict[tuple, None] = {}
_falha_varredura: Dict[int, bool] = {}
_pausa_ate: Dict[int, float] = {}
_tentativas: Dict[tuple, int] = {}
_RECENTES_AVAL: Dict[int, "OrderedDict[int, comentario_sinal.Recente]"] = {}
# @ público de cada canal resolvido no boot (fontes e avalistas), para os
# logs: o cache de identidade do pipeline só conhece o `username` principal.
_NOMES: Dict[int, str] = {}
# Diagnóstico das RELEITURAS do canal de aval: o retrato (sem conteúdo nem
# URL) da última leitura de cada mensagem — (chat, msg) -> dict.
_LEITURAS: Dict[tuple, dict] = {}
# A versão APLICADA por último de cada mensagem do canal de aval —
# (edit_date em s, assinatura do conteúdo): um update atrasado de versão
# MAIS VELHA não desfaz o conjunto da mais nova.
_ultima_versao: Dict[tuple, Tuple[int, str]] = {}
# A versão segurada, como chegou (ou na última edição): (chat, msg) ->
# (Message, instante). É o que sai na hora quando o aval chega.
_SEGURADAS: Dict[tuple, Tuple[object, float]] = {}
# Banco fora / exceção interna — SÓ NA MEMÓRIA, não durável:
#   _PENDENTES       (chat, msg) -> {is_edit, cat, ts_msg, limite}
#   _AVAIS_PENDENTES (fonte, msg) -> (chaves, cat, ts_aval, parcial)
_PENDENTES: "OrderedDict[tuple, dict]" = OrderedDict()
_AVAIS_PENDENTES: "OrderedDict[tuple, tuple]" = OrderedDict()
_reentregas: Dict[tuple, int] = {}
_falhas: Dict[tuple, int] = {}
_repor_marcado = False


class _BancoFora(Exception):
    """db_curadoria_avaliar respondeu ERRO: a versão NÃO passa."""


def nomes_publicos(entidade) -> List[str]:
    """Os @ públicos ATIVOS de uma entidade do Telegram — minúsculas, sem o
    "@" inicial, sem repetição, o principal primeiro:
      · `username` (o principal; vem VAZIO quando o canal tem vários @);
      · `usernames[*].username`, só os com active=True (o Telegram manda
        nessa lista os @ do canal com vários @; inativo não conta).
    Serve para CONFERIR o @ configurado e para os logs; a autoridade de
    papel continua sendo o ID real do chat."""
    nomes: List[str] = []

    def _add(u) -> None:
        u = (u or "").strip().lstrip("@").lower()
        if u and u not in nomes:
            nomes.append(u)
    _add(getattr(entidade, "username", None))
    for alias in getattr(entidade, "usernames", None) or ():
        if getattr(alias, "active", False):
            _add(getattr(alias, "username", None))
    return nomes


def _arroba(entidade, cid=None) -> str:
    nomes = nomes_publicos(entidade)
    return f"@{nomes[0]}" if nomes else f"(sem @ público){'' if cid is None else ' ' + str(cid)}"


def _papel(chat_id: int) -> str:
    if chat_id in config.CURADORIA_AVALISTAS_FONTE:
        return "ISENTA+AVAL"
    if chat_id in config.CURADORIA_ISENTOS:
        return "ISENTA"
    return "RETÉM"


# ─────────────────────────────────────────────────────────────────
# Instalação e encerramento — UMA vez por processo
# ─────────────────────────────────────────────────────────────────
def fontes_sem_aval(fontes: Iterable, avais: Iterable) -> list:
    """As fontes de publicação SEM nenhum canal de aval. Um canal de aval
    (Nerd Ofertas) nunca publica — nem se alguém o puser em GRUPOS_ORIGEM
    por engano: aqui ele sai da lista das fontes, antes dos handlers."""
    from telethon.utils import get_peer_id
    ids_aval = {get_peer_id(e) for e in avais}
    saida = []
    for e in fontes:
        if get_peer_id(e) in ids_aval:
            log_ded.error(f"❌ curadoria: {_arroba(e, get_peer_id(e))} é canal de AVAL e "
                          f"estava nas fontes — retirado: canal de aval nunca publica")
            continue
        saida.append(e)
    return saida


def instalar(cliente, fontes: Iterable, avais: Iterable,
             despachar: Callable,
             barreira: Optional[Callable] = None) -> Optional[asyncio.Task]:
    """Liga a curadoria (main._preparar_processo, depois dos handlers das
    fontes). `fontes` são as entidades de GRUPOS_ORIGEM, `avais` as de
    GRUPOS_AVAL, `despachar(evento, is_edit=)` o ponto de entrada.
    `barreira(chat_id)`: a barreira da lane da fonte
    (orchestrator_fila.aguardar_lane) — a soltura da fonte SÓ IMAGEM espera
    por ela a publicação de quem cria (_liberar_em_ordem). Confere
    cada ID de config.GRUPO_ID contra o @ resolvido e registra o papel de
    cada fonte. Devolve a task da varredura, ou None com o modo DESLIGADO."""
    global _aberto, _repor_marcado
    from telethon import events
    from telethon.utils import get_peer_id

    if _modo() == DESLIGADO:
        log_ded.info("🎯 curadoria DESLIGADA (config.CURADORIA_MODO)")
        return None
    fontes, avais = list(fontes), list(avais)
    _estado["cliente"], _estado["despachar"] = cliente, despachar
    _estado["barreira"] = barreira
    _estado["fontes"] = {get_peer_id(e): e for e in fontes}
    _estado["avais"] = {get_peer_id(e): e for e in avais}
    # O Fada Promoções (pelo ID real, entre as fontes resolvidas) é LIDO como
    # avalista pelo mesmo caminho do Nerd — sem afiliar: o aval dele não
    # depende de a afiliação do post dele dar certo.
    fada = [e for e in fontes if get_peer_id(e) in config.CURADORIA_AVALISTAS_FONTE]
    _estado["lidos"] = {get_peer_id(e): e for e in [*avais, *fada]}
    _vistos.clear()
    _pausa_ate.clear()
    _tentativas.clear()
    _LEITURAS.clear()
    _RECENTES_AVAL.clear()
    _NOMES.clear()
    for e in [*fontes, *avais]:
        nomes = nomes_publicos(e)
        if nomes:
            _NOMES[get_peer_id(e)] = nomes[0]
    _ultima_versao.clear()
    _SEGURADAS.clear()
    _PENDENTES.clear()
    _AVAIS_PENDENTES.clear()
    _reentregas.clear()
    _falhas.clear()
    _repor_marcado = False
    _aberto = True
    lidos_ent = list(_estado["lidos"].values())
    if lidos_ent:
        # Mensagem NOVA e EDIÇÃO dos avalistas: a edição que acrescenta (ou
        # troca) o link de produto é aval pela data dela. No Fada, estes
        # handlers só LEEM o aval; a publicação dele é a do handler de fonte.
        cliente.add_event_handler(_ao_aval, events.NewMessage(chats=lidos_ent))
        cliente.add_event_handler(_ao_aval, events.MessageEdited(chats=lidos_ent))
    # Conferência: o ID configurado é a autoridade; o @ só confirma — e o @
    # do canal pode estar em `username` OU nos `usernames` ativos.
    por_id = {get_peer_id(e): nomes_publicos(e) for e in fontes}
    for nome, cid in config.GRUPO_ID.items():
        if cid not in por_id:
            log_ded.warning(f"⚠️ curadoria: {nome} ({cid}) não está entre as fontes "
                            f"resolvidas — papel {_papel(cid)} sem efeito")
        elif nome.lstrip("@").lower() not in por_id[cid]:
            achados = ", ".join("@" + n for n in por_id[cid]) or "nenhum @ público ativo"
            log_ded.error(f"❌ curadoria: o chat {cid} configurado como @{nome} responde "
                          f"como {achados} — vale o ID")
    papeis = ", ".join(f"@{(u or [str(cid)])[0]}={cid}:{_papel(cid)}"
                       for cid, u in por_id.items())
    lidos = ", ".join(f"{_arroba(e)}={get_peer_id(e)}" for e in avais)
    resolvidos = {n for e in avais for n in nomes_publicos(e)}
    faltam = [c for c in config.GRUPOS_AVAL if c.lstrip("@").lower() not in resolvidos]
    if faltam:
        log_ded.error(f"❌ curadoria: canal de aval {['@' + c for c in faltam]} NÃO resolvido "
                      f"no boot — sem o aval dele (só o Fada Promoções solta); confira o @ "
                      f"e se a conta segue o canal")
    if not fada:
        log_ded.error(f"❌ curadoria: o Fada Promoções ({sorted(config.CURADORIA_AVALISTAS_FONTE)}) "
                      f"não está entre as fontes resolvidas — sem o aval dele")
    log_ded.info(f"🎯 curadoria {_modo()} | janela={_janela():g}s | fontes: {papeis} | "
                 f"aval só-sinal: {lidos or 'nenhum'} | aval lido sem afiliar: "
                 f"{sorted(_estado['lidos'])} | lojas: {sorted(config.CURADORIA_LOJAS_AVAL)}")
    _retomar()
    t = asyncio.get_running_loop().create_task(_varrer(), context=contextvars.Context())
    _estado["varredura"] = t
    return t


async def encerrar() -> None:
    """Shutdown (main._encerrar, depois do drain e antes do HTTP, do
    Telegram e do banco): fecha a admissão, para a varredura, dá até
    _DRENO_S às liberações em curso e cancela o resto, aguardando. A
    liberação que não terminou fica `liberando` e é retomada no boot."""
    global _aberto
    _aberto = False
    v = _estado.get("varredura")
    if v is not None and not v.done():
        v.cancel()
        await asyncio.gather(v, return_exceptions=True)
    loop = asyncio.get_running_loop()
    prazo = loop.time() + _DRENO_S
    pendentes: list = []
    while True:
        pendentes = [t for t in _TAREFAS if not t.done()]
        restante = prazo - loop.time()
        if not pendentes or restante <= 0:
            break
        await asyncio.wait(pendentes, timeout=restante)
    for t in pendentes:
        t.cancel()
    if pendentes:
        await asyncio.gather(*pendentes, return_exceptions=True)


def _agendar(coro) -> None:
    """Task própria, contexto VAZIO: vive mais que quem a pediu (a execução
    da mensagem do Fada, o handler do Nerd) e não leva a execução dele."""
    if not _aberto or g._encerrando:
        coro.close()
        return
    t = asyncio.get_running_loop().create_task(coro, context=contextvars.Context())
    _TAREFAS.add(t)
    t.add_done_callback(_TAREFAS.discard)


# ─────────────────────────────────────────────────────────────────
# Utilidades
# ─────────────────────────────────────────────────────────────────
def _nome(chat) -> str:
    u = username_de(str(chat))
    if not u:
        try:
            u = _NOMES.get(int(chat), "")
        except (TypeError, ValueError):
            u = ""
    return f"@{u}" if u else str(chat)


def _chaves(idents) -> List[str]:
    """Chave de produto no formato da identidade canônica: plataforma|id.
    Só link de PRODUTO (busca, campanha e evento não são produto)."""
    return sorted({f"{p}|{i}" for p, i, *resto in (idents or ())
                   if p and i and (not resto or resto[0] == TipoLink.PRODUTO.value)})


def _categoria_aval(texto: str) -> str:
    """Categoria vigiada no post de um AVALISTA: a do título ou, se o
    título é cabeçalho ("🚨 Produtos Tech para usar o cupom meia noite" —
    Nerd 147990), a da primeira linha de produto que tiver uma."""
    cat = categoria(texto or "")
    if cat:
        return cat
    for linha in (texto or "").splitlines():
        if linha.strip():
            cat = categoria(linha)
            if cat:
                return cat
    return ""


def _ts(data) -> float:
    try:
        return float(data.timestamp())
    except Exception:
        return time.time()


def _datas(mensagem) -> Tuple[float, float]:
    """(data original, data desta versão): a versão editada vale pelo
    edit_date — é quando o produto que ela trouxe entrou na mensagem."""
    ts_msg = _ts(getattr(mensagem, "date", None))
    editada = getattr(mensagem, "edit_date", None)
    return ts_msg, (_ts(editada) if editada else ts_msg)


def _aprovadas(dest: int) -> set:
    """Os produtos que o post de destino JÁ tem: o que ele exibe e a
    família dele (oferta_index). Falha de leitura devolve vazio — o que só
    faz a edição passar pela curadoria, nunca a libera."""
    return set(db_exibida(dest) or ()) | set(db_ofertas_de_post(dest) or ())


def _soltar_memoria(k: tuple) -> None:
    _SEGURADAS.pop(k, None)
    _PENDENTES.pop(k, None)
    _reentregas.pop(k, None)
    _falhas.pop(k, None)


def _seguiu(chat: str, msg_id: int, chaves: List[str], ts_versao: float,
            estado: str, motivo: str) -> None:
    """A versão atual seguiu sem aval: fecha a linha aberta (se houver) e
    larga a memória. Nunca bloqueia: falha do banco aqui só é registrada
    (o que está na memória sai — nenhum aval posterior reinjeta a versão
    antiga sem antes buscá-la de novo na fonte)."""
    _soltar_memoria((chat, msg_id))
    r = db_curadoria_seguiu(chat, msg_id, chaves, ts_versao, estado, time.time())
    if r:
        log_ded.info(f"🎯 [CURADORIA_{'SUPERADA' if estado == SUPERADA else 'SEGUIU'}] "
                     f"{_nome(chat)} id={msg_id} — {motivo}; a pendência desta mensagem "
                     f"foi fechada")
    elif r is None:
        log_ded.error(f"❌ curadoria: banco indisponível ao fechar a pendência de "
                      f"{_nome(chat)} id={msg_id} ({motivo})")


# ─────────────────────────────────────────────────────────────────
# PORTÃO — no pipeline, depois do enriquecimento e antes da deduplicação
# ─────────────────────────────────────────────────────────────────
def portao(norm, enr, is_edit: bool, mensagem=None, texto_original: str = "",
           via: Optional[str] = None) -> bool:
    """True: a versão segue o pipeline. False: ficou SEGURADA ou BLOQUEADA
    (o funil para aqui; o log sai daqui). `mensagem` é a
    mensagem do Telegram desta versão (datas originais e a cópia que sai na
    hora); `texto_original`, o texto da PRÓPRIA mensagem (a frase de
    destaque é procurada nele inteiro); `via`, a via do evento (CURADORIA =
    reinjeção). Nunca levanta. Nenhuma exceção vira autorização para o
    hardware de fonte retentora: ela BLOQUEIA (_falha_fechada)."""
    modo = _modo()
    if modo == DESLIGADO:
        return True
    try:
        chat_id = int(getattr(norm, "chat", ""))
        chat, msg_id = str(norm.chat), int(norm.msg_id)
    except (TypeError, ValueError, AttributeError):
        return True                 # não é mensagem de fonte numérica
    ctx: dict = {"cat": "", "is_edit": bool(is_edit), "mensagem": mensagem}
    retentora = False
    try:
        if chat_id in _estado["avais"]:
            # Canal de aval no funil (configuração errada): NUNCA publica.
            log_ded.error(f"❌ curadoria: mensagem do canal de aval {_nome(chat_id)} no "
                          f"funil de publicação — barrada")
            return False
        if chat_id in config.CURADORIA_ISENTOS:
            # Fada Promoções incluído: publica normal. O aval dele é LIDO do
            # post original, sem afiliar (_observar_aval) — não daqui.
            return True
        retentora = True
        return _portao_retentora(norm, enr, is_edit, mensagem, texto_original,
                                 via == VIA, modo, chat, msg_id, ctx)
    except Exception as e:                              # noqa: BLE001
        if not retentora:
            log_ded.error(f"❌ curadoria.portao: {type(e).__name__}: {e} — fonte isenta: "
                          f"segue", exc_info=True)
            return True
        return _falha_fechada(chat, msg_id, ctx, e, modo)


def _portao_retentora(norm, enr, is_edit: bool, mensagem, texto_original: str,
                      reinjetada: bool, modo: str, chat: str, msg_id: int,
                      ctx: dict) -> bool:
    ts_msg, ts_versao = _datas(mensagem)
    ctx.update(ts_msg=ts_msg, ts_versao=ts_versao)
    analise = getattr(norm, "texto_analise", "") or ""
    chaves = _chaves(getattr(norm, "idents", None))
    # Só o CUPOM fica fora (é outra categoria de post). Produto e "evento" —
    # a natureza do post SEM identidade de produto: link de campanha, de
    # busca, encurtador que não abriu, produto sem código — entram: hardware
    # vigiado sem identidade exata fica retido (nenhum aval o solta).
    # Natureza desconhecida também entra (fechado por padrão).
    if getattr(enr, "tipo", None) == "cupom" or not (cat := categoria(analise)):
        # Não é hardware vigiado: nunca é bloqueado. Se esta versão substitui
        # uma pendente (edição), a pendente fecha.
        if is_edit or reinjetada:
            _seguiu(chat, msg_id, chaves, ts_versao, SUPERADA,
                    "a versão atual não é hardware vigiado")
        return True
    ctx["cat"] = cat
    dest = destino_vivo_de_origem(chat, msg_id)
    tipo = EDICAO if dest else NOVA
    aprovadas: set = set()
    if dest:
        aprovadas = _aprovadas(dest)
        if chaves and set(chaves) <= aprovadas:
            # Edição que mantém os produtos que o post já tem (preço, cupom,
            # texto): segue normal.
            _seguiu(chat, msg_id, chaves, ts_versao, LIBERADA if reinjetada else SUPERADA,
                    f"edição preserva a identidade do post:{dest}")
            return True
    livre = _isencao(norm, chaves, texto_original)
    if livre:
        log_ded.info(f"🎯 [CURADORIA_LIVRE] {_nome(chat)} id={msg_id} cat={cat} "
                     f"motivo={livre} — passa sem aval (não é aval de ninguém)")
        if is_edit or reinjetada or dest:
            _seguiu(chat, msg_id, chaves, ts_versao, LIBERADA, f"exceção {livre}")
        else:
            _soltar_memoria((chat, msg_id))
        return True
    resposta, nova = db_curadoria_avaliar(chat, msg_id, tipo, chaves, cat, ts_msg, ts_versao,
                                          _janela(), _ATRASO_MAX_S, time.time(),
                                          reinjetada=reinjetada, ja_publicadas=aprovadas)
    if resposta == ERRO:
        raise _BancoFora()
    if resposta in (AVAL, LIBERACAO):
        rotulo = "LIBERADA" if resposta == LIBERACAO else "COM_AVAL"
        if tipo == EDICAO:
            rotulo = "EDICAO_" + rotulo
        log_ded.info(f"🎯 [CURADORIA_{rotulo}] {_nome(chat)} id={msg_id} cat={cat} "
                     f"produtos={chaves} — segue")
        _soltar_memoria((chat, msg_id))
        return True
    if resposta == OBSOLETA:
        log_ded.info(f"🎯 [CURADORIA_OBSOLETA] {_nome(chat)} id={msg_id} — reinjeção que "
                     f"não é mais a versão aprovada; descartada")
        log_ded.info(f"🧭 TL | id={msg_id} chat={chat} | DESCARTE | "
                     f"motivo=CURADORIA_OBSOLETA cat={cat} edit={is_edit}")
        return False
    # SEGURADA
    sem_id = "" if chaves else " (SEM identidade exata de produto: nenhum aval a solta)"
    if modo == SOMBRA:
        if nova:
            log_ded.info(f"👻 [CURADORIA_SOMBRA] {_nome(chat)} id={msg_id} cat={cat} "
                         f"produtos={chaves}{sem_id} — seguraria (sem aval); segue normal")
        return True
    if getattr(mensagem, "id", None) == msg_id:
        _SEGURADAS[(chat, msg_id)] = (mensagem, time.monotonic())
    if tipo == EDICAO:
        if nova:
            log_ded.info(f"✏️ [CURADORIA_EDICAO_PENDENTE] {_nome(chat)} id={msg_id} "
                         f"cat={cat} produtos={chaves}{sem_id} — produto NOVO sem aval: "
                         f"post:{dest} segue com o aprovado; alteração pendente até "
                         f"{_janela():g}s")
        motivo = "CURADORIA_EDICAO_PENDENTE"
    else:
        if nova:
            log_ded.info(f"🎯 [CURADORIA_RETIDA] {_nome(chat)} id={msg_id} cat={cat} "
                         f"produtos={chaves}{sem_id} — espera aval (Fada/Nerd) até "
                         f"{_janela():g}s")
        motivo = "CURADORIA_RETIDA"
    log_ded.info(f"🧭 TL | id={msg_id} chat={chat} | DESCARTE | "
                 f"motivo={motivo} cat={cat} edit={is_edit}")
    return False


def _falha_fechada(chat: str, msg_id: int, ctx: dict, erro: Exception, modo: str) -> bool:
    """Banco fora ou exceção interna numa mensagem de fonte retentora: a
    versão é BLOQUEADA (nunca autorizada) e guardada SÓ NA MEMÓRIA para
    nova tentativa. SOMBRA nunca bloqueia."""
    banco = isinstance(erro, _BancoFora)
    causa = "banco indisponível" if banco else f"falha interna {type(erro).__name__}: {erro}"
    if modo == SOMBRA:
        log_ded.error(f"👻 [CURADORIA_SOMBRA] {_nome(chat)} id={msg_id} — {causa}; "
                      f"no ATIVO ficaria bloqueada")
        return True
    k = (chat, msg_id)
    _falhas[k] = _falhas.get(k, 0) + 1
    rotulo = "CURADORIA_SEM_BANCO" if banco else "CURADORIA_FALHA_INTERNA"
    if _falhas[k] > _MAX_FALHAS:
        log_ded.error(f"❌ [{rotulo}] {_nome(chat)} id={msg_id} — {causa} pela "
                      f"{_falhas[k]}ª vez: desiste; NÃO vai ao canal", exc_info=not banco)
        _soltar_memoria(k)
    else:
        log_ded.error(f"❌ [{rotulo}] {_nome(chat)} id={msg_id} cat={ctx.get('cat') or '?'} "
                      f"— {causa}: BLOQUEADA, guardada SÓ NA MEMÓRIA (não persistida; um "
                      f"reinício agora a perde e ela não vai ao canal); nova tentativa em "
                      f"{_REPOR_PRIMEIRO_S:g}s", exc_info=not banco)
        _pendurar(k, ctx)
    log_ded.info(f"🧭 TL | id={msg_id} chat={chat} | DESCARTE | motivo={rotulo} "
                 f"edit={ctx.get('is_edit')}")
    return False


def _pendurar(k: tuple, ctx: dict) -> None:
    mensagem = ctx.get("mensagem")
    if getattr(mensagem, "id", None) == k[1]:
        _SEGURADAS[k] = (mensagem, time.monotonic())
    ts_msg = ctx.get("ts_msg") or time.time()
    ts_versao = ctx.get("ts_versao") or ts_msg
    _PENDENTES[k] = {"is_edit": bool(ctx.get("is_edit")), "cat": ctx.get("cat") or "",
                     "ts_msg": ts_msg, "limite": ts_versao + _janela() + _ATRASO_MAX_S}
    _PENDENTES.move_to_end(k)
    while len(_PENDENTES) > _MAX_PENDENTES:
        velho, _ = _PENDENTES.popitem(last=False)
        _SEGURADAS.pop(velho, None)
        log_ded.error(f"❌ [CURADORIA_PENDENTE_DESCARTADA] {_nome(velho[0])} id={velho[1]} — "
                      f"fila da memória cheia ({_MAX_PENDENTES}); NÃO vai ao canal")
    _marcar_repor()


def _marcar_repor() -> None:
    """Primeira nova tentativa de gravar o que ficou na memória, logo depois
    da falha (as seguintes vêm a cada rodada da varredura)."""
    global _repor_marcado
    if _repor_marcado or not _aberto or g._encerrando:
        return
    _repor_marcado = True
    _agendar(_repor_em(_REPOR_PRIMEIRO_S))


def _isencao(norm, chaves: List[str], texto_original: str = "") -> str:
    """Por que este post de categoria vigiada passa SEM aval (decisão do
    Léo, 03/11/2026), ou "" se não há motivo. Só a mensagem ORIGINAL conta:
    nada de comentário, resposta ou outra mensagem.
      LISTA     >= 2 produtos identificados E >= 2 produtos DISTINTOS com
                preço próprio no texto (curadoria_categoria.
                produtos_com_preco: variante de cor/tamanho/capacidade e
                outro vendedor do mesmo produto não contam);
      DESTAQUE  frase de destaque em QUALQUER ponto do texto da mensagem
                ("Ainda ativo!", "Bom preço!" — dono: pipeline.destaque);
      VOLTANDO  retorno de oferta pela MESMA detecção que a deduplicação e a
                decisão usam (pipeline.reativacao — sem regex própria).
    As exceções dispensam o AVAL (e por isso a identidade, que só serve ao
    aval): valem também para a mensagem sem identidade exata."""
    analise = getattr(norm, "texto_analise", "") or ""
    produtos = produtos_com_preco(analise)
    if len(chaves) >= _MIN_ITENS_LISTA and produtos >= _MIN_ITENS_LISTA:
        return f"LISTA({len(chaves)} identificados, {produtos} distintos com preço)"
    frase = frase_de_destaque(texto_original or analise)
    if frase:
        return f"DESTAQUE({frase})"
    if eh_reativacao(getattr(norm, "texto_limpo", "") or ""):
        return "VOLTANDO"
    return ""


def reinjecao(event) -> bool:
    """A mensagem que chega ao ponto de entrada é a REINJEÇÃO de uma
    segurada (aval) ou de uma bloqueada que volta com o banco (`reavaliando`)?
    Só com as três provas: via CURADORIA, estado `liberando`/`reavaliando`
    no banco marcado há menos de _PRAZO_LIBERACAO_S e mensagem dentro da
    janela. Síncrona, barata quando a via é outra; nunca levanta. É o que
    deixa a reinjeção passar pela trava de frescor e pela idempotência em
    memória — e nada mais passa por ela. Quem decide se a versão vai ao
    canal continua sendo o portão."""
    try:
        if getattr(event, "via", None) != VIA:
            return False
        m = event.message
        # A versão vale pela data DELA: a edição que trouxe o produto novo
        # (edit_date) abre a janela dele, mesmo que a mensagem seja antiga.
        # Idade negativa = relógio local atrás do Telegram: não é velha.
        ref = getattr(m, "edit_date", None) or m.date
        if _idade_seg(ref) > _janela() + _ATRASO_MAX_S + _PRAZO_LIBERACAO_S:
            return False
        return db_curadoria_em_liberacao(str(event.chat_id), int(m.id),
                                         time.time() - _PRAZO_LIBERACAO_S)
    except Exception:                                   # noqa: BLE001
        return False


# ─────────────────────────────────────────────────────────────────
# AVAL — lido do post ORIGINAL do Nerd e do Fada, sem afiliar
# ─────────────────────────────────────────────────────────────────
def _registrar_aval(chat: str, msg_id: int, chaves: List[str], cat: str,
                    ts_aval: float, parcial: bool = False, *,
                    soltar: bool = True) -> list:
    """Grava a versão atual da mensagem do avalista (só as lojas de
    identidade exata) e solta as seguradas com o MESMO produto na MESMA loja
    entrado até 300 s da data em que o produto entrou no avalista. `ts_aval`
    é a data DESTA versão (edit_date na edição): vale para o produto
    acrescentado ou reintroduzido; o que permanece conserva a data original
    (database_curadoria). Banco fora: o aval fica SÓ NA MEMÓRIA e é gravado
    quando o banco voltar. Devolve as seguradas que o aval marcou;
    `soltar=False`: quem chama as solta junto com as dele (liberar_por_sinal),
    numa única ordem."""
    agora = time.time()
    chaves = [c for c in chaves if c.split("|", 1)[0] in config.CURADORIA_LOJAS_AVAL]
    if not chaves:
        log_ded.info(f"🎯 [CURADORIA_AVAL_SEM_LOJA] {_nome(chat)} id={msg_id} cat={cat} — "
                     f"loja fora de {sorted(config.CURADORIA_LOJAS_AVAL)}; não é aval")
        return []
    soltas = db_curadoria_registrar_aval(
        chaves, chat, msg_id, ts_aval, _janela(),
        agora - _janela() - _ATRASO_MAX_S, agora, parcial=parcial)
    if soltas is None:
        _AVAIS_PENDENTES[(chat, msg_id)] = (chaves, cat, ts_aval, parcial)
        _AVAIS_PENDENTES.move_to_end((chat, msg_id))
        while len(_AVAIS_PENDENTES) > _MAX_AVAIS_PENDENTES:
            velho, _ = _AVAIS_PENDENTES.popitem(last=False)
            log_ded.error(f"❌ [CURADORIA_AVAL_DESCARTADO] {_nome(velho[0])} id={velho[1]} — "
                          f"fila de avais da memória cheia ({_MAX_AVAIS_PENDENTES})")
        log_ded.error(f"❌ [CURADORIA_AVAL_SEM_BANCO] {_nome(chat)} id={msg_id} "
                      f"produtos={chaves} — banco indisponível: aval guardado SÓ NA "
                      f"MEMÓRIA (um reinício agora o perde); nova tentativa em "
                      f"{_REPOR_PRIMEIRO_S:g}s")
        _marcar_repor()
        return []
    log_ded.info(f"✅ [CURADORIA_AVAL] {_nome(chat)} id={msg_id} cat={cat} "
                 f"produtos={chaves} solta={[f'{_nome(c)}/{m}' for c, m, _, _ in soltas]}")
    if soltar:
        _soltar(soltas, chat, agora)
    return soltas


def _aval_do_sinal(chat: str, msg_ids, sinal_id: int, ts_sinal: float) -> list:
    """[Sinal é aval] Fonte de config.CURADORIA_SINAL_E_AVAL (o Samuel —
    decisão do Léo, 14/12/2026): o comentário positivo dela vira AVAL dos
    produtos das mensagens que ele identificou (as chaves ATUAIS delas, já
    gravadas pelo portão quando foram seguradas), pelo MESMO caminho do aval
    do Fada/Nerd: grava em curadoria_aval com a data do COMENTÁRIO e marca
    as seguradas do mesmo produto, de qualquer fonte, entradas até a janela
    dela. Devolve as marcadas, sem soltar (liberar_por_sinal solta tudo numa
    ordem só). Sem produto identificado ou banco fora: o sinal segue só
    local, como sempre."""
    chaves = db_curadoria_chaves_atuais(chat, msg_ids)
    alvos = sorted({int(m) for m in msg_ids or () if m})
    if chaves is None:
        log_ded.error(f"❌ [CURADORIA_SINAL_SEM_BANCO] {_nome(chat)} sinal={sinal_id} "
                      f"alvos={alvos} — produtos não lidos: o sinal não vira aval")
        return []
    if not chaves:
        log_ded.info(f"🎯 [CURADORIA_SINAL_SEM_PRODUTO] {_nome(chat)} sinal={sinal_id} "
                     f"alvos={alvos} — nenhum produto identificado: o sinal não vira aval")
        return []
    log_ded.info(f"🎯 [CURADORIA_SINAL_E_AVAL] {_nome(chat)} sinal={sinal_id} alvos={alvos} "
                 f"produtos={chaves} — o sinal de preço desta fonte é aval do produto")
    return _registrar_aval(chat, int(sinal_id), chaves, "sinal", float(ts_sinal),
                           soltar=False)


def liberar_por_sinal(chat, msg_ids, sinal_id: int, ts_sinal: float) -> List[int]:
    """SINAL DA PRÓPRIA FONTE (pipeline.comentarios): o comentário positivo
    `sinal_id` do canal `chat`, de data `ts_sinal` (Telegram), solta as
    mensagens SEGURADAS desse mesmo canal entre `msg_ids` (as que o
    comentário identificou) cuja referência está a até a janela (300 s) da
    data dele. A soltura é a do aval: `liberando` no banco, reinjeção pelo
    ponto de entrada (via CURADORIA) e o portão confere a versão. Devolve os
    ids soltos DESTE canal. Curadoria desligada, fechada ou banco fora: nada
    solta (o log diz). Nunca levanta.

    [Sinal é aval] Fonte de config.CURADORIA_SINAL_E_AVAL (o Samuel): o
    sinal TAMBÉM é aval dos produtos dessas mensagens (_aval_do_sinal) e
    solta a segurada do mesmo produto de outra fonte. Tudo o que foi marcado
    sai numa ordem só (_soltar): quem cria primeiro, a fonte só imagem
    depois."""
    try:
        if _modo() == DESLIGADO or not _aberto or g._encerrando:
            return []
        chat = str(chat)
        agora = time.time()
        do_aval = (_aval_do_sinal(chat, msg_ids, sinal_id, ts_sinal)
                   if chat in config.CURADORIA_SINAL_E_AVAL else [])
        soltas = db_curadoria_liberar_por_sinal(chat, msg_ids, sinal_id, ts_sinal,
                                                _janela(), agora)
        if soltas is None:
            log_ded.error(f"❌ [CURADORIA_SINAL_SEM_BANCO] {_nome(chat)} sinal={sinal_id} "
                          f"alvos={sorted(msg_ids)} — banco indisponível: o sinal local "
                          f"não soltou nada")
            soltas = []
        elif soltas:
            log_ded.info(f"✅ [CURADORIA_SINAL_DA_FONTE] {_nome(chat)} sinal={sinal_id} "
                         f"solta={[m for _, m, _, _ in soltas]} de alvos={sorted(msg_ids)} — "
                         f"o comentário positivo da própria fonte, dentro de {_janela():g}s")
        todas = list(do_aval) + list(soltas)
        if todas:
            _soltar(todas, chat, agora)
        return [m for c, m, _, _ in todas if str(c) == chat]
    except Exception as e:                              # noqa: BLE001
        log_ded.error(f"❌ curadoria.liberar_por_sinal: {type(e).__name__}: {e}", exc_info=True)
        return []


def ativa() -> bool:
    """A curadoria SEGURA de verdade (modo ATIVO)? Em SOMBRA ela só
    registra — a linha `retida` existe, mas a mensagem segue normal;
    DESLIGADO não registra nada."""
    return _modo() == ATIVO


def fim_da_segurada(ts_ref: float) -> float:
    """Até quando uma segurada de referência `ts_ref` ainda pode ser solta:
    a janela mais a folga de VER o aval — a mesma conta do portão
    (db_curadoria_avaliar) e da expiração (_expirar). Depois disso ela não
    vai ao canal."""
    return float(ts_ref) + _janela() + _ATRASO_MAX_S


def _soltar(soltas, quem: str, agora: float) -> None:
    """Reinjeta as seguradas que um aval (ou sinal) marcou. [Fontes] A da
    fonte SÓ IMAGEM (config.FONTES_SO_IMAGEM) só age num post que JÁ existe
    — nunca cria. Solta junto com a de quem cria o mesmo produto, ela
    chegava primeiro (a ordem do banco é pelo id do chat: o Samuel antes do
    Promotom e do Fumotom), não achava post e a imagem dela se perdia
    (CRIACAO_RESERVADA). Então ela sai DEPOIS: _liberar_em_ordem."""
    if _modo() != SOMBRA:
        depois = [s for s in soltas if str(s[0]) in config.FONTES_SO_IMAGEM]
        primeiro = [s for s in soltas if str(s[0]) not in config.FONTES_SO_IMAGEM]
        if primeiro and depois:
            log_ded.info(f"🔓 [CURADORIA_ORDEM] {[f'{_nome(c)}/{m}' for c, m, _, _ in depois]} "
                         f"sai(em) depois de {[f'{_nome(c)}/{m}' for c, m, _, _ in primeiro]} — "
                         f"fonte só imagem espera o post de quem cria")
            _agendar(_liberar_em_ordem(primeiro, depois))
            return
    for c, m, cat_r, tipo in soltas:
        if _modo() == SOMBRA:
            log_ded.info(f"👻 [CURADORIA_SOMBRA] {_nome(c)} id={m} cat={cat_r} — o aval "
                         f"de {_nome(quem)} soltaria")
            db_curadoria_desfecho(c, m, LIBERADA, agora)
            continue
        _agendar(_liberar(c, m, cat_r, tipo))


async def _liberar_em_ordem(primeiro, depois) -> None:
    """[Fontes] Entrega `primeiro` (quem cria post) e, só quando o pipeline
    delas terminou, `depois` (fonte só imagem). Cada entrega entra na lane
    da fonte dela (orchestrator_fila); a barreira dessas lanes
    (_estado["barreira"], injetada no instalar) volta quando tudo o que já
    estava nelas rodou — o post existe, ou não vai existir — e então a
    imagem chega a ele. O sleep(0) deixa as tarefas recém-criadas entrarem
    na fila da lane antes da barreira. Sem barreira (teste antigo), só a
    ordem de entrega. A reentrega de presa (_reentregar_presas, 30 s) segue
    valendo: no pior caso a imagem chega como hoje, nunca em dobro (a
    segunda entrega é OBSOLETA no portão). Em sequência, nesta mesma tarefa:
    cada entrega só enfileira na lane e volta (nenhum mecanismo de
    agendamento novo — test_tarefas_de_fundo T02)."""
    for c, m, cat, tipo in primeiro:
        await _liberar(c, m, cat, tipo)
    await asyncio.sleep(0)
    barreira = _estado.get("barreira")
    if barreira is not None:
        for c in sorted({str(s[0]) for s in primeiro}):
            try:
                await barreira(int(c))
            except asyncio.CancelledError:
                raise
            except Exception as e:                      # noqa: BLE001
                log_ded.warning(f"⚠️ curadoria: barreira de {_nome(c)} "
                                f"({type(e).__name__}) — a fonte só imagem sai assim mesmo")
    for c, m, cat, tipo in depois:
        await _liberar(c, m, cat, tipo)


async def _liberar(chat: str, msg_id: int, cat: str, tipo: str = NOVA) -> None:
    """Entrega a versão segurada ao ponto de entrada (via CURADORIA): como
    mensagem NOVA (nunca publicada) ou como EDIÇÃO (alteração pendente de
    post já publicado — o caminho normal de edição atualiza o mesmo post).
    NA HORA: a versão guardada na memória (a última que a fonte mandou) sai
    sem nova consulta ao Telegram; sem ela (reinício), é buscada na fonte.
    A fonte apagou: nada sai. A cópia da memória só sai da memória quando o
    portão a aceita (uma reentrega ainda a encontra)."""
    guardada = _SEGURADAS.get((chat, msg_id))
    m = guardada[0] if guardada else None
    if origem_apagada.apagada(chat, msg_id):
        m, apagada = None, True
    else:
        apagada = False
    if m is None and not apagada:
        try:
            ent = _estado["fontes"].get(int(chat))
        except (TypeError, ValueError):
            ent = None
        if ent is None or _estado["cliente"] is None:
            log_ded.warning(f"⚠️ [CURADORIA_LIBERACAO_FALHOU] {_nome(chat)} id={msg_id} — "
                            f"fonte não monitorada")
            db_curadoria_desfecho(chat, msg_id, FALHOU, time.time())
            return
        msgs, erro = None, None
        for espera in (0.0, *_BUSCA_REPETIR_S):
            if espera:
                await asyncio.sleep(espera)
            try:
                msgs, erro = await _estado["cliente"].get_messages(ent, ids=[msg_id]), None
                break
            except asyncio.CancelledError:
                raise
            except Exception as e:                      # noqa: BLE001
                erro = e
        if erro is not None:
            log_ded.warning(f"⚠️ [CURADORIA_LIBERACAO_FALHOU] {_nome(chat)} id={msg_id} "
                            f"busca: {type(erro).__name__} "
                            f"({1 + len(_BUSCA_REPETIR_S)} tentativas)")
            db_curadoria_desfecho(chat, msg_id, FALHOU, time.time())
            return
        m = (msgs or [None])[0]
        if m is not None and getattr(m, "action", None) is not None:
            m = None
    if m is None:
        log_ded.info(f"🗑 [CURADORIA_AUSENTE] {_nome(chat)} id={msg_id} — sumiu da fonte "
                     f"antes de soltar; nada vai ao canal")
        _soltar_memoria((chat, msg_id))
        db_curadoria_desfecho(chat, msg_id, AUSENTE, time.time())
        return
    edicao = tipo == EDICAO
    log_ded.info(f"🔓 [CURADORIA_{'EDICAO_SOLTA' if edicao else 'SOLTA'}] {_nome(chat)} "
                 f"id={msg_id} cat={cat} — volta ao ponto de entrada como "
                 f"{'EDIÇÃO (o mesmo post)' if edicao else 'mensagem nova'}"
                 f"{'' if guardada else ' (buscada na fonte)'}")
    try:
        await _estado["despachar"](EventoRecuperado(m, via=VIA), is_edit=edicao)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_ded.error(f"❌ [CURADORIA_LIBERACAO_FALHOU] {_nome(chat)} id={msg_id} "
                      f"entrega: {type(e).__name__}", exc_info=True)
        db_curadoria_desfecho(chat, msg_id, FALHOU, time.time())


def _retomar() -> None:
    """Liberações interrompidas por um reinício: as ainda dentro da janela
    voltam a ser entregues (o banco renova a prova)."""
    agora = time.time()
    for chat, mid, cat, tipo in db_curadoria_retomar(
            agora - _janela() - _ATRASO_MAX_S - _PRAZO_LIBERACAO_S, agora):
        log_ded.info(f"🔁 [CURADORIA_RETOMADA] {_nome(chat)} id={mid} — liberação "
                     f"interrompida pelo reinício")
        _agendar(_liberar(chat, mid, cat, tipo))


def _reentregar_presas() -> None:
    """Reinjeções marcadas que não chegaram ao portão em _PRESA_S (a prova
    não foi lida — banco —, a normalização falhou, a fila perdeu): entregues
    de novo, até _MAX_REENTREGAS vezes. Reentrega a mais é inofensiva: a
    segunda chega ao portão como OBSOLETA ou à admissão sem prova."""
    agora = time.time()
    for chat, mid, cat, tipo in db_curadoria_retomar(
            agora - _janela() - _ATRASO_MAX_S - _PRAZO_LIBERACAO_S, agora,
            presas_desde=agora - _PRESA_S):
        k = (chat, mid)
        n = _reentregas.get(k, 0) + 1
        if n > _MAX_REENTREGAS:
            _soltar_memoria(k)
            db_curadoria_desfecho(chat, mid, FALHOU, agora)
            log_ded.warning(f"⚠️ [CURADORIA_LIBERACAO_FALHOU] {_nome(chat)} id={mid} — "
                            f"{_MAX_REENTREGAS} reentregas sem chegar ao portão")
            continue
        _reentregas[k] = n
        log_ded.info(f"🔁 [CURADORIA_REENTREGA] {_nome(chat)} id={mid} — a reinjeção não "
                     f"chegou ao portão em {_PRESA_S:g}s; entrega {n}/{_MAX_REENTREGAS}")
        _agendar(_liberar(chat, mid, cat, tipo))


async def _repor_em(atraso: float) -> None:
    global _repor_marcado
    try:
        await asyncio.sleep(atraso)
        _repor_pendentes()
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_ded.warning(f"⚠️ curadoria: repor pendentes ({type(e).__name__}: {e}) — a "
                        f"próxima rodada tenta de novo")
    finally:
        _repor_marcado = False


def _repor_pendentes() -> None:
    """Banco de volta: grava os avais que ficaram na memória e devolve ao
    ponto de entrada (prova `reavaliando`) as versões bloqueadas — o portão
    as avalia de novo. Banco ainda fora: tenta na próxima rodada. O que
    passou da janela sai da memória sem ir ao canal."""
    agora = time.time()
    for k, p in list(_PENDENTES.items()):
        if agora > p["limite"]:
            _soltar_memoria(k)
            log_ded.error(f"⌛ [CURADORIA_PENDENTE_EXPIROU] {_nome(k[0])} id={k[1]} — a "
                          f"janela fechou com ela só na memória; NÃO vai ao canal")
    for k, (chaves, cat, ts_aval, parcial) in list(_AVAIS_PENDENTES.items()):
        if ts_aval < agora - 2 * _janela() - _ATRASO_MAX_S:
            _AVAIS_PENDENTES.pop(k, None)
            continue
        soltas = db_curadoria_registrar_aval(chaves, k[0], k[1], ts_aval, _janela(),
                                             agora - _janela() - _ATRASO_MAX_S, agora,
                                             parcial=parcial)
        if soltas is None:
            return                  # banco ainda fora
        _AVAIS_PENDENTES.pop(k, None)
        log_ded.info(f"✅ [CURADORIA_AVAL_GRAVADO] {_nome(k[0])} id={k[1]} produtos={chaves} "
                     f"— estava só na memória; solta="
                     f"{[f'{_nome(c)}/{m}' for c, m, _, _ in soltas]}")
        _soltar(soltas, k[0], agora)
    for k, p in list(_PENDENTES.items()):
        tipo = EDICAO if (p["is_edit"] and destino_vivo_de_origem(k[0], k[1])) else NOVA
        ok = db_curadoria_reavaliar(k[0], k[1], tipo, p["cat"], p["ts_msg"], agora)
        if ok is None:
            return                  # banco ainda fora
        _PENDENTES.pop(k, None)
        if ok:
            log_ded.info(f"🔁 [CURADORIA_REAVALIA] {_nome(k[0])} id={k[1]} — o banco voltou; "
                         f"a versão bloqueada volta ao portão")
            _agendar(_liberar(k[0], k[1], p["cat"], tipo))
        else:
            _SEGURADAS.pop(k, None)


# ─────────────────────────────────────────────────────────────────
# CANAL DE AVAL (Nerd Ofertas) — só leitura
# ─────────────────────────────────────────────────────────────────
async def _ao_aval(event) -> None:
    """Handler NewMessage e MessageEdited dos canais de aval: o aval NA HORA
    (o Telegram só entrega o update se a conta segue o canal). Só agenda e
    volta: nada daqui entra no funil de publicação."""
    try:
        origem = "edicao" if "MessageEdited" in type(event).__qualname__ else "nova"
        _agendar(_observar_aval(int(event.chat_id), event.message, origem=origem))
    except Exception as e:                              # noqa: BLE001
        log_ded.warning(f"⚠️ curadoria: aval do handler ({type(e).__name__})")


def _versao(message) -> Tuple[int, str]:
    """A versão da mensagem: (quando, o quê).
      quando     0 na original; o edit_date (s) em cada edição — o Telegram
                 dá segundos: duas edições no MESMO segundo empatam aqui;
      o quê      assinatura DETERMINÍSTICA (sha256, igual em qualquer
                 processo) do conteúdo que o aval lê: o texto da mensagem e
                 os links dele — o que distingue as duas edições do mesmo
                 segundo e reconhece a mesma versão trazida de novo."""
    editada = getattr(message, "edit_date", None)
    texto = ingestao.texto_de(message)
    corpo = texto + "\x00" + "\x00".join(ingestao.links_de(texto))
    return (int(_ts(editada)) if editada else 0,
            hashlib.sha256(corpo.encode("utf-8", "surrogatepass")).hexdigest()[:24])


async def _observar_aval(chat_id: int, message, repeticao: bool = False,
                         autoritativa: bool = False, origem: str = "") -> None:
    """Uma VERSÃO de mensagem do canal de aval (a original ou uma edição):
    categoria vigiada + produto identificado (sem afiliar) → aval do
    conteúdo ATUAL. Cada versão é olhada uma vez (handler e varredura podem
    trazer a mesma); a edição é uma versão nova e é relida inteira — o
    produto que permanece conserva a data, o acrescentado entra pelo
    edit_date, nenhum aval anterior é duplicado (database_curadoria). Se a
    identificação FALHOU (rede, encurtador que não abriu), ela é refeita
    depois de _REPETIR_S. Nada desta mensagem entra no funil de
    publicação.

    Versão = (edit_date, assinatura do conteúdo) — _versao. Regras:
      · edit_date MAIS VELHO que o da versão aplicada: update atrasado,
        ignorado (não desfaz a mais nova);
      · a mesma versão de novo (handler repetido, varredura): ignorada;
      · edit_date IGUAL e conteúdo diferente (duas edições no mesmo
        segundo): a nova é lida. A ordem dentro do segundo não se sabe pela
        data; quem desempata é a VARREDURA (`autoritativa`: o servidor
        devolve o conteúdo ATUAL): se ela traz uma versão já vista que não
        é a aplicada, reaplica — o update atrasado do mesmo segundo se
        corrige na rodada seguinte, sem aval duplicado;
      · nova tentativa (`repeticao`) de versão que já não é a aplicada:
        ignorada."""
    if chat_id not in _estado["lidos"]:
        return
    mid = int(getattr(message, "id", 0) or 0)
    versao = _versao(message)
    chave = (chat_id, mid, *versao)
    ultima = _ultima_versao.get((chat_id, mid))
    if ultima is not None and (versao[0] < ultima[0] or (repeticao and versao != ultima)):
        log_ded.info(f"🎯 [CURADORIA_AVAL_VERSAO_VELHA] {_nome(chat_id)} id={mid} — "
                     f"versão anterior à já aplicada; ignorada")
        return
    if not repeticao:
        if chave in _vistos and not (autoritativa and ultima is not None
                                     and versao != ultima):
            return
        if chave in _vistos:
            log_ded.info(f"🎯 [CURADORIA_AVAL_REAPLICA] {_nome(chat_id)} id={mid} — a "
                         f"varredura traz como atual uma versão do mesmo segundo que não "
                         f"é a aplicada; reaplica a do servidor")
        _vistos[chave] = None
        if len(_vistos) > _VISTOS_MAX:
            for k in list(_vistos)[:_VISTOS_MAX // 2]:
                _vistos.pop(k, None)
            for k in list(_ultima_versao)[:len(_ultima_versao) // 2]:
                _ultima_versao.pop(k, None)
    _diagnosticar_leitura(chat_id, mid, message, versao, origem or
                          ("nova_tentativa" if repeticao else
                           "varredura" if autoritativa else "?"))
    _ultima_versao[(chat_id, mid)] = versao
    try:
        # A versão vale pela data DELA (a edição, pelo edit_date). Idade
        # negativa = relógio local atrás do Telegram: é recente.
        ref = getattr(message, "edit_date", None) or getattr(message, "date", None)
        if _idade_seg(ref) > _janela() + _ATRASO_MAX_S:
            return                  # aval velho não solta nada
        editada = getattr(message, "edit_date", None) is not None
        if editada and _idade_seg(getattr(message, "date", None)) > _EDICAO_ANTIGA_S:
            log_ded.info(f"🎯 [CURADORIA_AVAL_EDICAO_ANTIGA] {_nome(chat_id)} id={mid} — "
                         f"edição de mensagem de {message.date:%d/%m/%Y}: não é aval")
            return
        texto = ingestao.texto_de(message)
        so_sinal = chat_id in _estado["avais"]
        if so_sinal and not repeticao:
            _lembrar_aval(chat_id, message, texto)
        # Comentário do canal só-sinal: mensagem SEM link de oferta (como nas
        # fontes — pipeline.comentarios: com link é oferta). O positivo é
        # sinal e para aqui — "Precin nos monitores" nomeia uma categoria
        # vigiada, mas não é post. O resto segue como post.
        if (so_sinal and not editada and not repeticao
                and not _links_de_oferta(texto)
                and _sinal_do_avalista(chat_id, message)):
            return
        cat = _categoria_aval(texto)
        if not cat:
            return
        chaves, incerto = await _identificar(ingestao.links_de(texto))
        n = _tentativas.get(chave, 0)
        repete = incerto and n < len(_REPETIR_S)
        if repete:
            _tentativas[chave] = n + 1
            log_ded.info(f"🎯 [CURADORIA_AVAL_REPETE] {_nome(chat_id)} id={chave[1]} "
                         f"cat={cat} — identificação falhou{' em parte' if chaves else ''}; "
                         f"nova tentativa em {_REPETIR_S[n]:g}s")
            _agendar(_repetir_aval(chat_id, message, _REPETIR_S[n]))
        else:
            _tentativas.pop(chave, None)
        if not chaves:
            if not repete:
                log_ded.info(f"🎯 [CURADORIA_AVAL_SEM_PRODUTO] {_nome(chat_id)} "
                             f"id={chave[1]} cat={cat} — sem identidade exata de produto "
                             f"({sorted(config.CURADORIA_LOJAS_AVAL)}"
                             f"{', identificação falhou' if incerto else ''}); não é aval")
            return
        # Leitura que falhou em parte: o produto não lido não é dado como
        # removido da mensagem do avalista.
        _registrar_aval(str(chat_id), chave[1], chaves, cat, _ts(ref), parcial=incerto)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_ded.warning(f"⚠️ curadoria: aval {_nome(chat_id)} id={chave[1]} "
                        f"não lido ({type(e).__name__})")


def _retrato(message, versao: Tuple[int, str], origem: str) -> dict:
    """O que distingue duas leituras da MESMA mensagem — sem conteúdo e sem
    URL: a origem da leitura, o edit_date, a assinatura (prefixo), os
    comprimentos do texto cru e do formatado, quantos links o aval leu, o
    resumo das entidades (tipo:quantidade) e o tipo de mídia."""
    texto = ingestao.texto_de(message)
    ents = collections.Counter(type(e).__name__.replace("MessageEntity", "")
                               for e in (getattr(message, "entities", None) or ()))
    midia = getattr(message, "media", None)
    return {"origem": origem, "ed": versao[0], "sig": versao[1][:10],
            "cru": len(getattr(message, "message", None) or ""), "fmt": len(texto),
            "links": len(ingestao.links_de(texto)),
            "ent": ",".join(f"{k}:{v}" for k, v in sorted(ents.items())) or "-",
            "midia": type(midia).__name__.replace("MessageMedia", "") if midia else "-"}


def _fmt_retrato(r: dict) -> str:
    return " ".join(f"{k}={r[k]}" for k in ("origem", "ed", "sig", "cru", "fmt", "links",
                                            "ent", "midia"))


def _diagnosticar_leitura(chat_id: int, mid: int, message, versao, origem: str) -> None:
    """Diagnóstico LIMITADO das releituras do canal de aval: só quando a
    MESMA mensagem é processada de novo (outra versão, nova tentativa,
    reaplicação) sai uma linha [CURADORIA_AVAL_RELEITURA] com o retrato da
    leitura anterior e o desta — sem texto e sem URL. A versão repetida que
    a deduplicação descarta não chega aqui. Nunca interfere na leitura."""
    try:
        agora = _retrato(message, versao, origem)
        antes = _LEITURAS.get((chat_id, mid))
        _LEITURAS[(chat_id, mid)] = agora
        if len(_LEITURAS) > _VISTOS_MAX:
            for k in list(_LEITURAS)[:_VISTOS_MAX // 2]:
                _LEITURAS.pop(k, None)
        if antes is not None:
            log_ded.info(f"🔬 [CURADORIA_AVAL_RELEITURA] {_nome(chat_id)} id={mid} | antes: "
                         f"{_fmt_retrato(antes)} | agora: {_fmt_retrato(agora)}")
    except Exception as e:                              # noqa: BLE001
        log_ded.debug(f"curadoria: diagnóstico da leitura ({type(e).__name__})")


def _lembrar_aval(chat_id: int, message, texto: str) -> None:
    """[Sinal do avalista] Guarda a mensagem do canal só-sinal na memória
    curta dele — a forma de comentario_sinal.Recente, a mesma que
    pipeline.comentarios guarda das fontes. Barato e sem rede: o texto e os
    links que a leitura já tem; a loja pelo registry (puro). Nunca levanta."""
    try:
        if not (texto or "").strip():
            return
        mid = int(getattr(message, "id", 0) or 0)
        data = getattr(message, "date", None)
        ts = data.timestamp() if data is not None else time.time()
        urls = _links_de_oferta(texto)
        loja = ""
        for u in urls:
            p = registry.resolver(u)
            if p is not None:
                loja = p.identificador
                break
        titulo = next((l.strip()[:120] for l in texto.splitlines()
                       if re.search(r"[^\W\d_]", l)), "")
        fila = _RECENTES_AVAL.setdefault(chat_id, OrderedDict())
        fila[mid] = comentario_sinal.Recente(mid, ts, titulo, bool(urls), loja)
        fila.move_to_end(mid)
        while len(fila) > _RECENTES_AVAL_MAX:
            fila.popitem(last=False)
    except Exception as e:                              # noqa: BLE001
        log_ded.debug(f"curadoria: memória do canal de aval ({type(e).__name__})")


def _links_de_oferta(texto: str) -> List[str]:
    """Os links da mensagem que não são do Telegram (link de loja = oferta)."""
    return [u for u in ingestao.links_de(texto or "") if not _TELEGRAM.search(u)]


def _sinal_do_avalista(chat_id: int, message) -> bool:
    """[Sinal do avalista] (decisão do Léo, 17/12/2026) O comentário POSITIVO
    do canal só-sinal (o Nerd: "precinho", "PREÇÃO", "corre", "vai
    esgotar") é AVAL dos produtos do post de que fala — a RESPOSTA ao post
    ("puxa pro lado e marca") ou o comentário SOLTO logo abaixo dele (a
    regra fixa de comentario_sinal.alvo_solto) —, pelo caminho do sinal do
    Samuel (_aval_do_sinal): o aval entra com a data do COMENTÁRIO e solta
    a segurada do MESMO produto de outra fonte (quem criou primeiro sai
    primeiro — _soltar). Os produtos vêm do banco: o post do avalista já
    foi lido e identificado quando saiu — sem rede e sem Telegram.

    A política é a das fontes (comentario_sinal.avaliar + positivo):
    comentário com link (o site ou o grupo dele, outra oferta), com @, o
    grupo falando de si, loja que não converte, pergunta, negação, fim de
    estoque e texto longo são recusados. NADA do avalista é publicado: o
    comentário só é LIDO. Devolve True quando a mensagem é comentário
    POSITIVO (tratado aqui, com ou sem post achado); False, e a mensagem
    segue como post. Nunca levanta."""
    try:
        if _modo() == DESLIGADO or not _aberto or g._encerrando:
            return False
        mid = int(getattr(message, "id", 0) or 0)
        rt = getattr(message, "reply_to", None)
        alvo = int(getattr(rt, "reply_to_msg_id", 0) or 0) if rt is not None else 0
        peer = getattr(rt, "reply_to_peer_id", None) if rt is not None else None
        if alvo and peer is not None:
            from telethon.utils import get_peer_id
            if get_peer_id(peer) != chat_id:
                return False            # resposta a mensagem de OUTRO chat
        d = comentario_sinal.avaliar(getattr(message, "message", "") or "",
                                     _NOMES.get(chat_id, ""), alvo)
        if not comentario_sinal.positivo(d):
            if d.aceito or d.motivo != "sem_sinal_objetivo":
                log_ded.info(f"💬 [CURADORIA_SINAL_RECUSADO] {_nome(chat_id)} id={mid} "
                             f"motivo={d.motivo or 'nao_e_positivo'}")
            return False
        data = getattr(message, "date", None)
        ts = data.timestamp() if data is not None else time.time()
        if alvo:
            alvos, como = (alvo,), "marcado"
        else:
            alvos, como = comentario_sinal.alvo_solto(
                d.texto, mid, ts, list(_RECENTES_AVAL.get(chat_id, {}).values()))
            if not alvos:
                log_ded.info(f"💬 [CURADORIA_SINAL_SEM_ALVO] {_nome(chat_id)} id={mid} "
                             f"motivo={como}")
                return True
        log_ded.info(f"💬 [CURADORIA_SINAL_DO_AVALISTA] {_nome(chat_id)} id={mid} {como} "
                     f"alvos={list(alvos)} texto={d.texto!r}")
        soltas = _aval_do_sinal(str(chat_id), alvos, mid, ts)
        if soltas:
            _soltar(soltas, str(chat_id), time.time())
        return True
    except Exception as e:                              # noqa: BLE001
        log_ded.warning(f"⚠️ curadoria: sinal do avalista {_nome(chat_id)} "
                        f"({type(e).__name__})")
        return False


async def _repetir_aval(chat_id: int, message, atraso: float) -> None:
    await asyncio.sleep(atraso)
    await _observar_aval(chat_id, message, repeticao=True, origem="nova_tentativa")


def _sem_http():
    sem = config._SEM_HTTP
    return sem if sem is not None else contextlib.nullcontext()


_INCERTO = object()   # a identificação falhou (não é o mesmo que "não é produto")


async def _identificar_um(url: str, sessao):
    """Identidade de produto de UM link, SEM afiliar: expansão do encurtador
    (memo em memória do resolvedor, o mesmo do pipeline) e, na plataforma, a
    capacidade `identifica` (Mercado Livre: lê a vitrine) ou
    `extrai_identidade`. Nunca chama `afilia`, SiteStripe ou createLink;
    nunca grava o cache de links. Só produto, só loja de identidade exata.
    Devolve "loja|id", None (não é produto de loja exata) ou _INCERTO
    (encurtador que não abriu: pode ser rede — vale nova tentativa)."""
    if classificar_universal(url) in ("bloqueado", "preservar", "mundial"):
        return None
    alvo = url
    if eh_encurtador_generico(url):
        async with _sem_http():
            alvo = await desencurtar(url, sessao)
        if eh_encurtador_generico(alvo):
            return _INCERTO
    plataforma = registry.resolver(alvo)
    if plataforma is None or plataforma.identificador not in config.CURADORIA_LOJAS_AVAL:
        return None
    curto = plataforma.extrai_identidade(alvo).tipo_link == TipoLink.ENCURTADO
    if plataforma.identifica is not None:
        ident = await plataforma.identifica(alvo, sessao)
        if curto and ident.tipo_link == TipoLink.INVALIDO:
            return _INCERTO
    else:
        ident = plataforma.extrai_identidade(alvo)
        if curto:
            async with _sem_http():
                expandida = await desencurtar(alvo, sessao)
            if registry.resolver(expandida) is not plataforma:
                return None
            ident = plataforma.extrai_identidade(expandida)
            if ident.tipo_link == TipoLink.ENCURTADO:
                return _INCERTO
    if (ident is None or ident.tipo_link != TipoLink.PRODUTO
            or ident.id_produto is SEM_ID or not ident.id_produto):
        return None
    return f"{plataforma.identificador}|{ident.id_produto}"


async def _identificar(links: List[str]) -> Tuple[List[str], bool]:
    """As chaves de produto (loja|id) dos links de uma mensagem do canal de
    aval, todos ao mesmo tempo (velocidade), e se ALGUM link falhou
    (exceção ou encurtador que não abriu)."""
    links = list(dict.fromkeys(links))[:_MAX_LINKS_AVAL]
    if not links:
        return [], False
    sessao = await cliente_http._get_session()
    res = await asyncio.gather(*[_identificar_um(u, sessao) for u in links],
                               return_exceptions=True)
    incerto = any(r is _INCERTO or isinstance(r, Exception) for r in res)
    return sorted({r for r in res if isinstance(r, str)}), incerto


async def _varrer() -> None:
    """A cada _VARREDURA_S: devolve o que ficou na memória com o banco fora,
    lê os canais de aval (não depende de a conta seguir o canal nem de o
    Telegram entregar o update), reentrega as reinjeções paradas e expira
    as seguradas que passaram da janela (depois da leitura)."""
    while True:
        await asyncio.sleep(_VARREDURA_S)
        if g._encerrando or not _aberto:
            return
        try:
            _repor_pendentes()
        except Exception as e:                          # noqa: BLE001
            log_ded.warning(f"⚠️ curadoria: repor pendentes ({type(e).__name__})")
        # Primeiro LÊ o aval, depois expira: o aval desta rodada nunca
        # perde para a expiração da mesma rodada.
        for chat_id, ent in list(_estado["lidos"].items()):
            if g._encerrando or not _aberto:
                return
            await _varrer_canal(chat_id, ent)
        try:
            _reentregar_presas()
        except Exception as e:                          # noqa: BLE001
            log_ded.warning(f"⚠️ curadoria: reentregar ({type(e).__name__})")
        try:
            _expirar()
        except Exception as e:                          # noqa: BLE001
            log_ded.warning(f"⚠️ curadoria: expirar ({type(e).__name__})")


async def _varrer_canal(chat_id: int, ent) -> None:
    """Uma rodada de leitura de um avalista: TODAS as mensagens dentro da
    janela, da mais nova à mais velha, página a página, até a mais velha da
    página sair da janela — no boot e em toda rodada (rajada de qualquer
    tamanho, edição de qualquer mensagem da janela). A mesma versão não é
    relida (_observar_aval)."""
    cliente = _estado["cliente"]
    if time.monotonic() < _pausa_ate.get(chat_id, 0.0):
        return                      # FloodWait pedido pelo Telegram: respeita
    try:
        lote: list = []
        teto = None
        for _ in range(_PAGINAS_MAX):
            kw = {"limit": _LOTE}
            if teto is not None:
                kw["max_id"] = teto
            pagina = [m for m in (await cliente.get_messages(ent, **kw) or [])
                      if m is not None]
            lote += pagina
            if len(pagina) < _LOTE:
                break
            mais_velha = min(pagina, key=lambda m: m.id)
            if _idade_seg(getattr(mais_velha, "date", None)) > _janela() + _ATRASO_MAX_S:
                break                       # a janela inteira foi lida
            teto = mais_velha.id
        else:
            log_ded.error(f"❌ [CURADORIA_VARREDURA_LIMITE] {_nome(chat_id)} — mais de "
                          f"{_PAGINAS_MAX * _LOTE} mensagens na janela: a leitura parou no "
                          f"teto de segurança; as mais velhas dependem do handler")
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        espera = getattr(e, "seconds", None)
        if isinstance(espera, (int, float)) and espera > 0:
            # FloodWait acima do limite do Telethon: não pergunta de novo
            # antes do prazo (a sessão é do worker inteiro).
            _pausa_ate[chat_id] = time.monotonic() + float(espera)
        if not _falha_varredura.get(chat_id):
            log_ded.warning(f"⚠️ [CURADORIA_VARREDURA_FALHOU] {_nome(chat_id)} "
                            f"({type(e).__name__}"
                            f"{f', espera {espera}s' if espera else ''}) — segue tentando")
        _falha_varredura[chat_id] = True
        return
    if _falha_varredura.pop(chat_id, False):
        log_ded.info(f"🎯 curadoria: varredura de {_nome(chat_id)} voltou")
    for m in sorted(lote, key=lambda x: x.id):
        if getattr(m, "action", None) is None:
            # O que o servidor devolve é o conteúdo ATUAL: desempata.
            await _observar_aval(chat_id, m, autoritativa=True, origem="varredura")


def _expirar() -> None:
    agora = time.time()
    sombra = _modo() == SOMBRA
    velho = time.monotonic() - (_janela() + _ATRASO_MAX_S + _PRAZO_LIBERACAO_S + _PRESA_S
                                * _MAX_REENTREGAS)
    for k in [k for k, (_m, t) in _SEGURADAS.items() if t < velho and k not in _PENDENTES]:
        _SEGURADAS.pop(k, None)
        _reentregas.pop(k, None)
    for chat, mid, cat, tipo in db_curadoria_expirar(agora - _janela() - _ATRASO_MAX_S, agora):
        _soltar_memoria((chat, mid))
        if sombra:
            log_ded.info(f"👻 [CURADORIA_SOMBRA] {_nome(chat)} id={mid} cat={cat} — "
                         f"{_janela():g}s sem aval: no ATIVO não iria ao canal")
        elif tipo == EDICAO:
            log_ded.info(f"⌛ [CURADORIA_EDICAO_EXPIROU] {_nome(chat)} id={mid} cat={cat} — "
                         f"{_janela():g}s sem aval do Fada/Nerd: a alteração pendente não "
                         f"vai ao ar; o post segue com o produto aprovado")
        else:
            log_ded.info(f"⌛ [CURADORIA_EXPIROU] {_nome(chat)} id={mid} cat={cat} — "
                         f"{_janela():g}s sem aval do Fada/Nerd; não vai ao canal")
