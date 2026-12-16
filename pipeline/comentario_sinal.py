"""Comentário da fonte → SINAL OBJETIVO de oferta, ou recusa. PURO.

Sem Telegram, sem banco, sem log: recebe texto e devolve decisão. Quem
orquestra (ler o evento, achar o post, responder) é pipeline.comentarios.

O que é "comentário" aqui: a mensagem do PRÓPRIO canal-fonte sobre um post
dele — "Precinho", "Esgotado ❌", "VOLTOU!". Vem de dois jeitos (corpus das
prévias públicas, Léo 09/11/2026: "tem hora que ele marca o produto e tem
hora que não"):
  MARCADO  responde (marca) o post: o alvo é o post respondido;
  SOLTO    mensagem sem marcar, logo depois do post ou do lote: "Precin nas
           TV's!" (promotom/113626, 2,6 min depois de duas TVs), "Ótimo
           preço!" (fadapromos/14598, 36 s depois da TV LG). O alvo sai de
           `alvo_solto` — regra fixa, sem adivinhação.
Não é a área de comentários de usuários (grupo de discussão): essa nunca é
lida.

POLÍTICA FECHADA: só passa o SINAL OBJETIVO de que a oferta está boa ou do
seu estado. Família → exemplos reais:
  destaque     TODO o vocabulário de pipeline.destaque (o mesmo da curadoria:
               "Ainda ativo!", "Menor preço", "Esgotando!", "Precin") — um
               vocabulário só, nunca dois que divergem
  preco        precinho/precin, preção, bom/ótimo preço, barato, de graça
  urgencia     corre, vai esgotar, esgota rápido, aproveita, só vai
  estoque      esgotado/esgotou, acabou, voltou/voltando, ativou/ativaram
  preco_mudou  baixou (inclui "baixou no PIX")
  cupom_bug    liberado/liberou, ainda ativo, disponível, bug, saiu 30%
  elogio       a fonte dizendo que o preço é muito bom sem a palavra "preço"
               — decisão do Léo, 09/11: "Isso tá absurdo", "Mt monitor no
               preço", "Cupom top!", "Slk", "Eita", "Raridade", "insano"
  info         informação de preço e de uso do cupom — decisão do Léo, 09/11:
               "3300 com cupom", "Custa 700 em média", "Pode usar várias
               vezes", "Desconto aparece na finalização", "Somente no app"
Todo o resto é recusado, mesmo que pareça bom: autopromoção do grupo vem de
jeitos demais, e uma lista aberta uma hora deixa escapar. "Esse aí
forrou... saiu primeiro aqui!" (Promotom 109960, chamando pro Fumotom) é
recusado.

Recusa explícita, mesmo com sinal: o grupo falando de si (grupo, canal,
chat, notificações, "saiu primeiro", nome de grupo...), cupom com o nome de
um grupo (pipeline.institucional.cupom_do_grupo), loja que NÃO converte para
o afiliado do Léo (Kabum, AliExpress, iFood...), @ de qualquer conta, link
de loja (comentário com link é OFERTA — vai pelo pipeline, nunca por aqui),
link para OUTRO post, primeira pessoa, pergunta, palavrão, sinal negado
("n ativou"), preço que piorou ("subiu", "caro") e texto longo.
"""
from __future__ import annotations

import re
import unicodedata
from typing import NamedTuple, Sequence, Tuple

from pipeline.destaque import frase_de_destaque
from pipeline.institucional import cupom_do_grupo

# Informação de uso do cupom é mais longa que um "Precinho" ("Tentem usar
# o cupom dnv, o desconto aparece na finalização…"): até 160 caracteres.
TAMANHO_MAX = 160

# Família → padrão, sobre o texto SEM acento e minúsculo.
FAMILIAS = {
    "preco": re.compile(
        r"\bprecin\w*|\bprecao+\b|\b(?:bo[mn]s?|otimos?)\s+precos?\b|"
        r"\bbarat(?:o+|a|os|as|inho|inha|issimo|issima)\b|\bde\s+graca\b"),
    "urgencia": re.compile(
        r"\bcorr+e+\b|\bcorram\b|\bvai\s+esgotar\b|\besgota\b|\besgota\s+rapido+\b|\besgotando+\b|"
        r"\baproveit(?:a+|em+|e+)\b|\bso\s+vai\b|\bnao\s+vai\s+durar\b|\bencerra\s+em\b|"
        r"\bultimos\s+minutos\b"),
    "estoque": re.compile(
        r"\besgot(?:ado+|ada+|ados|adas|ou+)\b|\bvolt(?:ou+|ando)\b|\bde\s+volta\b|"
        r"\bativ(?:ou+|aram|ad[oa]+)\b|\bacab(?:ou+|o+u+)\b(?!\s+de\b)|\bja\s+foi\b|"
        r"\bainda\s+te+m+\b"),
    "preco_mudou": re.compile(
        r"\bbaixou\b|\b(?:aumentaram|subiram|aumentou|subiu)\s+o\s+(?:limite|desconto)\b"),
    "cupom_bug": re.compile(
        r"\bliberad[oa]+s?\b|\bliberou\b|\bliberaram\b|\bainda\s+ativ[oa]\b|"
        r"\bdisponivel\b|\bbug\b|\bbugad[oa]\b|\bbugou\b|\bdesbugou\b|"
        r"\bsaiu+\s+(?:o\s+)?\d+\s*%|\bsaiu+\s+(?:o\s+|um\s+|mais\s+um\s+)?cupo"),
    # Elogio — decisão do Léo, 09/11/2026: a fonte dizendo que está muito bom
    # sem a palavra "preço" ("Isso tá absurdo", "Mt monitor no preço", "Cupom
    # top!", "Slk", "Eita", "Raridade", "Tá valendo nada", "Bom hein").
    "elogio": re.compile(
        r"\babsurd[oa]s?\b|\binsan[oa]s?\b|\bsurreal\b|\btop\b|\bslk\b|\be+i+t+(?:a+|cha+)\b|"
        r"\braridade\b|\bpechincha\b|\bno\s+preco\b|\bque\s+preco\b|\bdeu\s+a\s+louca\b|"
        r"\b(?:mt|muito)\s+bo[am]\b|\bforte\b|\bapelacao\b|"
        r"\bta\s+(?:bo[am]|legal|valendo|compensando)\b|\bbo[am]\s+(?:hein|ein|em)\b|"
        r"\bcupo(?:m|n)zao\b|\b(?:otimo|excelente)\s+cupom\b|\blimite\s+(?:bom|alto)\b|"
        r"\bdescontinho\s+bom\b|\bamassando\b|\bsurt(?:ou|ando)\b"),
    # Informação de preço e de uso do cupom — decisão do Léo, 09/11/2026:
    # "informação de preço poderia deixar passar", "pode usar várias vezes",
    # "desconto aparece na finalização" (casos reais das prévias).
    "info": re.compile(
        r"\br\$\s*\d|\b\d+(?:[.,]\d+)?\s*(?:conto|contos|reais|centavos|pila)\b|"
        r"\bcusta(?:va|ndo)?\b|\b\d{2,}\s+com\s+(?:o\s+)?cupom\b|\bsaindo\s+(?:a\s+|por\s+)?\d|"
        r"\bpode\s+(?:ser\s+)?usa(?:r|do)\s+(?:varias|mais|\+|\d|duas)|"
        r"\bda\s+(?:pra|para)\s+(?:usar|pegar)\s+(?:varias|mais|\d|duas)|\bmais\s+de\s+(?:uma|1)\s*(?:vez|x)\b|"
        r"\bdesconto\s+(?:esta\s+)?aparec|\baparece\s+na\s+finaliza|"
        r"\bsomente\s+(?:no|na|pelo|para|pra|p/)\b|\bso\s+no\s+app\b|"
        r"\bvalid[oa]\s+(?:para|pra|em|apenas|somente|so)\b|\bprimeira\s+compra\b|"
        r"\b(?:aplica|aplicando|funciona|funcionando)\s+em\b|"
        r"\b(?:pro|pra|para\s+o)\s+app\s+todo\b|\btodo\s+o\s+app\b|\btodos\s+os\s+produtos\b|"
        r"\blimitado\s+a\b|\bacima\s+de\s+r\$|\bcontas?\s+(?:selecionadas|antigas|novas)\b|"
        r"\bassinantes\b|\bnao\s+precisa\s+ser\b|\btestem+\b|"
        r"\bfiquem\s+(?:clicando|tentando)\b|\btentem\s+(?:de\s+novo|dnv|novamente)\b"),
}

_NEGACAO = re.compile(r"\b(?:n|nao|nem|nunca)\s+(?:\w+\s+){0,2}(?:ativou|ativaram|liberou|voltou|"
                      r"baixou|esgotou|liberad[oa]|disponivel|top|bom|vale)\b")
# Negação de QUALQUER sinal do vocabulário (decisão do Léo, 09/11/2026:
# "negado não libera nada"): "Não tá barato", "Não é precinho", "Nem tá
# absurdo", "Não vai esgotar tão cedo". O negador e, em até 2 palavras, o
# começo de uma frase de sinal (FAMILIAS, menos "info", ou a frase de
# destaque). No corpus (66 mil mensagens) nenhum sinal legítimo cai aqui:
# "Esse não vai durar nada", "Aproveita que não é sempre que aplica",
# "Bom preço pra quem n pegou ontem" continuam aceitos.
_NEGADOR = re.compile(r"\b(?:n|nao|nem|nunca|jamais)\b")
_NEGAVEIS = ("preco", "urgencia", "estoque", "preco_mudou", "cupom_bug", "elogio")


def _sinal_negado(n: str) -> bool:
    """`n` sem acento e minúsculo. Há negador seguido, a até 2 palavras, do
    começo de um sinal?"""
    for m in _NEGADOR.finditer(n):
        palavras = n[m.end():].split()
        for k in range(3):
            trecho = " ".join(palavras[k:k + 3])
            if not trecho:
                break
            if any(FAMILIAS[f].match(trecho) for f in _NEGAVEIS):
                return True
            frase = frase_de_destaque(trecho)
            if frase and trecho.startswith(frase):
                return True
    return False
# Preço que PIOROU: o sinal é o contrário de "está bom".
_PIOROU = re.compile(r"\b(?:subiu|aumentou)\b(?!\s+o\s+(?:limite|desconto))|\bcaros?\b|"
                     r"\bcarissim[oa]s?\b|\bpiorou\b")
# O grupo falando DE SI (nome, convite, comunidade, prioridade).
_AUTOPROMO = re.compile(
    r"\bgrupos?\b|\bcana(?:l|is)\b|\bchat\b|notifica|\bsino\b|🔔|\binscrev|\bbot\b|"
    r"\bsa(?:iu|indo|em|i)\s+(?:em\s+)?primeir|\bprimeira\s+mao\b|\bprimeiro\s+(?:aqui|grupo)\b|"
    r"\bmais\s+rapido\b|\bnoss[oa]s?\b|\bsig(?:a|am)\b|\bsegue\b|"
    r"\bentr(?:e|em|a)\s+(?:no|na|em|aqui)\b|\bcomentario|\breag|\blink\b|\bvcs\b|\bvoces\b|"
    r"\bfumo\b|promotom|fumotom|\bfada\b|fadapromo|fadadoscupo|samuel|\bnerd|convertida|"
    r"chatcupons|cupomlink|clubedotom")
_PRIMEIRA_PESSOA = re.compile(
    r"\b(?:eu|meu|minha|meus|minhas|comprei|garanti|aproveitei|peguei|acho|estou|"
    r"vou|adicionei|aviso|avisarei|consegui)\b")
_PALAVRAO = re.compile(
    r"\b(?:carai|caralh\w*|porra|merda|foda\w*|puta\w*|pqp|krl|crl|vsf|fdp|buceta)\b")
_ARROBA = re.compile(r"(?<![\w.])@\w")
_TME_POST = re.compile(r"(?:https?://)?(?:t\.me|telegram\.(?:me|dog))/(?:s/)?([A-Za-z]\w+)/(\d+)\S*",
                       re.I)
_QUALQUER_URL = re.compile(r"(?:https?://|www\.)\S+|\b(?:t\.me|telegram\.(?:me|dog))/\S+|"
                           r"\b[\w-]+\.(?:com|com\.br|br|net|ly|la|ee|to|io|me|app)(?:/\S*)?", re.I)


def _sa(texto: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFD", (texto or "").lower())
                   if unicodedata.category(c) != "Mn")


class Decisao(NamedTuple):
    aceito: bool
    motivo: str            # "" quando aceito; o motivo da recusa
    texto: str             # o texto que vai ao ar (original, sem o link do próprio post)
    familias: Tuple[str, ...]


def familias_de(texto: str) -> Tuple[str, ...]:
    n = _sa(texto)
    fams = tuple(f for f, rx in FAMILIAS.items() if rx.search(n))
    if frase_de_destaque(texto):
        fams += ("destaque",)
    return fams


def avaliar(texto: str, canal_fonte: str, alvo_msg_id: int) -> Decisao:
    """`canal_fonte`: o @ (sem @) do canal do comentário; `alvo_msg_id`: o
    post que ele responde (0 no comentário SOLTO). Link t.me para ESSE post
    sai do texto (ele só repete a marcação); para qualquer outro post, o
    comentário fala de outra coisa e é recusado."""
    original = (texto or "").strip()
    if not original:
        return Decisao(False, "vazio", "", ())
    if _ARROBA.search(original):
        return Decisao(False, "arroba", "", ())
    alvo = f"{(canal_fonte or '').lower()}/{int(alvo_msg_id)}"
    for m in _TME_POST.finditer(original):
        if f"{m.group(1).lower()}/{m.group(2)}" != alvo:
            return Decisao(False, "link_outro_post", "", ())
    limpo = _TME_POST.sub(" ", original)
    if _QUALQUER_URL.search(limpo):
        return Decisao(False, "link", "", ())
    limpo = "\n".join(" ".join(l.split()) for l in limpo.split("\n") if l.strip())
    limpo = limpo.strip().rstrip(" :-–—→>👇👉").strip()
    if not limpo:
        return Decisao(False, "vazio", "", ())
    n = _sa(limpo)
    if _AUTOPROMO.search(n) or cupom_do_grupo(limpo):
        return Decisao(False, "grupo_falando_de_si", "", ())
    if _LOJA_QUE_NAO_CONVERTE.search(n):
        return Decisao(False, "loja_que_nao_converte", "", ())
    if _PALAVRAO.search(n):
        return Decisao(False, "palavrao", "", ())
    if len(limpo) > TAMANHO_MAX:
        return Decisao(False, "longo", "", ())
    if "?" in limpo:
        return Decisao(False, "pergunta", "", ())
    if _PRIMEIRA_PESSOA.search(n):
        return Decisao(False, "primeira_pessoa", "", ())
    if _NEGACAO.search(n) or _sinal_negado(n):
        return Decisao(False, "sinal_negado", "", ())
    if _PIOROU.search(n):
        return Decisao(False, "preco_piorou", "", ())
    fams = familias_de(limpo)
    if not fams:
        return Decisao(False, "sem_sinal_objetivo", "", ())
    return Decisao(True, "", limpo, fams)


# ══════════════════════════════════════════════════════════════════
# POSITIVO — o sinal que pode SOLTAR a curadoria (pipeline.curadoria.
# liberar_por_sinal; decisão do Léo, 09/11/2026)
# ══════════════════════════════════════════════════════════════════
# A fonte diz que o preço está bom, que é urgente, que voltou ou que o cupom
# está valendo. NÃO é positivo: só informação ("Pode usar várias vezes",
# "3300 com cupom"), estado de fim ("Esgotado", "Acabou", "Já foi" — mesmo
# junto de "precinho": não se solta oferta esgotada) e tudo o que avaliar()
# recusa (autopromoção, negado, pergunta, loja que não converte…).
POSITIVAS = frozenset({"preco", "elogio", "destaque", "preco_mudou", "urgencia", "cupom_bug"})
_VOLTOU = re.compile(r"\bvolt(?:ou+|ando)\b|\bde\s+volta\b|\bativ(?:ou+|aram|ad[oa]+)\b|"
                     r"\bainda\s+te+m+\b")
_ACABOU = re.compile(r"\besgot(?:ado+|ada+|ados|adas|ou+)\b|\bacab(?:ou+|o+u+)\b(?!\s+de\b)|"
                     r"\bja\s+foi\b")


def positivo(decisao: "Decisao") -> bool:
    """O comentário ACEITO é sinal POSITIVO (pode soltar a curadoria)?"""
    if not decisao or not decisao.aceito:
        return False
    n = _sa(decisao.texto)
    if _ACABOU.search(n):
        return False
    fams = set(decisao.familias)
    return bool(fams & POSITIVAS) or ("estoque" in fams and bool(_VOLTOU.search(n)))


# "info" não é destaque: todo post tem "R$" — "Custa 700 em média" e "Pode
# usar várias vezes" nunca estão "já no post".
_NAO_E_DESTAQUE = frozenset({"info"})


def ja_no_post(familias, texto_post: str) -> bool:
    """O destaque já está no post: TODA família de destaque do comentário
    já aparece no texto publicado ("Precinho" num post que já diz
    "Precinho!"). Comentário só de informação nunca está."""
    fams = [f for f in (familias or ()) if f not in _NAO_E_DESTAQUE]
    if not fams:
        return False
    tem = set(familias_de(texto_post or ""))
    return all(f in tem for f in fams)


# ══════════════════════════════════════════════════════════════════
# COMENTÁRIO SOLTO — a que post ele se refere (regra fixa, sem adivinhar)
# ══════════════════════════════════════════════════════════════════
# Medido nas prévias públicas (set → nov/2026): o comentário solto sai de
# 0 a 1,1 min depois do post de que fala, ou fala do LOTE que acabou de
# sair ("Precin nos monitores" depois de 5 monitores em 3,5 min). Regra:
#   0. mais de LINHAS_MAX_SOLTO linhas → é post sem link, não comentário;
#   1. fala de CUPOM ("Cupom R$300 OFF esgotado") ou de loja que NÃO
#      converte ("Kabum surtou") → não sai;
#   1b. fala de LOJA que converte ("Só precin na Amazon", "Bons preços no
#      Mercado Livre!") → as ofertas DESSA loja da mesma fonte nos últimos
#      JANELA_LOTE_S, mais nova primeiro (com produto nomeado, as dele);
#   2. NOMEIA o produto ("nas TV's", "nos monitores", "Malas no precinho")
#      → os posts de oferta da MESMA fonte, nos últimos JANELA_LOTE_S, com
#      essa palavra no título (mais novo primeiro). Nenhum → não sai (não
#      cai para a regra 3: o comentário fala de outra coisa);
#   3. não nomeia nada ("Precinho!", "BUG", "Ótimo preço!") → só a
#      mensagem IMEDIATAMENTE anterior da fonte, se for oferta e tiver saído
#      até JANELA_IMEDIATO_S antes. Senão, não sai.
# Post de cupom nunca é alvo do solto (o comentário fala do produto).
JANELA_LOTE_S = 600.0
JANELA_IMEDIATO_S = 120.0
ALVOS_MAX = 5
# Comentário solto tem 1–2 linhas ("Saindo R$26 o KG, precinho" / "Esgotado").
# Mais que isso é POST (título, preço, cupom…) cujo link não está no texto
# (botão): nunca vira resposta — fumotom/40283 "Fonte Gamer Rise Mode…".
LINHAS_MAX_SOLTO = 2


class Recente(NamedTuple):
    """Uma mensagem ANTERIOR da mesma fonte (o que pipeline.comentarios
    lembra de cada fonte, em memória)."""
    msg_id: int
    ts: float
    titulo: str
    oferta: bool          # tem link de loja (não Telegram)
    loja: str = ""        # plataforma que converte (registry), "" se nenhuma/desconhecida


_FALA_DE_CUPOM = re.compile(r"\bcupo(?:m|ns)\b|\bcodigo\b")
# Loja que CONVERTE para o afiliado do Léo (o identificador de
# plataformas.registry) → como o comentário a chama. Elogio de loja ("Só
# precin na Amazon", "Bons preços no Mercado Livre!") vai para a oferta mais
# nova DESSA loja no lote — decisão do Léo, 09/11/2026.
LOJAS = {
    "amazon": re.compile(r"\bamazon\b|\bamz\b"),
    "mercadolivre": re.compile(r"\bml\b|\bmeli\b|\bmercado\s*livre\b"),
    "shopee": re.compile(r"\bshopee\b"),
    "magalu": re.compile(r"\bmagalu\b|\bmagazine(?:\s+luiza)?\b"),
    "netshoes": re.compile(r"\bnetshoes\b"),
}
# Loja que NÃO converte: o comentário fala dela → não sai nunca.
_LOJA_QUE_NAO_CONVERTE = re.compile(
    r"\bkabum\b|\baliexpress\b|\bali\s+express\b|\bpichau\b|\bterabyte\b|\bifood\b|"
    r"\bze\s+delivery\b|\bcasas\s+bahia\b|\bamericanas\b|\bsubmarino\b|\bcarrefour\b|"
    r"\bfast\s*shop\b|\bponto\s+frio\b|\btemu\b|\bshein\b|\bpicpay\b|\bpague\s+menos\b")
# O que NÃO é nome de produto no comentário: ligação, intensidade, risada,
# tempo e as palavras de sinal (essas saem antes, pelo próprio vocabulário).
_VAZIAS = frozenset("""
a o as os um uma uns umas de da do das dos d no na nos nas em e é ta tah esta isso isto esse
essa esses essas ai aqui la ja so mt muito muita muitos muitas demais dms dmais dnv denovo novo
vdd verdade hoje agora ne pra pro para pras pros com que q mais tudo tbm tambem bem mesmo
ein hein nossa mds gente galera pessoal oh olha olhem ve vejam viu ai cara mano kk kkk hj
haha hahaha rs pq por tao bom boa bons boas preco precos valor ainda cara jaja ja
""".split())
_RISO = re.compile(r"^(?:k+|(?:ha)+h?|(?:he)+|(?:rs)+|a+h+|o+h+)$")
_SINONIMO = {"televisao": "tv", "televisor": "tv", "televisoe": "tv", "tele": "tv",
             "smartphone": "celular", "note": "notebook", "laptop": "notebook",
             "refrigerador": "geladeira", "headset": "fone", "headphone": "fone"}


def _singular(w: str) -> str:
    w = w.replace("'s", "s")
    for suf, troca in (("oes", "ao"), ("aes", "ao"), ("res", "r"), ("zes", "z"), ("ses", "s"),
                       ("is", "l")):
        if w.endswith(suf) and len(w) > 4:
            return w[:-len(suf)] + troca
    return w[:-1] if w.endswith("s") and len(w) >= 3 else w


def _palavras(texto: str):
    n = re.sub(r"[’']s\b", "s", _sa(texto))
    for w in re.findall(r"[a-z0-9]+", n):
        s = _singular(w)
        yield _SINONIMO.get(s, s)


def _nomes(texto: str) -> Tuple[str, ...]:
    """As palavras de PRODUTO do comentário (sem sinal, ligação nem riso)."""
    n = _sa(texto)
    for rx in list(FAMILIAS.values()) + list(LOJAS.values()):
        n = rx.sub(" ", n)
    frase = frase_de_destaque(n)
    if frase:
        n = n.replace(frase, " ")
    return tuple(w for w in _palavras(n)
                 if w not in _VAZIAS and not _RISO.match(w) and not w.isdigit() and len(w) > 1)


def _eh_cupom(titulo: str) -> bool:
    return bool(re.match(r"\W*cupo(?:m|ns)\b", _sa(titulo)))


def alvo_solto(texto: str, msg_id: int, ts: float,
               recentes: Sequence[Recente]) -> Tuple[Tuple[int, ...], str]:
    """Os posts da fonte (msg_id, mais provável primeiro) de que o
    comentário SOLTO fala, e como achou: ((ids), "lote"|"imediato"), ou
    ((), motivo) quando não sai. `recentes`: mensagens da MESMA fonte."""
    if len([l for l in (texto or "").splitlines() if l.strip()]) > LINHAS_MAX_SOLTO:
        return (), "parece_post"
    n = _sa(texto)
    if _FALA_DE_CUPOM.search(n):
        return (), "fala_de_cupom"
    if _LOJA_QUE_NAO_CONVERTE.search(n):
        return (), "loja_que_nao_converte"
    lojas = {nome for nome, rx in LOJAS.items() if rx.search(n)}
    antes = sorted((r for r in recentes if r.msg_id < msg_id and r.ts <= ts),
                   key=lambda r: r.msg_id, reverse=True)
    nomes = _nomes(texto)
    if nomes or lojas:
        alvos = []
        for r in antes:
            if ts - r.ts > JANELA_LOTE_S:
                break
            if not r.oferta or _eh_cupom(r.titulo):
                continue
            if lojas and r.loja not in lojas:
                continue
            if nomes and not set(nomes) & set(_palavras(r.titulo)):
                continue
            alvos.append(r.msg_id)
            if len(alvos) >= ALVOS_MAX:
                break
        como = "lote" if nomes else "loja"
        if alvos:
            return tuple(alvos), como
        return (), como + "_sem_post"
    if antes:
        r = antes[0]
        if r.oferta and not _eh_cupom(r.titulo) and ts - r.ts <= JANELA_IMEDIATO_S:
            return (r.msg_id,), "imediato"
    return (), "imediato_sem_post"
