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
Todo o resto é recusado, mesmo que pareça bom: autopromoção do grupo vem de
jeitos demais, e uma lista aberta uma hora deixa escapar. "Esse aí
forrou... saiu primeiro aqui!" (Promotom 109960, chamando pro Fumotom) é
recusado.

Recusa explícita, mesmo com sinal: o grupo falando de si (grupo, canal,
chat, notificações, "saiu primeiro", nome de grupo...), cupom com o nome de
um grupo (pipeline.institucional.cupom_do_grupo), @ de qualquer conta, link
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

TAMANHO_MAX = 80

# Família → padrão, sobre o texto SEM acento e minúsculo.
FAMILIAS = {
    "preco": re.compile(
        r"\bprecin\w*|\bprecao+\b|\b(?:bo[mn]s?|otimos?)\s+precos?\b|"
        r"\bbarat(?:o+|a|os|as|inho|inha|issimo|issima)\b|\bde\s+graca\b"),
    "urgencia": re.compile(
        r"\bcorr+e+\b|\bcorram\b|\bvai\s+esgotar\b|\besgota\s+rapido+\b|\besgotando+\b|"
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
        r"\bdescontinho\s+bom\b"),
}

_NEGACAO = re.compile(r"\b(?:n|nao|nem|nunca)\s+(?:\w+\s+){0,2}(?:ativou|ativaram|liberou|voltou|"
                      r"baixou|esgotou|liberad[oa]|disponivel|top|bom|vale)\b")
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
    if _PALAVRAO.search(n):
        return Decisao(False, "palavrao", "", ())
    if len(limpo) > TAMANHO_MAX:
        return Decisao(False, "longo", "", ())
    if "?" in limpo:
        return Decisao(False, "pergunta", "", ())
    if _PRIMEIRA_PESSOA.search(n):
        return Decisao(False, "primeira_pessoa", "", ())
    if _NEGACAO.search(n):
        return Decisao(False, "sinal_negado", "", ())
    if _PIOROU.search(n):
        return Decisao(False, "preco_piorou", "", ())
    fams = familias_de(limpo)
    if not fams:
        return Decisao(False, "sem_sinal_objetivo", "", ())
    return Decisao(True, "", limpo, fams)


def ja_no_post(familias, texto_post: str) -> bool:
    """O destaque já está no post: TODA família do comentário já aparece
    no texto publicado ("Precinho" num post que já diz "Precinho!")."""
    if not familias:
        return False
    tem = set(familias_de(texto_post or ""))
    return all(f in tem for f in familias)


# ══════════════════════════════════════════════════════════════════
# COMENTÁRIO SOLTO — a que post ele se refere (regra fixa, sem adivinhar)
# ══════════════════════════════════════════════════════════════════
# Medido nas prévias públicas (set → nov/2026): o comentário solto sai de
# 0 a 1,1 min depois do post de que fala, ou fala do LOTE que acabou de
# sair ("Precin nos monitores" depois de 5 monitores em 3,5 min). Regra:
#   1. fala de CUPOM ou de LOJA ("Cupom R$300 OFF esgotado", "Só precin na
#      Amazon") → não sai: apontaria para o post errado;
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


class Recente(NamedTuple):
    """Uma mensagem ANTERIOR da mesma fonte (o que pipeline.comentarios
    lembra de cada fonte, em memória)."""
    msg_id: int
    ts: float
    titulo: str
    oferta: bool          # tem link de loja (não Telegram)


_FALA_DE_CUPOM_OU_LOJA = re.compile(
    r"\bcupo(?:m|ns)\b|\bcodigo\b|\bamazon\b|\bml\b|\bmeli\b|\bmercado\s*livre\b|"
    r"\bshopee\b|\bmagalu\b|\bmagazine\b|\bkabum\b|\baliexpress\b|\bpichau\b|\bterabyte\b|"
    r"\bifood\b|\bsite\s+todo\b|\btodo\s+(?:o\s+)?site\b")
# O que NÃO é nome de produto no comentário: ligação, intensidade, risada,
# tempo e as palavras de sinal (essas saem antes, pelo próprio vocabulário).
_VAZIAS = frozenset("""
a o as os um uma uns umas de da do das dos d no na nos nas em e é ta tah esta isso isto esse
essa esses essas ai aqui la ja so mt muito muita muitos muitas demais dms dmais dnv denovo novo
vdd verdade hoje agora ne pra pro para pras pros com que q mais tudo tbm tambem bem mesmo
ein hein nossa mds gente galera pessoal oh olha olhem ve vejam viu ai cara mano kk kkk hj
haha hahaha rs pq por tao bom boa bons boas preco precos valor ainda cara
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
    for rx in FAMILIAS.values():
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
    n = _sa(texto)
    if _FALA_DE_CUPOM_OU_LOJA.search(n):
        return (), "fala_de_cupom_ou_loja"
    antes = sorted((r for r in recentes if r.msg_id < msg_id and r.ts <= ts),
                   key=lambda r: r.msg_id, reverse=True)
    nomes = _nomes(texto)
    if nomes:
        alvos = []
        for r in antes:
            if ts - r.ts > JANELA_LOTE_S:
                break
            if r.oferta and not _eh_cupom(r.titulo) and set(nomes) & set(_palavras(r.titulo)):
                alvos.append(r.msg_id)
                if len(alvos) >= ALVOS_MAX:
                    break
        if alvos:
            return tuple(alvos), "lote"
        return (), "lote_sem_post"
    if antes:
        r = antes[0]
        if r.oferta and not _eh_cupom(r.titulo) and ts - r.ts <= JANELA_IMEDIATO_S:
            return (r.msg_id,), "imediato"
    return (), "imediato_sem_post"
