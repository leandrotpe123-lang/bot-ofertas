"""
Camada — Família de ofertas.

Responsabilidade ÚNICA: dado um conjunto de ofertas, responder
  (a) qual post lógico as acolhe, e
  (b) qual passa a ser a composição da família.

A regra "a família só cresce" (união) vive aqui, uma única vez.

NÃO faz:
  - decidir publicar/editar/ignorar     (pipeline.decisao)
  - travar o post                       (pipeline.exclusao)
  - aplicar o efeito no destino         (pipeline.publicacao)
  - falar com o Telegram                (pipeline.saida)

Contrato público:
  post_da_familia(ofertas, dest_fix, destinos, titulo) -> int | None
  eh_chave_container(chave) / mesmo_titulo(a, b) / so_container(ofertas)
  mutexes_de_adocao(ofertas, destinos, container, ancora) -> list[str]  (só lock)
  link_exibido(ofertas, ancora, destinos, container) -> str  (fato exibido)
  encontro_por_destino(ofertas, ancora, texto, chat, msg_id, ...) -> int | None
  tem_destino(msg_id_dest)             -> bool
  unir(msg_id_dest, ofertas)           -> list[str]
  absorver(msg_id_dest, ofertas)       -> int
  compartilhadas(msg_id_dest, ofertas) -> list[str]
  fortes(chaves) / estrutura(chaves)   -> frozenset[str]
  relacao_composicao(candidato, alvo)  -> IGUAL|AMPLIA|REDUZ|PARCIAL|None
  plano_fusao(escrito, comp, scores)   -> Plano(fusoes, conflitos)
"""
from __future__ import annotations

import re
import time
from itertools import combinations
from urllib.parse import parse_qsl, urlencode, urlparse
from dataclasses import dataclass, field
from typing import Optional

import config
from database import (db_absorver_ofertas, db_exibida, db_get_post,
                      db_ofertas_de_post, db_origens_do_post,
                      db_overlap_posts, db_posts_vivos_com_prefixo,
                      db_textos_que_exibem)
from logger import log_out
from plataformas import registry
from pipeline import cupom_lancamento, identidade_numerica
from pipeline.assunto_oferta import leitura_completa
from pipeline.normalizacao_identidade import eh_pagina_raiz
from pipeline.resolucao_identidade import (chave_cupom_geral,
                                           eh_chave_assinatura,
                                           eh_chave_destino, eh_chave_forte,
                                           eh_chave_produto,
                                           prefixo_cupom_sem_codigo,
                                           valores_completos)
from pipeline.vida_oferta import VIDA_OFERTA_S
from utils.textos import _RE_EMJ_NORM, _RUIDO_NORM, _rm_acentos
from utils.cupom import codigos_em_posicao_de_item
from utils.urls import _netloc

__all__ = ["post_da_familia", "eh_chave_container", "mesmo_titulo",
           "so_container", "adocao_obsoleta", "mutexes_de_adocao",
           "chave_link", "eh_chave_link", "link_exibido",
           "encontro_por_destino", "encontro_numerico", "numeros_em_conflito",
           "codigos_no_texto", "encontro_por_codigo",
           "chave_codigo_no_texto", "eh_chave_codigo_no_texto",
           "unir", "absorver", "compartilhadas", "tem_destino", "fortes", "estrutura", "relacao_composicao",
           "plano_fusao", "Plano", "lancamento_cupom"]


def _escolher_post(candidatos: list) -> int:
    """Post da família: maior sobreposição; empate → desempate estável
    (maior score → ts mais recente → maior msg_id_dest). `candidatos`
    já vem ordenado por sobreposição desc de db_overlap_posts."""
    max_n = candidatos[0][1]
    empatados = [mid for mid, n in candidatos if n == max_n]
    if len(empatados) == 1:
        return empatados[0]
    def _chave(mid: int):
        p = db_get_post(mid) or {}
        return (p.get("score", 0), p.get("ts", 0.0), mid)
    return max(empatados, key=_chave)


def compartilhadas(msg_id_dest: int, ofertas: list) -> list:
    """Interseção entre as ofertas do post e as da mensagem (uso: log)."""
    return sorted(set(ofertas) & set(db_ofertas_de_post(msg_id_dest)))


def unir(msg_id_dest: int, ofertas: list) -> list:
    """UNIÃO DA FAMÍLIA — regra de negócio: as ofertas registradas passam
    a ser a UNIÃO das do post existente com as da mensagem (X + Y). Lê o
    post ANTES de remover/regravar; a família só cresce, então a união é
    sempre superconjunto do post e nada legítimo se perde. Sem isto, o
    registro gravaria só as ofertas da mensagem e descartaria as
    exclusivas do post — quebrando a conectividade e duplicando a
    família."""
    return sorted(set(db_ofertas_de_post(msg_id_dest)) | set(ofertas))

def absorver(msg_id_dest: int, ofertas: list, herdar_de_morto: bool = False) -> int:
    """APRENDIZADO DE ÂNCORA — a família passa a reconhecer estas formas
    de encontrar a mesma oferta, sem que nada do post mude.

    Complementa `unir`, que compõe a família para quem VAI REGRAVAR o
    post. Aqui não há regravação: a decisão textual foi IGNORAR e o
    texto vencedor, o score, o líder, o edit_count, a janela e a mídia
    permanecem exatamente como estavam. Descobrir uma nova forma de
    reconhecer a oferta não dá a essa mensagem o direito de substituir
    o texto vencedor.

    `herdar_de_morto`: só o encontro por destino (prova forte) herda a
    âncora cujo dono teve o ciclo encerrado (db_absorver_ofertas).

    Devolve quantas âncoras foram aprendidas (0 = nada novo).
    """
    novas = db_absorver_ofertas(msg_id_dest, ofertas, herdar_de_morto)
    if novas:
        log_out.info(
            f"🧬 [ANCORA_ABSORVIDA] post:{msg_id_dest} aprendeu {novas} "
            f"âncora(s) | candidato={sorted(ofertas)} "
            f"| familia={sorted(db_ofertas_de_post(msg_id_dest))}")
    return novas


def destinos_do_post(msg_id_dest: int) -> set:
    """Destinos declarados que o post EXIBE.

    [24423] Fato estrutural, nunca memória: oferta_index guarda também
    o que a família só APRENDEU (absorver) — serve para encontrá-la, não
    para dizer o que o post mostra. Destino só aprendido não faz o post
    "ter destino" (decisão) nem recusar outro destino (_acolhe)."""
    return {k for k in db_exibida(msg_id_dest) if eh_chave_destino(k)}


def tem_destino(msg_id_dest: int) -> bool:
    """FATO para a decisão: a família do post tem destino declarado?"""
    return bool(destinos_do_post(msg_id_dest))


def _acolhe(msg_id_dest: int, destinos: tuple) -> bool:
    """UM DESTINO NÃO ENTRA NA FAMÍLIA DE OUTRO DESTINO.

    Candidato sem destino declarado (só mecanismo: cupom, `/sec/`) é
    acolhido por qualquer família com que compartilhe âncora — é assim
    que o `/sec/` encontra a lista que traz o mesmo código.

    Candidato COM destino é acolhido por família sem destino (a lista
    encontra o `/sec/` que chegou antes) ou pela família do MESMO
    destino. Família de OUTRO destino não o acolhe, ainda que os dois
    compartilhem o código: duas campanhas diferentes com o mesmo cupom
    não colapsam.
    """
    if not destinos:
        return True
    do_post = destinos_do_post(msg_id_dest)
    return not do_post or not do_post.isdisjoint(destinos)


# ─────────────────────────────────────────────────────────────────
# CONTAINER (incidente 30/09, post 24262)
#
# Controle Xbox, Caixa AIWA e Caixa Philco vieram só com links da MESMA
# live Shopee (session 7187289): nenhum link carregava produto e as
# três mensagens ganharam a mesma âncora fraca
# `shopee|url|https://live.shopee.com.br/live/7187289`. A família as
# juntou num post só — e daí vieram SYNC de outro produto e mídia de
# outro produto no post do Controle.
#
# A URL de um CONTAINER (host declarado pela plataforma em
# `hosts_container`) identifica a transmissão, não o produto. Quando é
# TUDO o que o candidato compartilha com um post, o TÍTULO é o
# discriminador: título equivalente casa; diferente ou ausente, não
# casa (o candidato não contamina o post; vira post próprio).
# Âncora forte (produto, cupom, destino) ou outra fraca continuam
# decidindo como sempre — esta regra é só do container.
# ─────────────────────────────────────────────────────────────────
# TÍTULO = discriminador FRACO, só para âncora de container. Nunca
# identidade: não sobrescreve âncora forte, não é usado quando há
# qualquer outra âncora em comum. Determinístico e conservador — na
# dúvida, SEPARA (contaminar um post com outro produto é pior que abrir
# um post a mais). Tokens = 1ª linha, sem palavras vazias:
#   · sem token de um lado            → não casa (live sem título);
#   · algum lado CURTO (1–2 tokens)   → casa só se os conjuntos forem
#     IGUAIS ("Controle Xbox" × "Controle para Xbox" casa;
#     "Controle Xbox" × "Controle Xbox Preto" separa);
#   · ALTERNATIVA DE COR do mesmo anúncio ("Carbon Black ou Pulse
#     Red", "Preto/Branco", "nas cores Preta e Cinza") → as cores
#     oferecidas saem da comparação dos DOIS lados (ver
#     `_alternativas_de_cor`); o resto segue as regras abaixo;
#   · ambos LONGOS (≥ 3 tokens)       → um CONTÉM o outro (cada lado com
#     token próprio é variante e separa), o acréscimo não traz
#     DISTINTIVO — quantidade, sufixo de modelo, cor ou qualquer token
#     com dígito (capacidade, tamanho, modelo) — e o menor cobre ≥ 50%
#     do maior (genérico × específico separa).
# Números fazem parte do título (15 × 16, 50 × 55 polegadas): a
# tokenização é própria — `_alma` descarta tokens curtos como "15".
_TITULO_CURTO = 2
_TITULO_COBERTURA = 0.5
_TITULO_VAZIAS = frozenset({"para", "com", "por", "dos", "das", "nos", "nas",
                            "uma", "uns", "umas", "the", "and", "for",
                            "de", "da", "do", "em", "e", "a", "o"})
_TITULO_DISTINTIVOS = frozenset({
    # quantidade
    "kit", "kits", "combo", "combos", "pack", "pacote", "conjunto", "jogo",
    "par", "pares",
    # sufixo de modelo
    "pro", "max", "plus", "mini", "ultra", "lite", "air", "slim", "neo",
    "turbo", "fe",
    # cor
    "preto", "preta", "branco", "branca", "cinza", "azul", "vermelho",
    "vermelha", "verde", "amarelo", "amarela", "rosa", "roxo", "roxa",
    "laranja", "marrom", "bege", "prata", "dourado", "dourada", "grafite",
    "lilas", "black", "white", "gray", "grey", "blue", "red", "green",
    "pink", "silver", "gold"})
_TITULO_CORES = frozenset({
    "preto", "preta", "branco", "branca", "cinza", "azul", "vermelho",
    "vermelha", "verde", "amarelo", "amarela", "rosa", "roxo", "roxa",
    "laranja", "marrom", "bege", "prata", "dourado", "dourada", "grafite",
    "lilas", "black", "white", "gray", "grey", "blue", "red", "green",
    "pink", "silver", "gold"})

# ALTERNATIVA DE VARIANTE DE COR ("Carbon Black ou Pulse Red",
# "Preto/Branco", "nas cores Preta e Cinza"): o MESMO anúncio oferecendo
# mais de uma cor. Reconhecida só como CLÁUSULA FINAL introduzida por um
# marcador, em que TODA opção é composta apenas de cor e de qualificador
# de nome de cor (Pulse Red, Carbon Black, Robot White…) e tem ao menos
# uma cor de fato. Qualquer outra coisa numa opção (produto, número,
# modelo, "Pro", "iPhone 16") invalida a cláusula e o título é comparado
# inteiro. "ou" sozinho não autoriza nada.
_TITULO_QUALIFICADORES_COR = frozenset({
    "carbon", "pulse", "robot", "shock", "midnight", "cosmic", "deep",
    "electric", "velocity", "starlight", "volcanic", "nova", "sterling",
    "glacier", "astral", "stellar", "mystic", "ice", "escuro", "escura",
    "claro", "clara", "fosco", "fosca", "metalico", "metalica", "neon",
    "pastel", "matte", "space", "night", "sky"})
_RE_ALTERNATIVA = re.compile(
    r"\s(?:ou|nas\s+cores|na\s+cor|cores)\s|\s*/\s*")
_RE_OPCOES = re.compile(r"\s(?:ou|e)\s|,|/")


def eh_chave_container(chave: str) -> bool:
    """Âncora de fallback `plat|url|<url>` cuja URL é de CONTAINER."""
    partes = (chave or "").split("|", 2)
    if len(partes) != 3 or partes[1] != "url" or not partes[2]:
        return False
    host = _netloc(partes[2])
    return bool(host) and any(
        host == h or host.endswith("." + h)
        for h in registry.compor_capacidade("hosts_container"))


def _tokens_titulo(linha: str) -> frozenset:
    """Tokens da linha-título: mesma limpeza de `utils.textos._alma`
    (acentos, URLs, emojis, preço, ruído promocional), mas preservando
    todo token com dígito — o número distingue modelo, tamanho e
    capacidade."""
    t = _rm_acentos(linha.lower())
    t = re.sub(r"https?://\S+", " ", t)
    t = re.sub(r"r\$\s*[\d.,]+", " ", t)
    t = re.sub(r"\b\d+%", " ", t)
    t = _RE_EMJ_NORM.sub(" ", t)
    t = re.sub(r"[^\w\s]", " ", t)
    return frozenset(w for w in t.split()
                     if w not in _RUIDO_NORM
                     and (len(w) > 2 or any(ch.isdigit() for ch in w)))


def _linha_titulo(texto: str) -> str:
    for linha in (texto or "").split("\n"):
        if linha.strip():
            return linha
    return ""


def _titulo(texto: str) -> frozenset:
    """Tokens da 1ª linha não vazia."""
    return _tokens_titulo(_linha_titulo(texto))


def _eh_opcao_de_cor(opcao: str) -> bool:
    toks = [w for w in re.sub(r"[^\w\s]", " ", opcao).split() if w]
    return (bool(toks) and any(w in _TITULO_CORES for w in toks)
            and all(w in _TITULO_CORES or w in _TITULO_QUALIFICADORES_COR
                    for w in toks))


def _alternativas_de_cor(texto: str) -> tuple:
    """(base, cores): a linha-título sem a cláusula FINAL de alternativas
    de cor e os tokens dessa cláusula — incluindo a cor que fecha a base
    imediatamente antes do marcador (a 1ª opção: "Carbon Black ou Pulse
    Red" → cores {carbon, black, pulse, red}). Sem cláusula válida:
    (linha inteira, vazio). Marcador com opção que NÃO é cor ("ou iPhone
    16", "ou Pulse", "ou Mesa Branca"): (linha inteira, None) — alternativa
    de outra coisa, o título só casa se for idêntico."""
    linha = _linha_titulo(texto)
    t = " " + _rm_acentos(linha.lower()).strip() + " "
    m = _RE_ALTERNATIVA.search(t)
    if not m:
        return linha, frozenset()
    base, resto = t[:m.start()], t[m.end():]
    opcoes = [o.strip() for o in _RE_OPCOES.split(" " + resto + " ") if o.strip()]
    if not opcoes or not all(_eh_opcao_de_cor(o) for o in opcoes):
        return linha, None
    cores = set()
    for o in opcoes:
        cores |= set(o.split())
    # a 1ª opção: a sequência de cor/qualificador que fecha a base
    palavras = re.sub(r"[^\w\s]", " ", base).split()
    while palavras and (palavras[-1] in _TITULO_CORES
                        or palavras[-1] in _TITULO_QUALIFICADORES_COR):
        cores.add(palavras.pop())
    return " ".join(palavras), frozenset(cores)


def mesmo_titulo(a: str, b: str) -> bool:
    """Os dois textos anunciam, com CLAREZA, o mesmo produto pelo título?
    Ausente, ambíguo ou limítrofe → False (não casa)."""
    base_a, cores_a = _alternativas_de_cor(a)
    base_b, cores_b = _alternativas_de_cor(b)
    if cores_a is None or cores_b is None:
        # alternativa que não é de cor: "ou" não autoriza nada
        ta = _tokens_titulo(base_a) - _TITULO_VAZIAS
        tb = _tokens_titulo(base_b) - _TITULO_VAZIAS
        return bool(ta) and ta == tb
    cores = cores_a | cores_b
    ta = _tokens_titulo(base_a) - _TITULO_VAZIAS - cores
    tb = _tokens_titulo(base_b) - _TITULO_VAZIAS - cores
    if not ta or not tb:
        return False
    if min(len(ta), len(tb)) <= _TITULO_CURTO:
        return ta == tb
    menor, maior = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    if not menor <= maior:
        return False
    extra = maior - menor
    if extra & _TITULO_DISTINTIVOS or any(ch.isdigit() for w in extra for ch in w):
        return False
    return len(menor) / len(maior) >= _TITULO_COBERTURA


def _so_container(mid: int, ofertas: set) -> bool:
    """O candidato `mid` compartilha com a mensagem SOMENTE âncoras de
    container (pela posse ou pela exibição)?"""
    comuns = ofertas & (set(db_ofertas_de_post(mid)) | db_exibida(mid))
    return bool(comuns) and all(eh_chave_container(k) for k in comuns)


def so_container(ofertas) -> bool:
    """A mensagem só tem âncora(s) de container (nenhuma outra)?"""
    ofertas = list(ofertas or ())
    return bool(ofertas) and all(eh_chave_container(k) for k in ofertas)


def _adotar_por_container(container: str, ofertas: list, titulo: str) -> list:
    """Mensagem com identidade FORTE que não achou família pelo forte, mas
    veio da mesma live de um post que só era conhecido pela live: com
    título CLARAMENTE equivalente e sem outra identidade forte no post, o
    post é a família — e o forte passa a ser a referência estrutural da
    oferta (evolução/absorção seguem as regras de sempre)."""
    ofs = set(ofertas)
    aceitos = []
    for mid, n in db_overlap_posts([container]):
        chaves = set(db_ofertas_de_post(mid)) | db_exibida(mid)
        if fortes(chaves) - ofs:
            continue                      # outro forte: título não decide
        if mesmo_titulo(titulo, (db_get_post(mid) or {}).get("texto", "")):
            aceitos.append((mid, n))
    if len(aceitos) > 1:
        # Mais de um post só-live plausível: o forte não escolhe no escuro.
        log_out.info(
            f"🧬 [LIVE_ADOCAO_AMBIGUA] {sorted(ofs)} — posts "
            f"{[m for m, _ in aceitos]} da live {container} passam pelo "
            f"título; nenhum é adotado")
        return []
    if aceitos:
        log_out.info(
            f"🧬 [LIVE_ADOTA_FORTE] {sorted(ofs)} adota post:{aceitos[0][0]} "
            f"da mesma live {container} — título equivalente, sem forte "
            f"conflitante")
    return aceitos


# ─────────────────────────────────────────────────────────────────
# [Valor completo] VALOR DIFERENTE SEPARA — mesmo com o nome em comum
#
# A identidade dá ao cupom sem código o seu valor COMPLETO como chave
# (resolucao_identidade.eh_valor_completo): "R$ 20 em R$ 60" junta as
# fontes que escrevem o mesmo cupom com chamadas diferentes. O avesso é
# a outra metade da regra: dois cupons que declaram valores completos e
# não têm NENHUM em comum são cupons diferentes, mesmo que o nome bata —
# "Cupom Amazon Selecionados R$ 20 OFF em R$ 100" × "… R$ 50 OFF em
# R$ 300" casavam pela âncora `selecionados` e o segundo sumia do canal
# (a Amazon não tem a Frente M para separar pelo benefício).
#
# Só recusa com prova dos DOIS lados: post sem valor completo (só nome,
# só "50%") nunca é recusado — "Novo Cupom Shopee VIP" e "Novo Cupom 50%
# OFF Shopee VIP" continuam juntos. Lista ⊃ item ("R$100/999 e R$50/450"
# × "R$100/999") tem valor em comum: junta. O vínculo de origem (edição
# da mesma mensagem, `dest_fix`) não passa por aqui.
#
# E o valor sozinho não junta categorias diferentes: quando a ÚNICA chave
# em comum é o valor, os nomes não podem brigar (a régua de nome da
# Frente M, cupom_lancamento.compativeis — ignora a chamada, compara o
# radical). "R$ 30 OFF em R$ 150 em Moda" × "… em Casa": dois cupons.
# Nome de um lado só não briga: "CUPONS RENOVADOS! SHOPEE OFICIAL" ×
# "Cupons Renovados! Shopee", os dois R$ 100/999, junta.
# ─────────────────────────────────────────────────────────────────
def _filtrar_valor(candidatos: list, ofertas, titulo: str = "") -> list:
    if not candidatos:
        return candidatos
    meus = valores_completos(ofertas)
    # [Identidade numérica] Os números do TEXTO só julgam cupom sem código
    # dos dois lados (todas as âncoras `cupb`): com código, produto ou
    # destino, a identidade é deles. O veto do valor completo (abaixo) segue
    # como sempre.
    plat_num = cupom_lancamento.candidato(ofertas)
    meus_bs = (identidade_numerica.beneficios(titulo or "", plat_num)
               if plat_num else ())
    if not meus and not meus_bs:
        return candidatos                 # caminho comum: zero consulta
    plat = plat_num or next(iter(meus)).split("|", 1)[0]
    ofs = set(ofertas)
    meu_perfil = None
    aceitos = []
    for mid, n in candidatos:
        chaves = set(db_ofertas_de_post(mid))
        if meus_bs and cupom_lancamento.candidato(
                {k for k in chaves if not eh_chave_link(k)}) == plat_num:
            dele_bs = identidade_numerica.beneficios(
                (db_get_post(mid) or {}).get("texto") or "", plat_num)
        else:
            dele_bs = ()                  # post com código/produto: não julga
        if dele_bs and identidade_numerica.relacao(meus_bs, dele_bs) == identidade_numerica.CONFLITO:
            # [Identidade numérica] valor declarado diferente veta — o
            # próprio valor é campo: "Cupom Amazon Selecionados R$ 20 OFF" ×
            # "… R$ 50 OFF em R$ 300" casavam pelo nome; e condição declarada
            # diferente dos dois lados ("50% limite R$ 20" × "limite R$ 10").
            log_out.info(
                f"🧬 [VALOR_DIFERENTE] post:{mid} recusado — benefícios "
                f"{identidade_numerica.resumo(dele_bs)} × candidato {identidade_numerica.resumo(meus_bs)}: cupons "
                f"diferentes, mesmo com outra chave em comum")
            continue
        dele = valores_completos(chaves)
        if meus and dele and not (dele & meus):
            vals = (f"{sorted(k.split('|', 2)[2] for k in dele)} × candidato "
                    f"{sorted(k.split('|', 2)[2] for k in meus)}")
            texto_post = (db_get_post(mid) or {}).get("texto") or ""
            # [Identidade numérica] As chaves de valor nascem da JANELA do
            # cabeçalho (300 letras). Com as duas janelas completas, valores
            # disjuntos são conflito, como sempre. Com uma lista longa, o
            # cupom pode estar depois da janela (Promotom 114898, 19/11: o
            # R$ 100/999 fora dela): aí só o TEXTO INTEIRO confirma o
            # conflito — sem confirmação, não veta.
            if not (leitura_completa(titulo or "") and leitura_completa(texto_post)) \
                    and identidade_numerica.relacao(
                        identidade_numerica.beneficios(titulo or "", plat),
                        identidade_numerica.beneficios(texto_post, plat)
                    ) != identidade_numerica.CONFLITO:
                log_out.info(
                    f"🧬 [VALOR_NAO_CONFIRMADO] post:{mid} — valor completo "
                    f"{vals}: leitura do cabeçalho incompleta e o texto "
                    f"inteiro não confirma o conflito — não veta")
            else:
                log_out.info(
                    f"🧬 [VALOR_DIFERENTE] post:{mid} recusado — valor completo "
                    f"{vals}: cupons diferentes, mesmo com outra chave em comum")
                continue
        if (ofs & chaves) <= meus:
            # só o valor em comum: os nomes não podem brigar
            if meu_perfil is None:
                meu_perfil = cupom_lancamento.perfil(titulo or "", plat)
            o_dele = cupom_lancamento.perfil(
                (db_get_post(mid) or {}).get("texto") or "", plat)
            if meu_perfil.nome and o_dele.nome and meu_perfil.nome != o_dele.nome:
                log_out.info(
                    f"🧬 [VALOR_NOME_DIFERENTE] post:{mid} recusado — mesmo "
                    f"valor, nomes diferentes ({meu_perfil.nome} × "
                    f"{o_dele.nome}): o valor sozinho não junta categorias")
                continue
        aceitos.append((mid, n))
    return aceitos


def numeros_em_conflito(texto_a: str, texto_b: str, plat: str) -> bool:
    """[Identidade numérica] Os dois textos declaram benefícios que se
    contradizem (valor, condição ou categoria declarados diferentes dos
    dois lados)? A régua é pipeline.identidade_numerica; aqui só o atalho."""
    return identidade_numerica.relacao(
        identidade_numerica.beneficios(texto_a or "", plat),
        identidade_numerica.beneficios(texto_b or "", plat)) == identidade_numerica.CONFLITO


# ─────────────────────────────────────────────────────────────────
# [Identidade numérica] ENCONTRO NUMÉRICO — o mesmo cupom sem código em
# níveis diferentes de detalhe, sem chave em comum
#
# A chave do cupom sem código é o nome declarado ou a assinatura do
# benefício. Quando uma fonte escreve menos que a outra, as chaves não se
# encontram: "Cupom R$ 20 OFF Amazon" (`v:20`) × "R$ 20 OFF em compras
# acima de R$ 60" (`v:20-60`); "30% OFF" × "30% OFF, limite R$ 50". Regra
# do dono (22/11): o benefício decide a identidade; campo de um lado só não
# separa; campo declarado diferente separa; ambíguo não é igual nem
# ausência; e o número igual SOZINHO não junta — a mesma hora tem "Shopee
# Tech R$100 OFF em R$999" e "Shopee Figurinhas, até R$ 100 OFF".
#
# Mensagem NOVA sem família, só cupom sem código, sem destino e sem
# container; post vivo só cupom sem código da MESMA plataforma, sem âncora
# forte, não apagado, de OUTRA fonte (mensagem nova da mesma fonte é
# liberação nova) e:
#   · benefícios COMPATÍVEIS (identidade_numerica.relacao) — nenhum campo
#     declarado em conflito, nenhuma dúvida de leitura ou de pareamento;
#   · nomes que não brigam (nome dos dois lados e diferente → não);
#   · páginas que não se contradizem: os dois lados com página de campanha
#     ESPECÍFICA (com evidência — ver abaixo) e as duas DIFERENTES → não
#     junta, nem com a condição numérica igual ([NUMERO_PAGINA_DIFERENTE]);
#   · e UMA prova além do número:
#       numeros  uma condição declarada dos dois lados e igual (piso, teto,
#                compra máxima ou a mesma categoria);
#       pagina   a MESMA página de campanha ESPECÍFICA exibida (fato
#                `link|`) que NENHUM outro post vivo exibe.
# Mais de um post → nenhum (na dúvida, não funde). O tempo só descobre: os
# candidatos são os posts vivos (vida da oferta), nunca prova nem prazo.
#
# PÁGINA (classe_da_pagina), sempre a CANÔNICA — o destino resolvido do
# link, sem `www.`, sem barra final e sem parâmetro de rastreio/afiliado:
# dois links curtos que levam à mesma página nunca são "páginas
# diferentes". Quatro classes, pelo que o próprio canal já viu a página
# servir (posts vivos ou encerrados, enquanto o banco os retém; os
# _HISTORICO_DA_PAGINA mais recentes) — nenhuma lista fixa de URLs. "Servir"
# é EXIBIR: só post_exibida liga a página ao texto no ar; a posse
# (oferta_index) guarda âncoras antigas e nunca prova que o texto atual
# foi publicado naquela página:
#   raiz         a página inicial do domínio (eh_pagina_raiz): vitrine de
#                tudo;
#   vitrine      EVIDÊNCIA de que serve cupons diferentes: dois posts dela
#                em CONFLITO. Medido nas 5 fontes (01/10–21/11):
#                `amazon.com.br/b?node=214025934011` serviu R$ 150/1499,
#                25%/40, R$ 70/349, 35%/50 e 20%/80/50;
#                `/events/ofertasmensais`, três cupons de primeira compra;
#                `/deals`, quase todos;
#   especifica   PROVA AFIRMATIVA de que é a página de UM cupom — tudo
#                junto:
#                · ocasiões PASSADAS válidas (posts encerrados, não
#                  fundidos, não apagados pelo dono) de ao menos
#                  _EVIDENCIA_DA_PAGINA FONTES diferentes (o líder de cada
#                  post; líder vazio, do legado, não conta): observações
#                  independentes;
#                · cada uma, UM cupom completo, e todas o MESMO cupom pela
#                  régua estrita (identidade_numerica.mesmo_cupom_completo:
#                  mesmo núcleo, mesmo escopo, cada condição no mesmo estado
#                  com o mesmo valor, nada ambíguo);
#                · nomes de campanha que não brigam;
#                · e nenhum post da página, vivo ou não, em conflito.
#                Ex.: a Caça ao Tesouro (`/b?node=223186559011`), R$ 20/60
#                em 13, 14, 15 e 21/11, por três fontes.
#                NÃO é evidência: benefícios só compatíveis ("40% OFF,
#                limite R$ 300" × "40% OFF"), leituras iguais sem condição
#                declarada ("50% OFF" × "50% OFF"), a mesma fonte repetida,
#                e listas — duas cópias da mesma lista não fazem do 1º link
#                a página de todos os cupons dela. Posts VIVOS nunca contam
#                como evidência: o post que a ponte vai julgar não pode
#                provar a página que o prova;
#   desconhecida o resto: página nova, histórico insuficiente, ambíguo ou
#                inválido. Não ter visto conflito NÃO prova nada.
# Raiz, vitrine e desconhecida nunca provam e nunca contradizem: só a
# página ESPECÍFICA prova (pagina) e só duas específicas diferentes
# separam ([NUMERO_PAGINA_DIFERENTE]).
# Só a mensagem (ou o post) de UM cupom tem página de campanha: numa lista,
# o 1º link é a página de um dos cupons, não da lista ("Cupons Amazon" do
# Promotom 114898 abre em /blackfriday/2 e traz 20 PSPs).
#
# Mercado Livre e Shopee têm a Frente M (cupom_lancamento), a autoridade do
# tempo entre lançamento e liberação (rajada, zona cinzenta): ali esta regra
# não entra — juntar pelo número depois de uma NOVA seria desfazer a
# liberação que a Frente M separou. Em SOMBRA (config.CUPOM_MODO), só
# registra; em ATIVO, a serialização é a do mutex `<plat>|cupb|*`
# (mutexes_de_adocao: todo candidato só-`cupb` em ATIVO).
# ─────────────────────────────────────────────────────────────────
PROVA_NUMEROS = "numeros"
PROVA_PAGINA = "pagina"
ESPECIFICA, VITRINE, RAIZ, DESCONHECIDA = (
    "especifica", "vitrine", "raiz", "desconhecida")
_HISTORICO_DA_PAGINA = 12           # posts mais recentes lidos por página
_EVIDENCIA_DA_PAGINA = 2            # FONTES distintas (ocasiões independentes)
# Parâmetros que não mudam a página: rastreio, afiliado, idioma.
_PARAMS_FORA_DA_PAGINA = frozenset({
    "tag", "ref", "ref_", "ascsubtag", "linkcode", "linkid", "smid", "psc",
    "th", "_encoding", "language", "forceinapp", "fbclid", "gclid",
})


def pagina_canonica(fato_ou_url: str) -> str:
    """A página que um fato `<plat>|link|<url>` (ou uma URL) exibe, na forma
    de COMPARAÇÃO: host sem `www.`, caminho sem barra final, só os
    parâmetros que mudam a página (ex.: `node`), em ordem."""
    url = (fato_ou_url.split("|", 2)[2] if eh_chave_link(fato_ou_url)
           else (fato_ou_url or ""))
    try:
        p = urlparse(url)
        host = (p.hostname or "").lower()
        host = host[4:] if host.startswith("www.") else host
        q = sorted((k, v) for k, v in parse_qsl(p.query)
                   if k.lower() not in _PARAMS_FORA_DA_PAGINA
                   and not k.lower().startswith(("utm_", "matt_")))
        return host + p.path.rstrip("/") + (f"?{urlencode(q)}" if q else "")
    except Exception:
        return url.strip().lower()


def classe_da_pagina(fato: str, plat: str) -> str:
    """raiz | vitrine | especifica | desconhecida — ver o bloco acima. UMA
    leitura do banco (db_textos_que_exibem: até _HISTORICO_DA_PAGINA
    posts válidos, só leitura); as leituras de benefício são memoizadas.
    Na dúvida, DESCONHECIDA."""
    url = fato.split("|", 2)[2] if eh_chave_link(fato) else fato
    if eh_pagina_raiz(url):
        return RAIZ
    leituras, passadas = [], []
    for _mid, texto, encerrado, lider in db_textos_que_exibem(fato, _HISTORICO_DA_PAGINA):
        bs = identidade_numerica.beneficios(texto, plat)
        if not bs:
            continue
        leituras.append(bs)
        if encerrado:
            passadas.append((bs, lider, texto))
    if any(identidade_numerica.relacao(x, y) == identidade_numerica.CONFLITO
           for x, y in combinations(leituras, 2)):
        return VITRINE
    if len({lider for _bs, lider, _t in passadas if lider}) < _EVIDENCIA_DA_PAGINA:
        return DESCONHECIDA               # sem ocasiões passadas de fontes
                                          # diferentes (líder vazio: legado)
    if not all(identidade_numerica.mesmo_cupom_completo(x, y)
               for (x, _l1, _t1), (y, _l2, _t2) in combinations(passadas, 2)):
        return DESCONHECIDA               # compatível não é o mesmo cupom
    nomes = {cupom_lancamento.perfil(t, plat).nome for _bs, _l, t in passadas} - {""}
    if len(nomes) > 1:
        return DESCONHECIDA               # nomes de campanha que brigam
    return ESPECIFICA


def encontro_numerico(ofertas, texto: str, chat, msg_id, link: str = "",
                      destinos: tuple = (), container: str = "",
                      fatos_texto=()):
    """(post, prova) — o único post vivo do mesmo cupom sem código provado
    pelos números ou pela página única, sem páginas específicas que se
    contradigam — ou None. Só para mensagem NOVA sem família (quem chama
    garante). Nunca levanta: erro = post novo.

    [Código declarado × identidade numérica] `fatos_texto` são os códigos
    que a mensagem ESCREVE sem crase (`cupt|`, codigos_no_texto). O código
    mencionado é identidade (encontro_por_codigo): se algum dos dois lados
    menciona código, os códigos mencionados têm de ser os MESMOS — "R$ 20
    OFF: ABC20" e "R$ 20 OFF em R$ 100: XYZ20" nunca se juntam pelo número
    nem pela página."""
    if destinos or container:
        return None
    plat = cupom_lancamento.candidato(ofertas)
    if not plat or plat in config.CUPOM_RAJADA_S:
        return None
    try:
        ids = db_posts_vivos_com_prefixo(prefixo_cupom_sem_codigo(plat))
        if not ids:
            return None
        meus = identidade_numerica.beneficios(texto or "", plat)
        if not meus:
            return None
        chat = str(chat)
        classes = {}

        def classe(fato):
            if fato not in classes:
                classes[fato] = classe_da_pagina(fato, plat)
            return classes[fato]

        # a página da MENSAGEM só é página de campanha com UM cupom
        minha = next(iter(_paginas_exibidas({link} if link else (), plat)), "")
        minha_esp = None                  # calculada no 1º candidato
        meu_nome = None
        aceitos = []
        for mid in ids:
            est = db_get_post(mid) or {}
            if not est or est.get("delete_status") or est.get("fused_into"):
                continue
            exibe = db_exibida(mid)
            chaves = {k for k in db_ofertas_de_post(mid) if not eh_chave_link(k)}
            if cupom_lancamento.candidato(chaves) != plat or fortes(chaves | exibe):
                continue                  # código, produto, destino: outra
                                          # identidade
            if chat in {str(o) for o, _m in db_origens_do_post(mid)}:
                continue                  # mesma fonte: liberação nova
            if _codigos(fatos_texto, "cupt") != (_codigos(exibe, "cupt")
                                                 | _codigos(chaves, "cup")):
                continue                  # código mencionado diferente:
                                          # outro cupom (a regra do código)
            deles = identidade_numerica.beneficios(est.get("texto") or "", plat)
            if identidade_numerica.relacao(meus, deles) != identidade_numerica.COMPATIVEL:
                continue
            if meu_nome is None:
                meu_nome = cupom_lancamento.perfil(texto or "", plat).nome
            nome = cupom_lancamento.perfil(est.get("texto") or "", plat).nome
            if meu_nome and nome and meu_nome != nome:
                continue                  # nomes que brigam
            if minha_esp is None:
                minha_esp = (pagina_canonica(minha) if minha and len(meus) == 1
                             and classe(minha) == ESPECIFICA else "")
            paginas_dele = _paginas_exibidas(exibe, plat)
            esp_dele = ({pagina_canonica(p) for p in paginas_dele
                         if classe(p) == ESPECIFICA} if len(deles) == 1 else set())
            if minha_esp and esp_dele and minha_esp not in esp_dele:
                log_out.info(
                    f"🧬 [NUMERO_PAGINA_DIFERENTE] msg=({chat},{msg_id}) "
                    f"post:{mid} — páginas de campanha diferentes ({minha_esp}"
                    f" × {sorted(esp_dele)}): não junta pelo número")
                continue
            if identidade_numerica.provado_pelos_numeros(meus, deles):
                aceitos.append((mid, PROVA_NUMEROS))
            elif (minha_esp and len(deles) == 1
                  and minha_esp in {pagina_canonica(p) for p in paginas_dele}
                  and len(db_overlap_posts([minha])) == 1):
                aceitos.append((mid, PROVA_PAGINA))
    except Exception as e:
        log_out.error(f"❌ [NUMERO_ENCONTRO] {type(e).__name__}")
        return None
    if not aceitos:
        return None
    sufixo = "" if config.CUPOM_MODO == "ATIVO" else "_SOMBRA"
    if len(aceitos) > 1:
        log_out.info(
            f"🧬 [NUMERO_ENCONTRO_AMBIGUO{sufixo}] msg=({chat},{msg_id}) "
            f"posts={[m for m, _p in aceitos]} beneficios="
            f"{identidade_numerica.resumo(meus)} — nenhum é escolhido")
        return None
    mid, prova = aceitos[0]
    log_out.info(
        f"🧬 [NUMERO_ENCONTRO{sufixo}] msg=({chat},{msg_id}) post:{mid} "
        f"prova={prova} chaves={sorted(ofertas)} beneficios="
        f"{identidade_numerica.resumo(meus)} — mesmo cupom, outro nível de "
        f"detalhe, outra fonte")
    if sufixo:
        return None
    return mid, prova


def _filtrar_container(candidatos: list, ofertas: list, titulo: str) -> list:
    if not any(eh_chave_container(k) for k in ofertas):
        return candidatos                 # caminho comum: zero consulta
    ofs = set(ofertas)
    aceitos, por_titulo = [], []
    for mid, n in candidatos:
        if not _so_container(mid, ofs):
            aceitos.append((mid, n))
            continue
        texto_post = (db_get_post(mid) or {}).get("texto", "")
        if mesmo_titulo(titulo, texto_post):
            por_titulo.append((mid, n))
            continue
        motivo = ("LIVE_SEM_IDENTIDADE" if not (_titulo(titulo)
                                                and _titulo(texto_post))
                  else "FAMILIA_TITULO_DIVERGENTE")
        log_out.info(
            f"🧬 [{motivo}] post:{mid} recusado — só compartilha container "
            f"{sorted(k for k in ofs if eh_chave_container(k))} e o título "
            f"não prova o mesmo produto (candidato="
            f"{(titulo or '').strip().splitlines()[0][:60] if (titulo or '').strip() else '-'!r})")
    if len(por_titulo) > 1:
        # Mais de um post da mesma live com título equivalente (ex.: dois
        # produtos fortes diferentes com o mesmo nome): ambíguo — o
        # título não escolhe entre eles.
        log_out.info(
            f"🧬 [LIVE_AMBIGUA] posts {[m for m, _ in por_titulo]} passam pelo "
            f"título — nenhum é aceito só pelo container")
        por_titulo = []
    return aceitos + por_titulo


# ─────────────────────────────────────────────────────────────────
# CUPOM SEM NOME — GENÉRICO × ASSINATURA (madrugada Shopee)
#
# Toda noite às 23:59 o Promotom posta "Cupons Shopee" seco — sem nome e
# sem benefício (`cupb|geral`) — e logo depois Fada/Samuel postam a
# MESMA rodada com os valores ("R$30 OFF em R$299", `cupb|v:30-299`).
# As chaves não se tocam: o seco ficava parado e o rico virava outro
# post (testes 1356/1357 de 01/10 → posts 24418 e 24419).
#
# O genérico não identifica campanha nenhuma; a assinatura não traz
# nome. Quando NÃO houver mais nada que os diferencie, os dois se
# encontram por ADOÇÃO DE CANDIDATO ÚNICO — o mesmo idioma da Frente
# LIVE (`_adotar_por_container`):
#   · assinatura sem família → adota o ÚNICO post vivo que é SÓ genérico
#     da plataforma (nada além de `cupb|geral`);
#   · genérico sem família   → adota o ÚNICO post vivo que é SÓ
#     assinatura da plataforma (nada além de `cupb|<x>:<y>`).
# Mais de um plausível → ninguém adota (na dúvida, não funde). Nome
# declarado, cupom com código, destino, produto, url — qualquer outra
# âncora no candidato ou no post — tira o caso desta regra. A adoção só
# escolhe a FAMÍLIA; quem decide o texto é a decisão de sempre (o mais
# rico evolui pelo score; o seco que chega depois só ensina a âncora).
# Um post adotado deixa de ser "só genérico": a regra não se repete
# sobre ele — uma segunda assinatura diferente vira post próprio.
#
# [Adoção por página] O candidato único NÃO é prova de que é a mesma
# promoção: a adoção só acontece quando os dois lados EXIBEM a MESMA
# página (fato `link|<página>`, a URL de destino limpa do 1º link).
#   · página diferente  → não adota: são promoções diferentes;
#   · página desconhecida (sem fato, ou a raiz do site — vitrine que
#     serve todas as campanhas) em qualquer lado → não adota;
#   · mesma página → adota, como antes.
# Casos reais (logs e prévia do canal): 07/11 00:00 o "Cupom 50% OFF
# Shopee (limitado a R$ 20)" do Samuel (página do 50% Nubank) entrou no
# "Cupons Shopee" seco do Promotom (página geral de cupons) e a rodada
# sumiu do canal; 16/11 20:00 o "Cupons Shopee" do Promotom foi
# descartado dentro do "ÚLTIMA CHANCE! CUPONS RENOVADOS" (cupons da
# Shopee Oficial, outra página). Nas 5 madrugadas em que a adoção
# acertou (03, 05, 12, 17 e 19/11) a página era a mesma. A regra só
# RETIRA adoções: a busca e a ambiguidade continuam as de antes.
# ─────────────────────────────────────────────────────────────────
def _so_cupom_sem_nome(chaves, plat: str):
    """"geral" | "assinatura" | None — a natureza das chaves quando TODAS
    são cupom sem nome da plataforma, de um tipo só. O link exibido
    (`eh_chave_link`) é fato do post, não âncora: não conta."""
    chaves = {k for k in (chaves or ())
              if not eh_chave_link(k) and not eh_chave_codigo_no_texto(k)}
    if not chaves:
        return None
    if chaves == {chave_cupom_geral(plat)}:
        return "geral"
    prefixo = prefixo_cupom_sem_codigo(plat)
    if all(k.startswith(prefixo) and eh_chave_assinatura(k) for k in chaves):
        return "assinatura"
    return None


def _paginas_exibidas(chaves, plat: str) -> set:
    """[Adoção por página] As páginas CONHECIDAS que o lado exibe: os fatos
    `<plat>|link|<url>`, menos a raiz do domínio (a vitrine nunca prova a
    campanha). A raiz é decidida num ponto só: eh_pagina_raiz."""
    paginas = set()
    for k in chaves or ():
        if not eh_chave_link(k) or k.split("|", 1)[0] != plat:
            continue
        if not eh_pagina_raiz(k.split("|", 2)[2]):
            paginas.add(k)
    return paginas


def _pagina_da_adocao(link: str, exibidas_post, plat: str) -> str:
    """"mesma" | "outra" | "desconhecida" — a página do candidato (`link`,
    o fato que ELE exibiria) contra a que o post EXIBE AGORA.

    `exibidas_post` é SÓ o que o post exibe (post_exibida), nunca a posse
    da família (oferta_index): a memória do post diz o que ele já foi, não
    o que mostra. Uma página que o post já exibiu e não exibe mais não
    prova nada — o conteúdo no ar é outro."""
    do_candidato = _paginas_exibidas({link} if link else (), plat)
    do_post = _paginas_exibidas(exibidas_post, plat)
    if not do_candidato or not do_post:
        return "desconhecida"
    return "mesma" if do_candidato & do_post else "outra"


def _adotar_cupom_sem_nome(ofertas: list, link: str = "") -> list:
    """Candidato só-genérico ou só-assinatura sem família: o ÚNICO post
    vivo do tipo complementar, da mesma plataforma, é a família — desde
    que os dois exibam a MESMA página (`link` = o fato de página do
    candidato, familia.link_exibido; vazio = desconhecida)."""
    ofs = set(ofertas or ())
    plat = next(iter(ofs)).split("|", 1)[0] if ofs else ""
    tipo = _so_cupom_sem_nome(ofs, plat)
    if tipo is None:
        return []
    procura = "assinatura" if tipo == "geral" else "geral"
    aceitos = []
    for mid in db_posts_vivos_com_prefixo(prefixo_cupom_sem_codigo(plat)):
        # A NATUREZA do post (só-genérico/só-valor) é a da família inteira:
        # posse + exibição. A PÁGINA é só a exibida (_pagina_da_adocao).
        exibe = db_exibida(mid)
        chaves = set(db_ofertas_de_post(mid)) | exibe
        if _so_cupom_sem_nome(chaves, plat) == procura:
            aceitos.append((mid, 0, exibe))
    if len(aceitos) > 1:
        log_out.info(
            f"🧬 [CUPOM_ADOCAO_AMBIGUA] {sorted(ofs)} — posts "
            f"{[m for m, _, _c in aceitos]} só-{procura} vivos; nenhum é adotado")
        return []
    if not aceitos:
        return []
    mid, _n, exibe = aceitos[0]
    pagina = _pagina_da_adocao(link, exibe, plat)
    if pagina != "mesma":
        marca = ("CUPOM_ADOCAO_OUTRA_PAGINA" if pagina == "outra"
                 else "CUPOM_ADOCAO_SEM_PAGINA")
        log_out.info(
            f"🧬 [{marca}] {sorted(ofs)} ({tipo}) não adota post:{mid} "
            f"só-{procura} — página {pagina} (candidato={link or '-'} "
            f"post={sorted(_paginas_exibidas(exibe, plat)) or '-'})")
        return []
    log_out.info(
        f"🧬 [CUPOM_ADOTA] {sorted(ofs)} ({tipo}) adota post:{mid}"
        f" só-{procura} — único cupom sem nome vivo da plataforma, mesma página")
    return [(mid, 0)]


def adocao_obsoleta(msg_id_dest: int, ofertas: list, link: str = "") -> bool:
    """A adoção genérico × assinatura que escolheu `msg_id_dest` ainda
    vale? Chamada SOB o lock do post, antes de decidir: entre a escolha
    (sem lock) e o lock, outra mensagem pode ter sido adotada pelo mesmo
    post e ele deixou de ser complementar (seco → 30/90 e 10/119
    simultâneos). True = alvo obsoleto: refazer a busca.

    Só a adoção é revalidada: candidato que compartilha âncora com o post
    (overlap) ou que não é só cupom sem nome não é afetado."""
    ofs = set(ofertas or ())
    exibe = db_exibida(msg_id_dest)
    chaves = set(db_ofertas_de_post(msg_id_dest)) | exibe
    if not ofs or ofs & chaves:
        return False
    plat = next(iter(ofs)).split("|", 1)[0]
    tipo = _so_cupom_sem_nome(ofs, plat)
    if tipo is None:
        return False
    procura = "assinatura" if tipo == "geral" else "geral"
    if _so_cupom_sem_nome(chaves, plat) == procura:
        # [Adoção por página] Complementar ainda — mas a página que o post
        # exibe também tem de continuar a mesma do candidato.
        pagina = _pagina_da_adocao(link, exibe, plat)
        if pagina == "mesma":
            return False
        log_out.info(
            f"🧬 [CUPOM_ADOCAO_OBSOLETA] post:{msg_id_dest} — página {pagina} "
            f"sob o lock — {sorted(ofs)} refaz a busca")
        return True
    log_out.info(
        f"🧬 [CUPOM_ADOCAO_OBSOLETA] post:{msg_id_dest} deixou de ser "
        f"só-{procura} antes do lock — {sorted(ofs)} refaz a busca")
    return True


# ─────────────────────────────────────────────────────────────────
# [Corrida de adoção] MUTEXES SINTÉTICOS
#
# A adoção (cupom sem nome; container LIVE) escolhe a família lendo o
# banco SEM o lock do post. Os locks de identidade eram só as âncoras
# concretas: `cupb|geral` × `cupb|<x>:<y>`, e a live × o forte da mesma
# live, não têm chave em comum — duas mensagens complementares quase
# simultâneas não viam o post uma da outra e cada uma abria o seu.
#
# Estas chaves entram SÓ no conjunto de locks de identidade de
# publicacao.enviar(): nunca em ofertas, família, banco ou decisão.
# Nenhuma é chave real: `*` não ocorre em `cupb` (geral | <x>:<y> |
# tema) e as espécies `url*` e `link*` não existem (eh_chave_container
# exige `url`; eh_chave_link exige `link`).
# ─────────────────────────────────────────────────────────────────
def mutexes_de_adocao(ofertas, destinos: tuple = (), container: str = "",
                      ancora: str = "") -> list:
    """Mutexes de adoção do candidato (lista ordenada; vazia = nenhum):
      · `<plat>|cupb|*` — quem pode entrar em _adotar_cupom_sem_nome
        (só genérico ou só assinatura, sem destino e sem container);
      · `<plat>|url*|<live>` — toda mensagem com container: o separado
        (live + forte, que adota) e o que está nas ofertas (só-live, que
        é adotado) usam a MESMA chave;
      · `<plat>|link*|<url>` — quem pode entrar em encontro_por_destino
        (cupom sem código ou evento da página `ancora`): os dois lados da
        mesma página usam a MESMA chave."""
    ofs = set(ofertas or ())
    if not ofs:
        return []
    mutexes = set()
    if _lado_do_destino(ofs, ancora, destinos, container):
        plat = next(iter(ofs)).split("|", 1)[0]
        mutexes.add(f"{plat}|link*|{ancora}")
    if not destinos and not container:
        plat = next(iter(ofs)).split("|", 1)[0]
        if _so_cupom_sem_nome(ofs, plat) is not None:
            mutexes.add(f"{prefixo_cupom_sem_codigo(plat)}*")
        elif (config.CUPOM_MODO == "ATIVO"
              and cupom_lancamento.candidato(ofs) == plat):
            # [Lançamento × liberação, só ATIVO] todo candidato só-`cupb`
            # pode juntar-se a outro post `cupb` da plataforma sem chave em
            # comum (familia.lancamento_cupom): a mesma serialização da
            # adoção. Em SOMBRA nada muda — nem os locks.
            mutexes.add(f"{prefixo_cupom_sem_codigo(plat)}*")
    for chave in ofs | {container}:
        if chave and eh_chave_container(chave):
            plat, _url, live = chave.split("|", 2)
            mutexes.add(f"{plat}|url*|{live}")
    return sorted(mutexes)


def post_da_familia(ofertas: list, dest_fix=None, destinos: tuple = (),
                    titulo: str = "", container: str = "", link: str = ""):
    """Post vivo que acolhe estas ofertas, ou None se não houver.
    `link` é o fato de página que o candidato exibiria
    (familia.link_exibido) — só a adoção genérico × assinatura o lê.
    `dest_fix` fixa o alvo pelo vínculo de Origem (I2) e curto-circuita
    a busca por sobreposição (e a regra de destino: é a mesma origem).

    `destinos` são os destinos declarados do candidato (espécie
    "destino"). Vazio — toda mensagem sem destino declarado, e toda
    plataforma que não os declara — é exatamente o comportamento de
    antes: nenhum candidato é recusado."""
    candidatos = ([(dest_fix, 0)] if dest_fix
                  else db_overlap_posts(ofertas))
    if candidatos and destinos and not dest_fix:
        recusados = [mid for mid, _n in candidatos
                     if not _acolhe(mid, destinos)]
        if recusados:
            log_out.info(
                f"🧬 [FAMILIA_OUTRO_DESTINO] candidato={sorted(destinos)} "
                f"recusado por post(s) {recusados} — destinos distintos "
                f"não colapsam, mesmo com cupom em comum")
            candidatos = [(mid, n) for mid, n in candidatos
                          if mid not in recusados]
    if candidatos and not dest_fix:
        # [Valor completo] valor completo diferente nunca é a mesma família.
        candidatos = _filtrar_valor(candidatos, ofertas, titulo)
    if candidatos and not dest_fix:
        # [Container] antes de QUALQUER escolha: o candidato recusado aqui
        # nunca chega a DUP/SYNC/evolução/upgrade de mídia daquele post.
        candidatos = _filtrar_container(candidatos, ofertas, titulo)
    if (not candidatos and not dest_fix and container
            and not so_container(ofertas) and eh_chave_container(container)):
        # [Container] forte novo de uma oferta antes só conhecida pela live.
        candidatos = _adotar_por_container(container, ofertas, titulo)
    if not candidatos and not dest_fix and not destinos and not container:
        # [Cupom sem nome] genérico × assinatura: candidato único. Com
        # container (live), a autoridade é a da Frente LIVE: sem adoção.
        candidatos = _adotar_cupom_sem_nome(ofertas, link)
    if len(candidatos) > 1:
        log_out.debug(
            f"🧬 [FAMILIA_MULTI] {len(candidatos)} posts em sobreposição "
            f"p/ ofertas={ofertas} — escolhendo o melhor candidato")
    if not candidatos:
        return None
    msg_id_rel = _escolher_post(candidatos)
    log_out.info(f"🔎 [OVERLAP_MATCH] post:{msg_id_rel} casou por ofertas_compartilhadas={compartilhadas(msg_id_rel, ofertas)} | candidato={sorted(ofertas)} | candidatos={[c[0] for c in candidatos]} fix={dest_fix or '-'} post_ofertas={db_ofertas_de_post(msg_id_rel)}")
    return msg_id_rel


# ─────────────────────────────────────────────────────────────────
# CUPOM SEM CÓDIGO — LANÇAMENTO × LIBERAÇÃO (frente CUPOM-SEM-CÓDIGO)
#
# A regra é pura (pipeline.cupom_lancamento); aqui moram as leituras do
# banco e o registro. Só MENSAGEM NOVA entra (nunca edição, nunca origem já
# vinculada). Em SOMBRA (padrão, config.CUPOM_MODO) a família devolvida é
# SEMPRE a de hoje: só a linha de log é nova. Em ATIVO, JUNTA troca a
# família pelo post do mesmo lançamento e NOVA a anula (post novo).
# ─────────────────────────────────────────────────────────────────
def _tem_produto(mid) -> bool:
    """Âncora de produto no post (ex.: post 27031). Só para a linha de
    registro: lida apenas do post envolvido, nunca de todos os vivos."""
    if mid is None:
        return False
    return any(eh_chave_produto(k)
               for k in set(db_ofertas_de_post(mid)) | db_exibida(mid))


def lancamento_cupom(ofertas: list, texto: str, chat, msg_id,
                     familia_hoje, agora: Optional[float] = None,
                     destinos: tuple = (), container: str = ""):
    """(família a usar, veio_da_regra_nova). Fora da regra ou em SOMBRA:
    (familia_hoje, False). Nunca levanta: erro = comportamento de hoje.

    Escopo = o da adoção (post_da_familia, mutexes_de_adocao): com destino
    declarado (FAMILIA_OUTRO_DESTINO) ou container de live (Frente LIVE),
    a autoridade é outra e a regra nem olha."""
    if destinos or container:
        return familia_hoje, False
    plat = cupom_lancamento.candidato(ofertas)
    rajada = config.CUPOM_RAJADA_S.get(plat) if plat else None
    if rajada is None:
        return familia_hoje, False
    ativo = config.CUPOM_MODO == "ATIVO"
    try:
        agora = time.time() if agora is None else agora
        superior = float(config.CUPOM_LIMITE_SUPERIOR_S)
        chat = str(chat)
        # Vivos = a régua de db_overlap_posts (janela aberta, não fundido).
        # A família de hoje de um candidato só-`cupb` está sempre aqui
        # (casou por âncora `cupb` ou foi adotada desta lista); se não
        # estiver, a decisão é MANTER (familia_fora_da_regra).
        ids = db_posts_vivos_com_prefixo(prefixo_cupom_sem_codigo(plat))
        if familia_hoje is not None:
            # Com família, classificar só julga o post da família.
            ids = [familia_hoje] if familia_hoje in ids else []
        vivos = []
        for mid in ids:
            est = db_get_post(mid)
            if not est:
                continue
            nascimento = float(est.get("janela_fim") or 0.0) - VIDA_OFERTA_S
            fontes = frozenset(str(o) for o, _m in db_origens_do_post(mid))
            if familia_hoje is None and not cupom_lancamento.pode_mudar(
                    chat, agora, nascimento, fontes, superior):
                continue
            vivos.append(cupom_lancamento.PostVivo(
                mid, cupom_lancamento.perfil(est.get("texto") or "", plat),
                nascimento, fontes))
        if not vivos:
            # Nenhum post que possa mudar a decisão (ex.: a 1ª mensagem de
            # todo lançamento): MANTER, sem calcular perfil nenhum.
            return familia_hoje, False
        c = cupom_lancamento.perfil(texto, plat)
        d = cupom_lancamento.classificar(
            c, chat, agora, vivos, familia_hoje, float(rajada), superior)
        if d.acao == cupom_lancamento.MANTER:
            return familia_hoje, False
        if (d.acao == cupom_lancamento.JUNTA and d.post != familia_hoje
                and numeros_em_conflito(texto, (db_get_post(d.post) or {})
                                        .get("texto") or "", plat)):
            # [Identidade numérica] o mesmo lançamento pelo tempo e pela
            # régua da Frente M, mas a categoria (ou outro campo declarado
            # dos dois lados) diverge: "20% OFF em Moda" × "20% OFF em
            # Casa". Na dúvida, não funde — a família é a de hoje.
            log_out.info(
                f"🧬 [VALOR_DIFERENTE] msg=({chat},{msg_id}) post:{d.post} "
                f"— lançamento recusado: benefícios em conflito")
            return familia_hoje, False
        # O registro fica DENTRO da guarda: em SOMBRA, nem uma falha ao
        # escrever a linha pode mudar a publicação.
        _registrar_lancamento(d, ativo, chat, msg_id, ofertas, familia_hoje,
                              vivos, c)
    except Exception as e:
        log_out.error(f"❌ [CUPOM_LANCAMENTO] {type(e).__name__}")
        return familia_hoje, False
    if not ativo:
        return familia_hoje, False
    if d.acao == cupom_lancamento.JUNTA:
        return d.post, True
    if d.acao == cupom_lancamento.NOVA:
        return None, True
    return familia_hoje, False


def _registrar_lancamento(d, ativo: bool, chat, msg_id, ofertas,
                          familia_hoje, vivos, c) -> None:
    """Uma linha estável por desvio ou dúvida. Sem URL e sem texto: só
    ids, Δ, fontes, nomes e benefícios."""
    sufixo = "" if ativo else "_SOMBRA"
    marca = {cupom_lancamento.JUNTA: f"CUPOM_ENCONTRO{sufixo}",
             cupom_lancamento.NOVA: f"CUPOM_LIBERACAO{sufixo}",
             cupom_lancamento.INCERTO: "CUPOM_INCERTO"}[d.acao]
    p = next((v for v in vivos if v.msg_id == d.post), None)
    delta = f"{d.delta_s / 60:.1f}min" if d.delta_s is not None else "-"
    hoje = f"post:{familia_hoje}" if familia_hoje is not None else "post_novo"
    log_out.info(
        f"🎟 [{marca}] msg=({chat},{msg_id}) post:{d.post} motivo={d.motivo}"
        f" Δ={delta} mesma_fonte={'sim' if d.mesma_fonte else 'nao'}"
        f" hoje={hoje} chaves={sorted(ofertas)}"
        f" nome=({c.nome or '-'}|{p.perfil.nome if p and p.perfil.nome else '-'})"
        f" pct=({c.pct or '-'}|{p.perfil.pct if p and p.perfil.pct else '-'})"
        f" valores=({','.join(sorted(c.valores)) or '-'}"
        f"|{','.join(sorted(p.perfil.valores)) if p and p.perfil.valores else '-'})"
        f" lembrete={'sim' if c.lembrete else 'nao'}"
        f" fontes_post={sorted(p.fontes) if p else []}"
        f" produto_no_post={'sim' if _tem_produto(d.post) else 'nao'}")


# ─────────────────────────────────────────────────────────────────
# ENCONTRO POR DESTINO — cupom sem código × evento da MESMA página
#
# Incidente 06–10/11 (Shopee Figurinhas, posts 35161×35162, 35393×35397,
# 35541×35542, 35951×35957): a mesma campanha, com o MESMO link publicado,
# saiu duas vezes por noite. "🚨 NOVA CHANCE! SHOPEE FIGURINHAS" (Fada) é
# evento — identidade `url|<página>`; "Shopee Figurinhas, ganhe cupons de
# até R$ 100 OFF" (Promotom) é cupom sem código — identidade `cupb|<tema>`,
# que nunca leva a página. As duas identidades são certas para a sua
# natureza, e a natureza depende de como cada fonte escreve o título; o
# que não muda entre as fontes é a PÁGINA e o BENEFÍCIO.
#
# A matriz de encontro entre ofertas sem produto e sem código tinha uma
# casa vazia:
#   cupom sem código × cupom sem código → lançamento (Frente M, acima);
#   evento × evento                      → a âncora `url|<página>`;
#   cupom sem código × evento            → NADA — esta regra.
# Regra (genérica, sem plataforma e sem vocabulário): mensagem NOVA sem
# família, de um dos dois lados, e post vivo do OUTRO lado com
#   · a MESMA página (o link canônico que a normalização derivou);
#   · o MESMO lançamento pela régua da Frente M (compativeis == "igual":
#     benefício igual e nenhum nome em conflito);
#   · fonte DIFERENTE (mensagem nova da mesma fonte é liberação nova);
#   · nenhuma âncora forte no post; não apagado pelo dono;
# → o post é a família. Mais de um → ninguém (na dúvida, não funde). Só
# a página não basta: o mesmo link de resgate serve campanhas diferentes
# (posts 35646 e 35650 de 09/11 exibem o mesmo). Só o benefício também
# não: campanhas diferentes têm o mesmo valor. Sem benefício declarado
# dos dois lados, nada muda. Página que é container (live) é da Frente
# LIVE; destino declarado tem autoridade própria.
#
# Para o post de cupom sem código ser encontrado pela página, ele EXIBE o
# fato `<plat>|link|<página>` (como o post da live exibe o container). Não
# é âncora: nenhuma mensagem emite essa espécie, então ela nunca casa por
# sobreposição — só esta regra a consulta. A composição exibida já segue o
# post na evolução, substituição, renascimento e fusão.
# ─────────────────────────────────────────────────────────────────
def chave_link(plat: str, url: str) -> str:
    """Fato `<plat>|link|<url>`: o link que o post de cupom sem código EXIBE."""
    return f"{plat}|link|{url}"


def eh_chave_link(chave: str) -> bool:
    partes = (chave or "").split("|", 2)
    return len(partes) == 3 and partes[1] == "link" and bool(partes[2])


def _eh_chave_codigo(chave: str) -> bool:
    partes = (chave or "").split("|", 2)
    return len(partes) == 3 and partes[1] == "cup" and bool(partes[2])


def _lado_do_destino(ofertas, ancora: str, destinos: tuple = (),
                     container: str = "") -> str:
    """"cupom" (só cupom sem código da plataforma) | "codigo" (só cupons COM
    código) | "evento" (só a âncora da própria página) | "" (fora da regra).

    [Destino comum] O cupom com código entra pelo MESMO caminho: "🚨 Novo
    Cupom Amazon R$100 OFF acima de R$999 BLACK100OFF" (Fada 18688) e "Ganhe
    R$ 100 em compras acima de R$ 999" (Promotom 114559) apontam a MESMA
    página PSP e saíram em dois posts (18/11; o dono apagou um). `ancora`
    é a página que a mensagem EXIBE — vazia quando o link é de um produto
    (o produto-veículo de um cupom nunca é a página da campanha)."""
    ofs = set(ofertas or ())
    if not ofs or not ancora or destinos or container:
        return ""
    plat = next(iter(ofs)).split("|", 1)[0]
    url = f"{plat}|url|{ancora}"
    if eh_chave_container(url):
        return ""
    # O evento sem página própria só entra com a VITRINE explícita: o
    # destino exibido é a raiz (identidade de texto sozinha não prova isso).
    if ofs == {url} or (_so_texto(ofs, plat) and eh_pagina_raiz(ancora)):
        return "evento"
    if cupom_lancamento.candidato(ofs) == plat:
        return "cupom"
    if all(_eh_chave_codigo(k) and k.split("|", 1)[0] == plat for k in ofs):
        return "codigo"
    return ""


def _so_texto(ofs, plat: str) -> bool:
    """[Destino comum] Identidade só de TEXTO (`<plat>|txt|…`): o evento
    sem página própria — o link dele leva só à raiz do domínio, que nunca
    é identidade (normalizacao_identidade.derivar_pagina_raiz)."""
    return len(ofs) == 1 and next(iter(ofs)).startswith(f"{plat}|txt|")


def link_exibido(ofertas, ancora: str, destinos: tuple = (),
                 container: str = "") -> str:
    """O fato de link que a mensagem faz o post EXIBIR, ou "". O lado
    cupom (sem ou com código) exibe `link|<página>`. O evento ancorado na
    página já a tem na própria identidade (`url|<página>`); o evento SEM
    página própria (identidade de texto, 1º link na raiz) exibe o mesmo
    `url|<raiz>` como FATO — é o que a ponte procura — sem que a raiz vire
    identidade: nenhuma mensagem tem `url|<raiz>` nas ofertas, então a
    família nunca casa por ela; só a ponte, com prova (benefício provado
    igual, ou título equivalente sem benefício que o contradiga)."""
    lado = _lado_do_destino(ofertas, ancora, destinos, container)
    plat = next(iter(ofertas)).split("|", 1)[0] if ofertas else ""
    if lado in ("cupom", "codigo"):
        return chave_link(plat, ancora)
    if lado == "evento" and _so_texto(set(ofertas), plat):
        return f"{plat}|url|{ancora}"
    return ""


# A PROVA que achou o post no encontro por destino. Quem chama não perde
# o tipo: só a prova por benefício autoriza herdar âncora de dono encerrado
# (publicacao → absorver), nunca a prova por título.
PROVA_BENEFICIO = "beneficio"
PROVA_TITULO = "titulo"


def encontro_por_destino(ofertas, ancora: str, texto: str, chat, msg_id,
                         destinos: tuple = (), container: str = ""):
    """(post, prova) — post vivo do OUTRO lado, mesma página e mesmo
    lançamento, e a prova que o achou (PROVA_BENEFICIO | PROVA_TITULO) — ou
    None. Só para mensagem NOVA sem família (quem chama garante). Nunca
    levanta: erro = comportamento de hoje (post novo)."""
    lado = _lado_do_destino(ofertas, ancora, destinos, container)
    if not lado:
        return None
    plat = next(iter(ofertas)).split("|", 1)[0]
    procura = (f"{plat}|url|{ancora}" if lado in ("cupom", "codigo")
               else chave_link(plat, ancora))
    # Prova exigida por busca: o lado oposto prova pelo BENEFÍCIO igual.
    # [Destino comum] O evento sem página própria (identidade de texto,
    # destino na raiz = vitrine) também encontra o OUTRO evento da mesma
    # vitrine, e aí a prova é o TÍTULO — a régua do container da live
    # (mesmo_titulo): "COMEÇOU! Black Friday Amazon" (Fada 18712) ×
    # "COMEÇOU! Black Friday Amazon" (Samuel 128470) juntam; "Caça ao
    # Tesouro Prime" × "Nova Roleta Amazon" nunca. Cupom nunca junta por
    # título ("Cupom Amazon" é genérico): só pela chave e pelo benefício.
    # O lado "evento" de identidade de texto só existe na VITRINE (a raiz
    # verificada em _lado_do_destino, o ponto único dessa decisão).
    buscas = [(procura, PROVA_BENEFICIO)]
    if lado == "evento" and _so_texto(set(ofertas), plat):
        buscas.append((f"{plat}|url|{ancora}", PROVA_TITULO))
    try:
        chat = str(chat)
        c = None
        aceitos, provas = [], {}
        for chave, prova in buscas:
            for mid, _n in db_overlap_posts([chave]):
                if mid in provas:
                    continue
                est = db_get_post(mid) or {}
                if est.get("delete_status"):
                    continue              # apagado pelo dono: nunca é escolhido
                chaves = set(db_ofertas_de_post(mid)) | db_exibida(mid)
                if {k for k in fortes(chaves) if not _eh_chave_codigo(k)}:
                    continue              # identidade forte além do código
                                          # (produto, destino declarado)
                if chat in {str(o) for o, _m in db_origens_do_post(mid)}:
                    continue              # mesma fonte: liberação nova
                if lado == "codigo" and not (
                        {k for k in chaves if _eh_chave_codigo(k)} <= set(ofertas)):
                    continue              # código diferente: o código é a
                                          # identidade — nunca junta pela página
                if prova == PROVA_TITULO and not mesmo_titulo(
                        texto or "", est.get("texto") or ""):
                    continue
                # D.5 (Frente M): o perfil só é calculado quando há post que
                # pode mudar a decisão — nunca para a mensagem sem par.
                if c is None:
                    c = cupom_lancamento.perfil(texto or "", plat)
                p = cupom_lancamento.perfil(est.get("texto") or "", plat)
                regua = cupom_lancamento.compativeis(c, p)
                # Benefício: só o igual PROVADO junta. Título: o título
                # prova a campanha, mas nunca por cima do benefício — as
                # fontes reciclam o título ("Caça ao Tesouro Prime
                # (Selecionados)" em 13 e 14/11) e o que separa duas edições
                # é o benefício (R$20/R$60 × R$50/R$250). Os DOIS declaram
                # benefício → só o igual (conflito separa; dúvida da leitura
                # também separa, a régua do E4). Só quando um lado não
                # declara benefício nenhum o título decide sozinho.
                um_sem_beneficio = not (c.tem_beneficio and p.tem_beneficio)
                if numeros_em_conflito(texto or "", est.get("texto") or "", plat):
                    continue              # [Identidade numérica] campo
                                          # declarado diferente dos dois lados
                if regua == "igual" or (prova == PROVA_TITULO
                                        and regua == "compativel"
                                        and um_sem_beneficio):
                    provas[mid] = prova
                    aceitos.append(mid)
    except Exception as e:
        log_out.error(f"❌ [DESTINO_ENCONTRO] {type(e).__name__}")
        return None
    if len(aceitos) > 1:
        log_out.info(
            f"🧬 [DESTINO_ENCONTRO_AMBIGUO] msg=({chat},{msg_id}) lado={lado}"
            f" posts={aceitos} — mesma página e mesmo lançamento; nenhum é"
            f" escolhido")
        return None
    if not aceitos:
        return None
    prova = provas[aceitos[0]]
    if prova == PROVA_TITULO:
        log_out.info(
            f"🧬 [DESTINO_ENCONTRO] msg=({chat},{msg_id}) post:{aceitos[0]}"
            f" lado=evento prova=titulo vitrine={ancora}"
            f" valores={','.join(sorted(c.valores)) or '-'}"
            f" — mesma vitrine, mesmo título, benefício sem conflito, outra fonte")
        return aceitos[0], prova
    log_out.info(
        f"🧬 [DESTINO_ENCONTRO] msg=({chat},{msg_id}) post:{aceitos[0]}"
        f" lado={lado} chaves={sorted(ofertas) if lado == 'cupom' else 'url'}"
        f" nome={c.nome or '-'} pct={c.pct or '-'}"
        f" valores={','.join(sorted(c.valores)) or '-'}"
        f" — mesma página, mesmo lançamento, outra fonte")
    return aceitos[0], prova


# ─────────────────────────────────────────────────────────────────
# [Código declarado] CUPOM SEM CRASE × CÓDIGO QUE OUTRA FONTE DECLAROU
#
# Caso real (20/11, 22:22 BRT, logs da Railway):
#   Promotom 114979 "Cupom Amazon Primeira Compra ⏎ 50% OFF em R$ 80,
#     limite de R$ 50 OFF: TORCIDA50" — SEM crase (codes=0) → âncora
#     `amazon|cupb|primeira_compra` → post 39773.
#   Samuel 128677, 5 s depois, o MESMO cupom COM crase → `amazon|cup|
#     TORCIDA50` → post 39774. Fada 18739 (com crase) entrou no 39774.
#   O Promotom só pôs a crase 1h04m depois (EDIT_ANTIGO: ignorada).
#   As âncoras nunca se tocaram: o cupom saiu DUPLICADO até o dono apagar.
#
# Sem crase não há cupom (utils.cupom, doutrina de evidência) — e
# continua não havendo: a mensagem sem crase NÃO ganha `cup|`. O que ela
# ganha é um FATO exibido, `<plat>|cupt|<COD>` (código escrito em posição
# de item de cupom: "<valor>…: COD"), que nunca é âncora — nenhuma
# mensagem o emite nas ofertas; só esta regra o consulta, como o
# `link|` do encontro por destino.
#
# A prova do encontro é cruzada e completa, nas DUAS ordens:
#   · OUTRA fonte DECLAROU o código (T0, `<plat>|cup|COD`) num post vivo;
#   · o código está ESCRITO, em posição de item, no outro lado;
#   · o BENEFÍCIO é o mesmo (régua da Frente M: só "igual");
#   · os dois são SÓ cupom da mesma plataforma (produto, destino, live,
#     url: fora — post de produto nunca vira cupom);
#   · nenhum código em conflito (o que um lado declara o outro menciona);
#   · outra fonte; um único candidato (dois → nenhum).
# Falsas crases reais (`MAIS`, `SIGA`, `PRODUTOS`, `GARANTIDO`) não
# passam: não ocupam posição de código numa linha de desconto e o
# benefício não bate.
# ─────────────────────────────────────────────────────────────────
def chave_codigo_no_texto(plat: str, codigo: str) -> str:
    """Fato `<plat>|cupt|<COD>`: código escrito, sem crase, que o post EXIBE."""
    return f"{plat}|cupt|{str(codigo).upper()}"


def eh_chave_codigo_no_texto(chave: str) -> bool:
    partes = (chave or "").split("|", 2)
    return len(partes) == 3 and partes[1] == "cupt" and bool(partes[2])


def _so_cupom(chaves) -> str:
    """Plataforma quando TODAS as chaves são cupom (`cup`/`cupb`) de uma
    plataforma só; senão "". Os fatos exibidos (`link|`, `cupt|`) não
    contam."""
    plat = ""
    for k in chaves or ():
        if eh_chave_link(k) or eh_chave_codigo_no_texto(k):
            continue
        partes = (k or "").split("|", 2)
        if len(partes) != 3 or partes[1] not in ("cup", "cupb") or not partes[2]:
            return ""
        if plat and partes[0] != plat:
            return ""
        plat = partes[0]
    return plat


def codigos_no_texto(ofertas, texto: str, declarados=()) -> list:
    """Os fatos `cupt|` desta mensagem: códigos ESCRITOS sem crase, em
    posição de item de cupom. Só para mensagem que é só cupom de uma
    plataforma; vazio fora disso (produto, live, destino…)."""
    plat = _so_cupom(ofertas)
    if not plat:
        return []
    return [chave_codigo_no_texto(plat, c)
            for c in codigos_em_posicao_de_item(texto, declarados)]


def _codigos(chaves, especie: str) -> set:
    return {k.split("|", 2)[2].upper() for k in chaves or ()
            if (k or "").count("|") >= 2 and k.split("|", 2)[1] == especie}


def encontro_por_codigo(ofertas, fatos_texto, texto: str, chat, msg_id,
                        destinos: tuple = (), container: str = ""):
    """Post vivo, de OUTRA fonte, que é o mesmo cupom provado pelo código
    — declarado (crase) de um lado, escrito sem crase do outro — e pelo
    benefício igual; ou None. Só para mensagem NOVA sem família (quem
    chama garante). Nunca levanta: erro = comportamento de hoje."""
    plat = _so_cupom(ofertas)
    if not plat or destinos or container:
        return None
    declara = _codigos(ofertas, "cup")
    escreve = _codigos(fatos_texto, "cupt")
    # Declarado aqui → procura quem o ESCREVEU; escrito aqui → procura
    # quem o DECLAROU.
    buscas = ([(chave_codigo_no_texto(plat, c), c, "declarado") for c in sorted(declara)]
              + [(f"{plat}|cup|{c}", c, "escrito") for c in sorted(escreve)])
    if not buscas:
        return None
    try:
        chat = str(chat)
        meu = None
        aceitos = {}
        for chave, cod, lado in buscas:
            for mid, _n in db_overlap_posts([chave]):
                if mid in aceitos:
                    continue
                est = db_get_post(mid) or {}
                if est.get("delete_status"):
                    continue              # apagado pelo dono: nunca é escolhido
                chaves = set(db_ofertas_de_post(mid)) | db_exibida(mid)
                if _so_cupom(chaves) != plat:
                    continue              # produto, destino, live, url…: fora
                if chat in {str(o) for o, _m in db_origens_do_post(mid)}:
                    continue              # mesma fonte: liberação nova
                ele_declara = _codigos(chaves, "cup")
                ele_escreve = _codigos(chaves, "cupt")
                if (declara | escreve) != (ele_declara | ele_escreve):
                    # Os códigos MENCIONADOS (declarados ou escritos) têm de
                    # ser os mesmos dos dois lados: código que um lado tem e
                    # o outro não menciona é outro cupom. Antes só os
                    # declarados eram cobrados, e a mensagem que escreve DOIS
                    # códigos ("…: TORCIDA50 ⏎ …: OUTRO20", sem crase)
                    # entrava no post que declara só um — o segundo cupom
                    # sumia do canal. A igualdade (e não a inclusão) deixa o
                    # resultado independente da ordem de chegada.
                    continue
                if meu is None:
                    meu = cupom_lancamento.perfil(texto or "", plat)
                outro = cupom_lancamento.perfil(est.get("texto") or "", plat)
                if cupom_lancamento.compativeis(meu, outro) != "igual":
                    continue              # benefício diferente ou em dúvida
                aceitos[mid] = (cod, lado)
    except Exception as e:
        log_out.error(f"❌ [CODIGO_ENCONTRO] {type(e).__name__}")
        return None
    if len(aceitos) > 1:
        log_out.info(
            f"🧬 [CODIGO_ENCONTRO_AMBIGUO] msg=({chat},{msg_id}) posts="
            f"{sorted(aceitos)} — mesmo código e benefício; nenhum é escolhido")
        return None
    if not aceitos:
        return None
    mid, (cod, lado) = next(iter(aceitos.items()))
    log_out.info(
        f"🧬 [CODIGO_ENCONTRO] msg=({chat},{msg_id}) post:{mid} codigo={cod}"
        f" aqui={lado} — o mesmo cupom: código declarado por uma fonte e"
        f" escrito pela outra, benefício igual")
    return mid


# ─────────────────────────────────────────────────────────────────
# [Frente 8] CONSOLIDAÇÃO ESTRUTURAL — regra PURA (sem banco, sem relógio)
#
# Quem decide se uma escrita cria duplicidade é pipeline.convergencia;
# as regras que ela aplica moram aqui, puras e testáveis.
#
# VOCABULÁRIO
#   fortes(post)     âncoras FORTES que o post EXIBE: produto exato,
#                    cupom com código, destino declarado. Nunca o que
#                    foi só aprendido, nunca a imagem, nunca campanha/
#                    cashback/url/texto.
#   estrutura(post)  as fortes que dizem O QUE a oferta é. Com destino
#                    declarado, o código é ATRIBUTO (Frente 7B): duas
#                    listas diferentes com o mesmo código não são a
#                    mesma oferta; o `/sec/` sem destino continua contido
#                    na lista que traz o código.
#   duplicidade      estrutura(X) ∩ fortes(Y) ≠ ∅ entre dois posts vivos.
#
# P1 e P2 são ofertas DIFERENTES (mesma loja não prova nada). O que se
# funde são POSTS: um post sai quando TUDO o que ele representa continua
# exibido por sobreviventes reais. Nada é inventado, nada some.
# ─────────────────────────────────────────────────────────────────
IGUAL, AMPLIA, REDUZ, PARCIAL = "IGUAL", "AMPLIA", "REDUZ", "PARCIAL"


def fortes(chaves) -> frozenset:
    """Âncoras fortes de um conjunto de chaves."""
    return frozenset(k for k in (chaves or ()) if eh_chave_forte(k))


def estrutura(chaves) -> frozenset:
    """Identidade estrutural: as fortes, sem os códigos quando há destino
    declarado (neste caso o código é atributo da lista)."""
    f = fortes(chaves)
    if any(eh_chave_destino(k) for k in f):
        return frozenset(k for k in f if eh_chave_destino(k)
                         or k.split("|", 2)[1:2] != ["cup"])
    return f


def relacao_composicao(candidato, alvo):
    """Composição do candidato em relação ao que o alvo EXIBE:
    IGUAL | AMPLIA | REDUZ | PARCIAL — ou None quando um dos lados não
    tem composição forte (legado, só fracas): comportamento de sempre,
    decidido por score.

    Mesma régua da consolidação (cobertura de ESTRUTURA por FORTES):
      perde = alguma estrutura do alvo não seria mais exibida;
      ganha = o candidato traz estrutura que o alvo não exibe.
    Para produtos e cupons sem destino é a comparação de conjuntos
    (⊋ / ⊊ / parcial). Em lista (destino declarado) o código é
    atributo (Frente 7B): a mesma lista com outro código é IGUAL e o
    score decide; a lista que chega sobre o `/sec/` do mesmo código
    AMPLIA."""
    c, a = fortes(candidato), fortes(alvo)
    if not c or not a:
        return None
    perde = not estrutura(a) <= c
    ganha = not estrutura(c) <= a
    if perde and ganha:
        return PARCIAL
    if perde:
        return REDUZ
    if ganha:
        return AMPLIA
    return IGUAL


@dataclass
class Plano:
    """Resultado da consolidação: quem sai, para quem vai cada âncora e
    que duplicidade sobra sem solução real."""
    fusoes: list = field(default_factory=list)     # [(perdedor, principal, {chave: dono})]
    conflitos: list = field(default_factory=list)  # [(x, y, frozenset(compartilhadas))]

    def envolve(self, mid) -> bool:
        return any(mid in (x, y) for x, y, _ in self.conflitos)


def _duplica(ex, fx, ey, fy) -> frozenset:
    return (ex & fy) | (ey & fx)


def plano_fusao(escrito: int, composicoes: dict, scores: dict | None = None):
    """Decide a consolidação de um grupo de posts vivos.

    `composicoes` = {msg_id: chaves EXIBIDAS}; `scores` = {msg_id: score
    do texto publicado}. `escrito` é o post que acabou (ou vai acabar) de
    exibir conteúdo novo. PURA.

    Retirada GULOSA e DETERMINÍSTICA, do menos ao mais prioritário:
      prioridade de FICAR = (|fortes|, score, é o escrito, −msg_id)
        · estrutura primeiro (quem exibe mais não perde para quem exibe
          menos — nenhum produto some);
        · score só desempata composições do mesmo tamanho (autoridade de
          texto entre conteúdos que representam a mesma coisa).
      um post SAI quando toda a sua estrutura continua exibida pelos que
      ficam (cobertura real, inclusive por mais de um sobrevivente).
    Cada âncora forte do que sai vai para um sobrevivente que a EXIBE;
    a origem vai para o principal (o que mais o cobre).
    O que sobra duplicado sem ninguém redundante é CONFLITO — nunca
    resolvido apagando conteúdo exclusivo."""
    scores = scores or {}
    f = {m: fortes(c) for m, c in (composicoes or {}).items()}
    f = {m: s for m, s in f.items() if s}
    e = {m: estrutura(s) for m, s in f.items()}
    plano = Plano()
    if escrito not in f:
        return plano

    def prio(m):
        return (len(f[m]), scores.get(m, 0), m == escrito, -m)

    vivos = set(f)
    principal = {}
    for m in sorted(f, key=prio):
        outros = vivos - {m}
        if not outros:
            continue
        exibido = frozenset().union(*(f[x] for x in outros))
        if e[m] <= exibido:
            principal[m] = max(outros, key=lambda x: (len(e[m] & f[x]), prio(x)))
            vivos.discard(m)

    def final(m):
        seen = set()
        while m in principal and m not in seen:
            seen.add(m)
            m = principal[m]
        return m

    for m in sorted(principal, key=prio):
        p = final(m)
        donos = {}
        for k in f[m]:
            if k in f[p]:
                donos[k] = p
            else:
                quem = sorted(x for x in vivos if k in f[x])
                donos[k] = quem[0] if quem else p
        plano.fusoes.append((m, p, donos))

    for x in sorted(vivos):
        for y in sorted(vivos):
            if x < y:
                d = _duplica(e[x], f[x], e[y], f[y])
                if d:
                    plano.conflitos.append((x, y, d))
    return plano
