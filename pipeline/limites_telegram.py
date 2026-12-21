"""LIMITES DO TELEGRAM para a publicação nova: a legenda que a conta pode
mandar e o texto que cabe numa mensagem.

A CONTA DE PRODUÇÃO É COMUM (decisão do dono, 21/12/2026): não há Premium,
nem consulta de assinatura, nem 4096 de legenda. O limite é o que o
Telegram publica para a conta comum, com a unidade que CADA FONTE declara:

  1. help.getAppConfig → caption_length_limit_default — "UTF-8 length":
     medido em BYTES UTF-8 do texto final;
  2. sem ele, help.getConfig → caption_length_max — "UTF-8 codepoints":
     medido em CODE POINTS do texto final;
  3. sem nenhum dos dois: 1024, medido em BYTES (o mais conservador —
     bytes nunca são menos que code points).

Guardado 6 h quando veio do Telegram; 5 min quando caiu no 1024 (tenta de
novo logo). Prazo de 10 s por consulta. O log diz só o limite, a unidade e a
fonte. A rede de segurança fica na saída: se o Telegram ainda assim
responder que a legenda é longa demais, o post sai só texto.

MEDIDA — sempre sobre o texto FINAL: o markdown já interpretado pelo próprio
Telethon (parse_mode="md"), que é o que o Telegram recebe.
  · mensagem de texto: até 4096 CARACTERES (code points) e até 35.000 bytes
    UTF-8 (o limite documentado pelo Telethon em send_message), e até 100
    entidades por mensagem (o padrão do Telethon para dividir);
  · as entidades do Telethon contam em unidades UTF-16: os DESLOCAMENTOS
    continuam em UTF-16, a contagem de caracteres é em code points.

DIVISÃO do texto que não cabe numa mensagem (dividir): nada se perde — as
partes, juntas, têm todo o conteúdo, na ordem (só o espaço em branco do ponto
de corte vira a separação entre mensagens); a formatação acompanha (a
entidade que atravessa o corte vira uma por parte); o corte é no último fim
de linha, senão no último espaço, senão entre dois caracteres — e NUNCA
dentro de um caractere composto: bandeira (par de indicadores regionais e
bandeira por tags), keycap, sequência com ZWJ, tom de pele, seletor de
variação, acento combinante, CR+LF.
"""
from __future__ import annotations

import asyncio
import copy
import time
import unicodedata
from typing import List, NamedTuple, Optional, Tuple

from logger import log_sys

LEGENDA_PADRAO = 1024        # sem resposta do Telegram (em bytes: conservador)
TEXTO_MAX_CARACTERES = 4096  # mensagem de texto: code points
TEXTO_MAX_BYTES = 35000      # mensagem de texto: bytes UTF-8 (Telethon)
MAX_ENTIDADES = 100          # entidades por mensagem (padrão do Telethon)

BYTES = "bytes_utf8"         # a unidade do app config ("UTF-8 length") e do 1024
CODEPOINTS = "codepoints"    # a unidade do help.getConfig ("UTF-8 codepoints")

_TTL_S = 6 * 3600.0          # limite vindo do Telegram vale por 6 h
_TTL_PADRAO_S = 300.0        # caiu no 1024: nova consulta em 5 min
_TIMEOUT_S = 10.0            # por chamada ao Telegram

__all__ = ["LEGENDA_PADRAO", "TEXTO_MAX_CARACTERES", "TEXTO_MAX_BYTES",
           "MAX_ENTIDADES", "BYTES", "CODEPOINTS", "Limite", "limite_da_conta",
           "limite_legenda", "tamanho", "analisar", "bytes_utf8",
           "unidades_utf16", "cabe_numa_mensagem", "dividir"]


class Limite(NamedTuple):
    """O limite da legenda e a unidade em que ele é medido."""
    valor: int
    unidade: str
    fonte: str


# ─────────────────────────────────────────────────────────────────
# 1. Limite da legenda da conta comum
# ─────────────────────────────────────────────────────────────────
def _inteiro_valido(v) -> Optional[int]:
    """O número do Telegram (JsonNumber vem como float) como int, ou None."""
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    if isinstance(v, float) and not v.is_integer():
        return None
    n = int(v)
    return n if 1 <= n <= 100_000 else None


def limite_da_conta(app_config: Optional[dict], caption_length_max=None) -> Limite:
    """PURA. O limite da legenda da conta comum: o caption_length_limit_default
    do app config (bytes), senão o caption_length_max do config (code
    points), senão 1024 (bytes). Nunca lê chave de Premium."""
    v = _inteiro_valido((app_config or {}).get("caption_length_limit_default"))
    if v:
        return Limite(v, BYTES, "app_config")
    v = _inteiro_valido(caption_length_max)
    if v:
        return Limite(v, CODEPOINTS, "config")
    return Limite(LEGENDA_PADRAO, BYTES, "padrao")


def _json(valor):
    """JSONValue do Telegram (JsonObject, JsonArray, JsonNumber, JsonString,
    JsonBool, JsonNull) → objeto Python. Pelo NOME do tipo (sem importar o
    Telethon)."""
    nome = type(valor).__name__
    if nome == "JsonObject":
        return {getattr(i, "key", ""): _json(getattr(i, "value", None))
                for i in (getattr(valor, "value", None) or [])}
    if nome == "JsonArray":
        return [_json(i) for i in (getattr(valor, "value", None) or [])]
    if nome in ("JsonNumber", "JsonString", "JsonBool"):
        return getattr(valor, "value", None)
    return None


_GUARDADO = {"limite": None, "ate": 0.0}


def _resetar_para_teste() -> None:
    _GUARDADO.update(limite=None, ate=0.0)


async def _chamar(coro):
    return await asyncio.wait_for(coro, _TIMEOUT_S)


async def limite_legenda(client=None) -> Limite:
    """O limite da legenda da conta (guardado). Nunca levanta: na dúvida,
    1024 em bytes."""
    agora = time.monotonic()
    if _GUARDADO["limite"] is not None and agora < _GUARDADO["ate"]:
        return _GUARDADO["limite"]
    if client is None:
        from client import client
    app = cml = None
    try:
        from telethon.tl import functions
        r = await _chamar(client(functions.help.GetAppConfigRequest(hash=0)))
        app = _json(getattr(r, "config", None))
        app = app if isinstance(app, dict) else None
    except Exception as e:                              # noqa: BLE001
        log_sys.warning(f"⚠️ [LIMITE_LEGENDA] getAppConfig falhou: {type(e).__name__}")
    if not (app and _inteiro_valido(app.get("caption_length_limit_default"))):
        try:
            from telethon.tl import functions
            cfg = await _chamar(client(functions.help.GetConfigRequest()))
            cml = getattr(cfg, "caption_length_max", None)
        except Exception as e:                          # noqa: BLE001
            log_sys.warning(f"⚠️ [LIMITE_LEGENDA] getConfig falhou: {type(e).__name__}")
    limite = limite_da_conta(app, cml)
    anterior = _GUARDADO["limite"]
    _GUARDADO["limite"] = limite
    _GUARDADO["ate"] = agora + (_TTL_PADRAO_S if limite.fonte == "padrao" else _TTL_S)
    if limite != anterior:
        log_sys.info(f"🧾 [LIMITE_LEGENDA] limite={limite.valor} unidade={limite.unidade} "
                     f"fonte={limite.fonte}")
    return limite


def tamanho(texto: str, unidade: str) -> int:
    """O tamanho do texto FINAL na unidade do limite."""
    return len(texto) if unidade == CODEPOINTS else bytes_utf8(texto)


# ─────────────────────────────────────────────────────────────────
# 2. Medida do texto final
# ─────────────────────────────────────────────────────────────────
def analisar(texto: str):
    """(texto, entidades) EXATAMENTE como o Telethon manda com
    parse_mode="md" — o parser dele. None se o parser não estiver
    disponível (aí quem mede usa o markdown cru, que nunca é menor)."""
    try:
        from telethon.extensions import markdown
        return markdown.parse(texto)
    except Exception:                                   # noqa: BLE001
        return None


def bytes_utf8(texto: str) -> int:
    return len(texto.encode("utf-8"))


def unidades_utf16(texto: str) -> int:
    return len(texto.encode("utf-16-le")) // 2


def cabe_numa_mensagem(texto: str, entidades=None) -> bool:
    return (len(texto) <= TEXTO_MAX_CARACTERES
            and bytes_utf8(texto) <= TEXTO_MAX_BYTES
            and len(entidades or []) <= MAX_ENTIDADES)


# ─────────────────────────────────────────────────────────────────
# 3. Divisão do texto que não cabe numa mensagem
# ─────────────────────────────────────────────────────────────────
_ZWJ = "\u200d"


def _estende(c: str) -> bool:
    """Caractere que CONTINUA o anterior (não pode abrir uma parte): marca
    combinante, envolvente ou de espaçamento (Mn/Me/Mc — acento combinante,
    seletor de variação U+FE0F, keycap U+20E3), ZWJ, tom de pele
    (U+1F3FB–1F3FF) e tag de bandeira (U+E0020–E007F)."""
    o = ord(c)
    return (unicodedata.category(c) in ("Mn", "Me", "Mc") or c == _ZWJ
            or 0x1F3FB <= o <= 0x1F3FF or 0xE0020 <= o <= 0xE007F)


def _indicador_regional(c: str) -> bool:
    return 0x1F1E6 <= ord(c) <= 0x1F1FF


def _pode_cortar(cps: list, k: int) -> bool:
    """O corte ENTRE cps[k-1] e cps[k] não parte nenhum caractere composto."""
    if k <= 0 or k >= len(cps):
        return True
    a, b = cps[k - 1], cps[k]
    if a == "\r" and b == "\n":
        return False
    if _estende(b) or a == _ZWJ:
        return False
    if _indicador_regional(a) and _indicador_regional(b):
        n, j = 0, k - 1
        while j >= 0 and _indicador_regional(cps[j]):
            n += 1
            j -= 1
        return n % 2 == 0                 # bandeira = PAR de indicadores
    return True


def _com(ent, offset: int, length: int):
    novo = copy.copy(ent)
    novo.offset = offset
    novo.length = length
    return novo


def _aparar_pontas(texto: str, ents: list) -> Tuple[str, list]:
    """Tira o espaço em branco das pontas (o Telegram tira) e reposiciona as
    entidades, para nenhuma ficar deslocada."""
    ini = len(texto) - len(texto.lstrip())
    fim = len(texto.rstrip())
    if ini == 0 and fim == len(texto):
        return texto, ents
    desloc = unidades_utf16(texto[:ini])
    total = unidades_utf16(texto[ini:fim])
    out = []
    for e in ents:
        a = max(e.offset - desloc, 0)
        b = min(e.offset + e.length - desloc, total)
        if b > a:
            out.append(_com(e, a, b - a))
    return texto[ini:fim], out


def dividir(texto: str, entidades=None, *, limite_caracteres: int = TEXTO_MAX_CARACTERES,
            limite_bytes: int = TEXTO_MAX_BYTES,
            max_entidades: int = MAX_ENTIDADES) -> List[Tuple[str, list]]:
    """Partes (texto, entidades) que cabem, cada uma, numa mensagem: até
    `limite_caracteres` code points, `limite_bytes` bytes UTF-8 e
    `max_entidades` entidades. PURA. As entidades entram e saem em unidades
    UTF-16 (as do Telethon), reposicionadas por parte."""
    entidades = list(entidades or [])
    cps = list(texto)
    n = len(cps)
    pre16 = [0] * (n + 1)                # unidades UTF-16 antes do code point i
    pre8 = [0] * (n + 1)                 # bytes UTF-8 antes do code point i
    for i, c in enumerate(cps):
        pre16[i + 1] = pre16[i] + (2 if ord(c) > 0xFFFF else 1)
        pre8[i + 1] = pre8[i] + len(c.encode("utf-8"))

    def idx_de_16(u: int) -> int:        # menor índice de code point com pre16 >= u
        lo, hi = 0, n
        while lo < hi:
            m = (lo + hi) // 2
            if pre16[m] < u:
                lo = m + 1
            else:
                hi = m
        return lo

    partes = []
    s = 0
    while s < n:
        # maior fim e: cabe em caracteres, em bytes e no número de entidades
        e = min(n, s + limite_caracteres)
        while e > s and pre8[e] - pre8[s] > limite_bytes:
            e -= 1
        e = max(e, s + 1)        # sempre avança (um caractere maior que o limite: nunca trava)
        inicios = sorted(x.offset for x in entidades
                         if x.offset + x.length > pre16[s] and x.offset < pre16[e])
        if len(inicios) > max_entidades:
            e = max(s + 1, min(e, idx_de_16(max(inicios[max_entidades], pre16[s] + 1))))
        if e >= n:
            c = n
        else:
            def ultimo(cond, de):
                for k in range(e, de, -1):
                    if cond(cps[k - 1]) and _pode_cortar(cps, k):
                        return k
                return None
            meio = s + (e - s) // 2   # corte na 2ª metade da janela: nada de parte minúscula
            c = (ultimo(lambda ch: ch == "\n", meio) or ultimo(str.isspace, meio)
                 or ultimo(lambda ch: ch == "\n", s) or ultimo(str.isspace, s))
            if c is None:                             # entre dois caracteres
                c = next((k for k in range(e, s, -1) if _pode_cortar(cps, k)), e)
        a16, b16 = pre16[s], pre16[c]
        ents = []
        for x in entidades:
            ini = max(x.offset, a16)
            fim = min(x.offset + x.length, b16)
            if fim > ini:
                ents.append(_com(x, ini - a16, fim - ini))
        parte, ents = _aparar_pontas("".join(cps[s:c]), ents)
        if parte:
            partes.append((parte, ents))
        s = c
    return partes
