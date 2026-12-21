"""LIMITES DO TELEGRAM para a publicação nova: a legenda que a CONTA pode
mandar e o texto que cabe numa mensagem.

LEGENDA — depende da conta (pipeline.saida decide foto + legenda ou só texto)
------------------------------------------------------------------------------
  · `client.get_me()` diz se a sessão é bot e se é Premium;
  · os valores DINÂMICOS vêm do Telegram: `help.getAppConfig` traz
    caption_length_limit_default e caption_length_limit_premium (é lá que o
    Telegram publica as duas chaves); `help.getConfig` traz caption_length_max,
    usado como o padrão quando o app config não tem a chave;
  · sem valor dinâmico: comum 1024, Premium 4096;
  · bot, sessão que não se identifica ou Premium que não se confirma: 1024
    (conservador). Nunca se presume Premium.
O resultado fica guardado (6 h confirmado; 5 min quando não deu para
confirmar). O log diz só o tipo de conta, o limite e de onde veio — nunca
sessão, id, telefone, @ ou credencial.

MEDIDA — sempre sobre o texto FINAL: o markdown já interpretado pelo próprio
Telethon (parse_mode="md"), que é o que o Telegram recebe e conta.
  · legenda: bytes UTF-8 (pedido do dono: o Telegram conta code points,
    e bytes ≥ code points — a medida nunca deixa passar o que não cabe);
  · mensagem de texto: até 4096 unidades UTF-16 (≥ code points; é a unidade
    das entidades) E até 35.000 bytes UTF-8 (o limite documentado pelo
    Telethon em send_message) e até 100 entidades por mensagem.

DIVISÃO do texto que não cabe (dividir): nada se perde — as partes, juntas,
têm todo o conteúdo, na ordem (só o espaço em branco do ponto de corte vira
a separação entre mensagens); a formatação acompanha (a entidade que
atravessa o corte vira duas); o corte é no último fim de linha, senão no
último espaço, senão entre dois caracteres — nunca no meio de um emoji
(surrogate, ZWJ, seletor de variação, tom de pele) nem antes de um acento
combinante.
"""
from __future__ import annotations

import asyncio
import copy
import time
import unicodedata
from typing import List, Optional, Tuple

from logger import log_sys

LEGENDA_PADRAO = 1024        # conta comum (e o conservador)
LEGENDA_PREMIUM = 4096       # conta Premium, sem valor dinâmico
TEXTO_MAX_UNIDADES = 4096    # mensagem de texto: unidades UTF-16
TEXTO_MAX_BYTES = 35000      # mensagem de texto: bytes UTF-8 (Telethon)
MAX_ENTIDADES = 100          # entidades por mensagem (padrão do Telethon)

_TTL_S = 6 * 3600.0          # limite confirmado vale por 6 h
_TTL_INCERTO_S = 300.0       # sem confirmação: 1024 e nova consulta em 5 min
_TIMEOUT_S = 10.0            # por chamada ao Telegram

__all__ = ["LEGENDA_PADRAO", "LEGENDA_PREMIUM", "TEXTO_MAX_UNIDADES",
           "TEXTO_MAX_BYTES", "MAX_ENTIDADES", "limite_da_conta",
           "limite_legenda", "analisar", "bytes_utf8", "unidades_utf16",
           "cabe_numa_mensagem", "dividir"]


# ─────────────────────────────────────────────────────────────────
# 1. Limite da legenda pela conta
# ─────────────────────────────────────────────────────────────────
def _inteiro_valido(v) -> Optional[int]:
    """O número do Telegram (JsonNumber vem como float) como int, ou None."""
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    if isinstance(v, float) and not v.is_integer():
        return None
    n = int(v)
    return n if 1 <= n <= 100_000 else None


def limite_da_conta(me, app_config: Optional[dict],
                    caption_length_max=None) -> Tuple[int, str, str]:
    """PURA. (limite em bytes, conta, fonte) a partir do que o Telegram
    respondeu. `me` é o User de get_me() (None = não respondeu);
    `app_config` o dict de help.getAppConfig; `caption_length_max` o campo
    de help.getConfig."""
    if me is None:
        return LEGENDA_PADRAO, "desconhecida", "conservador"
    if getattr(me, "bot", False) is True:
        return LEGENDA_PADRAO, "bot", "conservador"
    premium = getattr(me, "premium", None)
    app = app_config or {}
    if premium is True:
        v = _inteiro_valido(app.get("caption_length_limit_premium"))
        return (v, "premium", "app_config") if v else (LEGENDA_PREMIUM, "premium", "padrao")
    if premium is False:
        # O User do servidor traz `premium` sempre como bool (Telethon 1.45:
        # bool(flags & 1<<28)): False é conta comum CONFIRMADA. None (não
        # veio) não confirma nada: cai no conservador abaixo.
        v = _inteiro_valido(app.get("caption_length_limit_default"))
        if v:
            return v, "comum", "app_config"
        v = _inteiro_valido(caption_length_max)
        if v:
            return v, "comum", "config"
        return LEGENDA_PADRAO, "comum", "padrao"
    return LEGENDA_PADRAO, "desconhecida", "conservador"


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


_CACHE = {"limite": None, "ate": 0.0, "rotulo": None}


def _resetar_para_teste() -> None:
    _CACHE.update(limite=None, ate=0.0, rotulo=None)


async def _chamar(coro):
    return await asyncio.wait_for(coro, _TIMEOUT_S)


async def limite_legenda(client=None) -> int:
    """O limite da legenda (bytes UTF-8) da conta desta sessão. Guardado;
    nunca levanta: na dúvida, 1024."""
    agora = time.monotonic()
    if _CACHE["limite"] is not None and agora < _CACHE["ate"]:
        return _CACHE["limite"]
    if client is None:
        from client import client
    me = app = cml = None
    try:
        me = await _chamar(client.get_me())
    except Exception as e:                              # noqa: BLE001
        log_sys.warning(f"⚠️ [LIMITE_LEGENDA] get_me falhou: {type(e).__name__} — 1024")
    if me is not None and getattr(me, "bot", False) is not True:
        try:
            from telethon.tl import functions
            r = await _chamar(client(functions.help.GetAppConfigRequest(hash=0)))
            app = _json(getattr(r, "config", None))
            app = app if isinstance(app, dict) else None
        except Exception as e:                          # noqa: BLE001
            log_sys.warning(f"⚠️ [LIMITE_LEGENDA] getAppConfig falhou: {type(e).__name__}")
        if getattr(me, "premium", None) is not True and not (
                app and _inteiro_valido(app.get("caption_length_limit_default"))):
            try:
                from telethon.tl import functions
                cfg = await _chamar(client(functions.help.GetConfigRequest()))
                cml = getattr(cfg, "caption_length_max", None)
            except Exception as e:                      # noqa: BLE001
                log_sys.warning(f"⚠️ [LIMITE_LEGENDA] getConfig falhou: {type(e).__name__}")
    limite, conta, fonte = limite_da_conta(me, app, cml)
    confirmado = conta in ("comum", "premium")
    _CACHE["limite"] = limite
    _CACHE["ate"] = agora + (_TTL_S if confirmado else _TTL_INCERTO_S)
    rotulo = (conta, limite, fonte)
    if rotulo != _CACHE["rotulo"]:
        _CACHE["rotulo"] = rotulo
        log_sys.info(f"🧾 [LIMITE_LEGENDA] conta={conta} limite={limite} fonte={fonte}")
    return limite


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
    return (unidades_utf16(texto) <= TEXTO_MAX_UNIDADES
            and bytes_utf8(texto) <= TEXTO_MAX_BYTES
            and len(entidades or []) <= MAX_ENTIDADES)


# ─────────────────────────────────────────────────────────────────
# 3. Divisão do texto que não cabe numa mensagem
# ─────────────────────────────────────────────────────────────────
_ZWJ = "\u200d"


def _cola_no_anterior(c: str) -> bool:
    """Caractere que não pode abrir uma parte: continua o anterior (acento
    combinante, ZWJ, seletor de variação, tom de pele, tag de emoji)."""
    o = ord(c)
    return (unicodedata.combining(c) != 0 or c == _ZWJ
            or 0xFE00 <= o <= 0xFE0F or 0x1F3FB <= o <= 0x1F3FF
            or 0xE0020 <= o <= 0xE007F)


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


def dividir(texto: str, entidades=None, *, limite_unidades: int = TEXTO_MAX_UNIDADES,
            limite_bytes: int = TEXTO_MAX_BYTES,
            max_entidades: int = MAX_ENTIDADES) -> List[Tuple[str, list]]:
    """Partes (texto, entidades) que cabem, cada uma, numa mensagem. PURA.
    Entidades em unidades UTF-16 (as do Telethon), reposicionadas por parte."""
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
        # maior fim e: cabe em unidades, em bytes e no número de entidades
        e = s
        while e < n and (pre16[e + 1] - pre16[s] <= limite_unidades
                         and pre8[e + 1] - pre8[s] <= limite_bytes):
            e += 1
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
                    if cond(cps[k - 1]):
                        return k
                return None
            meio = s + (e - s) // 2   # corte na 2ª metade da janela: nada de parte minúscula
            c = (ultimo(lambda ch: ch == "\n", meio) or ultimo(str.isspace, meio)
                 or ultimo(lambda ch: ch == "\n", s) or ultimo(str.isspace, s))
            if c is None:                             # entre dois caracteres
                c = e
                while c > s + 1 and (_cola_no_anterior(cps[c]) or cps[c - 1] == _ZWJ):
                    c -= 1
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
