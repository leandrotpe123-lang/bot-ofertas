"""LIMITE DA LEGENDA da conta COMUM para a publicação nova.

A CONTA DE PRODUÇÃO É COMUM (decisão do dono, 21/12/2026): não há Premium,
nem consulta de assinatura, nem 4096 de legenda. O limite é o que o
Telegram publica para a conta comum:

  1. help.getAppConfig → caption_length_limit_default ("the maximum UTF-8
     length of media captions sendable by non-Premium users");
  2. a consulta falhou e há um valor do Telegram guardado → o guardado;
  3. a chave não veio, ou a consulta falhou sem valor guardado → 1024, o
     padrão que a documentação manda usar.
A ordem é a da documentação oficial (core.telegram.org/api/config): "If any
of the configuration keys are not available at runtime, a default value must
be used. Specifically, the relative value from the default object must be
used if help.getAppConfig was invoked successfully but the desired key is not
available in help.appConfig.config, or if the invocation of help.getAppConfig
returned an RPC error and there is no cached value" — e o padrão publicado de
caption_length_limit_default é 1024. O help.getConfig não entra (revisão de
22/12/2026): a documentação não o põe nesse caminho, e para a conta comum ele
daria o mesmo 1024.

UNIDADE — CARACTERES (code points) do texto FINAL (revisão de 22/12/2026,
com a fonte de cada afirmação):
  · help.getConfig documenta caption_length_max (o mesmo limite, da conta)
    em "length in utf8 codepoints";
  · o app config chama de "UTF-8 length". No TDLib (a biblioteca oficial do
    Telegram), utf8_length "returns length of UTF-8 string in characters" —
    conta os caracteres, não os bytes (tdutils/td/utils/utf8.h) — e é com
    ele que a legenda é comparada ao message_caption_length_max, que vem do
    caption_length_max (td/telegram/MessageContent.cpp, ConfigManager.cpp);
  · o caso real: os posts 35176 e 35202 do canal (06/11/2026, lista de
    cupons do Mercado Livre) saíram com foto e legenda de 1018 caracteres —
    1044 unidades UTF-16 e 1096 bytes — com o limite comum de 1024. O
    Telegram aceitou: não mede em bytes nem em UTF-16;
  · o Telegram Desktop avisa pelo tamanho em UTF-16 (QString::size()), mais
    restrito que o servidor — e não é ele que decide.
A versão anterior media o app config em BYTES: tiraria a foto desses dois
posts. A rede de segurança continua na saída: se o Telegram ainda assim
responder MEDIA_CAPTION_TOO_LONG, o post sai SÓ texto (nunca foto sem
legenda + texto).

Guardado 6 h quando veio do Telegram; 5 min quando caiu no 1024 ou quando a
consulta falhou e manteve o guardado (tenta de novo logo). Prazo de 10 s por
consulta. O log diz só o limite e a fonte.

MEDIDA — sempre sobre o texto FINAL: o markdown já interpretado pelo próprio
Telethon (parse_mode="md"), que é o que o Telegram recebe (analisar).

Mensagem de TEXTO acima do limite do Telegram (4096 caracteres; 35.000 bytes
pelo TDLib): não é dividida. Nos 13.280 posts do canal de 02/11 a
17/12/2026, o maior texto teve 1.999 caracteres; e um post em partes teria
a mensagem do post (a 1ª parte) diferente do texto registrado — a edição
seguinte passaria do limite. O Telegram recusa (MESSAGE_TOO_LONG) e a
publicação falha, como antes do PR #55.
"""
from __future__ import annotations

import asyncio
import time
from typing import NamedTuple, Optional

from logger import log_sys

LEGENDA_PADRAO = 1024        # sem resposta do Telegram
UNIDADE = "caracteres"       # code points do texto final (ver acima)

_TTL_S = 6 * 3600.0          # limite vindo do Telegram vale por 6 h
_TTL_PADRAO_S = 300.0        # caiu no 1024: nova consulta em 5 min
_TIMEOUT_S = 10.0            # por chamada ao Telegram

__all__ = ["LEGENDA_PADRAO", "UNIDADE", "Limite", "limite_da_conta",
           "limite_legenda", "tamanho", "analisar"]


class Limite(NamedTuple):
    """O limite da legenda (em caracteres) e de onde ele veio."""
    valor: int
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


def limite_da_conta(app_config: Optional[dict]) -> Limite:
    """PURA. O limite da legenda da conta comum: o caption_length_limit_default
    do app config; sem a chave (ou com valor inválido), o padrão documentado,
    1024 — em caracteres. Nunca lê chave de Premium."""
    v = _inteiro_valido((app_config or {}).get("caption_length_limit_default"))
    if v:
        return Limite(v, "app_config")
    return Limite(LEGENDA_PADRAO, "padrao")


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
    """O limite da legenda da conta (guardado), na ordem da documentação.
    Nunca levanta: na dúvida, 1024."""
    agora = time.monotonic()
    anterior = _GUARDADO["limite"]
    if anterior is not None and agora < _GUARDADO["ate"]:
        return anterior
    if client is None:
        from client import client
    try:
        from telethon.tl import functions
        r = await _chamar(client(functions.help.GetAppConfigRequest(hash=0)))
        app = _json(getattr(r, "config", None))
        limite = limite_da_conta(app if isinstance(app, dict) else None)
    except Exception as e:                              # noqa: BLE001
        if anterior is not None and anterior.fonte == "app_config":
            # A consulta falhou e há o valor do Telegram guardado: ele vale
            # (documentação); nova consulta logo.
            _GUARDADO["ate"] = agora + _TTL_PADRAO_S
            log_sys.warning(f"⚠️ [LIMITE_LEGENDA] getAppConfig falhou: {type(e).__name__} — "
                            f"mantém o último valor do Telegram ({anterior.valor})")
            return anterior
        log_sys.warning(f"⚠️ [LIMITE_LEGENDA] getAppConfig falhou: {type(e).__name__}")
        limite = Limite(LEGENDA_PADRAO, "padrao")
    _GUARDADO["limite"] = limite
    _GUARDADO["ate"] = agora + (_TTL_PADRAO_S if limite.fonte == "padrao" else _TTL_S)
    if limite != anterior:
        log_sys.info(f"🧾 [LIMITE_LEGENDA] limite={limite.valor} unidade={UNIDADE} "
                     f"fonte={limite.fonte}")
    return limite


def tamanho(texto_final: str) -> int:
    """O tamanho do texto FINAL na unidade do limite: caracteres."""
    return len(texto_final)


def analisar(texto: str):
    """(texto, entidades) EXATAMENTE como o Telethon manda com
    parse_mode="md" — o parser dele. None se o parser não estiver
    disponível (aí quem mede usa o markdown cru, que nunca é menor)."""
    try:
        from telethon.extensions import markdown
        return markdown.parse(texto)
    except Exception:                                   # noqa: BLE001
        return None
