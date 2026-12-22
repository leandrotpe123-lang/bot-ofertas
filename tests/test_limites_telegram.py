"""LIMITES DO TELEGRAM (pipeline/limites_telegram.py) contra o Telethon REAL
1.45.0 — os tipos verdadeiros (JsonObject, help.AppConfig, MessageEntity*) e
o parser de markdown verdadeiro (telethon.extensions.markdown), o mesmo que
o send_file/send_message usa com parse_mode="md".

A conta de produção é COMUM (21/12/2026): nada de Premium nem de get_me.

NÃO usa tests/_harness_e5.preparar (Telethon FALSO): como test_ack_imediato.

  01  limite da conta comum: caption_length_limit_default do app config,
      senão o padrão 1024 — em caracteres; a chave de Premium nunca é lida;
      valor inválido cai no padrão
  02  _json: o JSONValue do Telegram vira dict/list/número
  03  limite_legenda(), na ordem da documentação: o app config (guardado
      6 h); a consulta falha com valor guardado → o guardado; a chave não
      veio, ou falha sem guardado → 1024 (por pouco tempo). Nunca
      help.getConfig, nunca get_me
  04  analisar: o texto FINAL e as entidades do parser real
  05  a unidade é o CARACTERE (code point) do texto final: o caso real dos
      posts 35176/35202 (1018 caracteres = 1044 UTF-16 = 1096 bytes, aceito
      com o limite 1024); a divisão de texto saiu (22/12/2026)

Execução (standalone, stdlib + Telethon instalado):
    python3 tests/test_limites_telegram.py
"""
from __future__ import annotations

import asyncio
import logging
import time
import pathlib
import sys
import types as pytypes

RAIZ = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

import telethon  # noqa: E402
from telethon import TelegramClient  # noqa: E402
from telethon.extensions import markdown  # noqa: E402
from telethon.tl import types  # noqa: E402

assert hasattr(TelegramClient, "_dispatch_update"), "telethon FALSO — abortado"

from pipeline import limites_telegram as L  # noqa: E402

# O runner e o Resultado da casa. preparar() NÃO é chamado: o Telethon real
# já está em sys.modules (o harness só instala o falso quando ele não está).
sys.path.insert(0, str(RAIZ / "tests"))
from _harness_e5 import rodar  # noqa: E402


def U(t):
    return len(t.encode("utf-16-le")) // 2


class Captura(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.linhas = []
        self.lg = logging.getLogger("SISTEMA")

    def emit(self, record):
        self.linhas.append(record.getMessage())

    def __enter__(self):
        self.lg.addHandler(self)
        return self

    def __exit__(self, *exc):
        self.lg.removeHandler(self)
        return False


def _app(**chaves):
    return types.help.AppConfig(hash=1, config=types.JsonObject(value=[
        types.JsonObjectValue(key=k, value=types.JsonNumber(float(v)) if isinstance(v, (int, float))
                              else types.JsonString(str(v)))
        for k, v in chaves.items()]))


# ══════════════════════════════════════════════════════════════════
def test_01_limite_da_conta_comum(r):
    r.check(L.limite_da_conta({"caption_length_limit_default": 1024.0})
            == (1024, "app_config"), "01.app_config")
    r.check(L.limite_da_conta({"outra": 1.0}) == (1024, "padrao"), "01.sem_a_chave_o_padrao")
    r.check(L.limite_da_conta(None) == (1024, "padrao"), "01.padrao_1024")
    r.check(L.limite_da_conta({"caption_length_limit_default": 2048.0})[0] == 2048,
            "01.dinamico_vence")
    r.check(L.limite_da_conta({"caption_length_limit_premium": 4096.0}) == (1024, "padrao"),
            "01.nunca_le_premium")
    for ruim in (0, -5, 1.5, "4096", True, 10 ** 9, None):
        r.check(L.limite_da_conta({"caption_length_limit_default": ruim}) == (1024, "padrao"),
                f"01.invalido_{ruim!r}")
    r.check(not hasattr(L, "LEGENDA_PREMIUM"), "01.sem_constante_premium")


def test_02_json_do_app_config(r):
    j = types.JsonObject(value=[
        types.JsonObjectValue(key="caption_length_limit_default", value=types.JsonNumber(1024.0)),
        types.JsonObjectValue(key="lista", value=types.JsonArray(value=[
            types.JsonString("a"), types.JsonBool(True), types.JsonNull(),
            types.JsonObject(value=[types.JsonObjectValue(key="x", value=types.JsonNumber(1.0))])])),
    ])
    r.check(L._json(j) == {"caption_length_limit_default": 1024.0,
                           "lista": ["a", True, None, {"x": 1.0}]}, "02.json", str(L._json(j)))
    r.check(L._json(None) is None and L._json(types.JsonNull()) is None, "02.nulos")


class _Cliente:
    def __init__(self, app=None, cfg=None):
        self.app, self.cfg = app, cfg
        self.chamadas = []

    async def get_me(self):                     # nunca deve ser chamado
        self.chamadas.append("get_me")
        return None

    async def __call__(self, req):
        nome = type(req).__name__
        self.chamadas.append(nome)
        if nome == "GetAppConfigRequest":
            if self.app is None:
                raise ConnectionError("sem app config")
            return self.app
        if nome == "GetConfigRequest":
            if self.cfg is None:
                raise ConnectionError("sem config")
            return self.cfg
        raise AssertionError(nome)


def _rodar(cliente):
    L._resetar_para_teste()
    with Captura() as cap:
        v = asyncio.run(L.limite_legenda(cliente))
    return v, cap.linhas


def test_03_limite_legenda_na_ordem_da_documentacao(r):
    # 1. o app config: a chave da conta comum (a de Premium nunca é lida)
    c = _Cliente(app=_app(caption_length_limit_default=1024, caption_length_limit_premium=4096))
    v, log = _rodar(c)
    r.check(v == (1024, "app_config") and c.chamadas == ["GetAppConfigRequest"],
            "03.app_config", f"{v} {c.chamadas}")
    r.check(log == ["🧾 [LIMITE_LEGENDA] limite=1024 unidade=caracteres fonte=app_config"],
            "03.log_exato", str(log))
    v2 = asyncio.run(L.limite_legenda(c))
    r.check(v2 == v and c.chamadas == ["GetAppConfigRequest"], "03.guardado", str(c.chamadas))
    # 2. a consulta falha com o valor do Telegram guardado: o guardado vale
    #    (documentação), e nova consulta logo
    c = _Cliente(app=_app(caption_length_limit_default=2048))
    v, _ = _rodar(c)
    L._GUARDADO["ate"] = 0.0                     # o prazo de 6 h acabou
    c.app = None                                 # e o Telegram não responde
    with Captura() as cap:
        v3 = asyncio.run(L.limite_legenda(c))
    r.check(v == v3 == (2048, "app_config"), "03.falha_com_guardado_mantem", f"{v} {v3}")
    r.check(L._GUARDADO["ate"] - time.monotonic() <= L._TTL_PADRAO_S + 1, "03.falha_com_guardado_tenta_logo")
    r.check(any("mantém o último valor do Telegram (2048)" in lin for lin in cap.linhas),
            "03.falha_com_guardado_log", str(cap.linhas))
    # 3a. a chave não veio (só a de Premium): o padrão 1024 — sem help.getConfig
    c = _Cliente(app=_app(caption_length_limit_premium=4096),
                 cfg=pytypes.SimpleNamespace(caption_length_max=2048))
    v, log = _rodar(c)
    r.check(v == (1024, "padrao") and c.chamadas == ["GetAppConfigRequest"], "03.sem_a_chave_o_padrao",
            f"{v} {c.chamadas}")
    # 3b. a consulta falha sem nada guardado: 1024, e nova consulta logo
    c = _Cliente(cfg=pytypes.SimpleNamespace(caption_length_max=2048))
    v, log = _rodar(c)
    r.check(v == (1024, "padrao") and "fonte=padrao" in log[-1]
            and c.chamadas == ["GetAppConfigRequest"], "03.falha_sem_guardado_o_padrao", f"{v} {log}")
    r.check(L._GUARDADO["ate"] - time.monotonic() <= L._TTL_PADRAO_S + 1, "03.padrao_tenta_de_novo_logo")
    r.check("get_me" not in c.chamadas, "03.nunca_get_me", str(c.chamadas))


def test_04_analisar_com_o_parser_real(r):
    t, e = L.analisar("  **Fritadeira Mondial** ção 👨‍👩‍👧\n[🛒 Comprar](https://leoind.com.br/c1)  \n")
    r.check(t == "Fritadeira Mondial ção 👨‍👩‍👧\n🛒 Comprar", "04.texto_final", repr(t))
    r.check([type(x).__name__ for x in e] == ["MessageEntityBold", "MessageEntityTextUrl"]
            and (e[0].offset, e[0].length) == (0, 18), "04.entidades", str(e))
    t2, e2 = markdown.parse("`CUPOM10` e **x**")
    r.check(L.analisar("`CUPOM10` e **x**")[0] == t2 and len(e2) == 2, "04.igual_ao_telethon")


def test_05_unidade_caracteres_o_caso_real(r):
    """A legenda é medida em CARACTERES (code points) do texto final. O caso
    real: os posts 35176 e 35202 do canal (06/11/2026) saíram com foto e uma
    legenda de 1018 caracteres = 1044 unidades UTF-16 = 1096 bytes, com o
    limite comum de 1024 — o Telegram aceitou."""
    linhas = [f"🎟 R$100 OFF acima de R$999: CUPOM{i:02d}" for i in range(26)]
    t = "\n".join(linhas)
    t = t + "\n" + "x" * (1018 - len(t) - 1)
    r.check((len(t), U(t), len(t.encode())) == (1018, 1044, 1096), "05.medidas_do_caso_real",
            f"{(len(t), U(t), len(t.encode()))}")
    r.check(L.tamanho(t) == 1018 and L.UNIDADE == "caracteres", "05.tamanho_em_caracteres")
    lim = L.limite_da_conta({"caption_length_limit_default": 1024.0})
    r.check(L.tamanho(t) <= lim.valor, "05.o_caso_real_cabe_na_legenda",
            "medido em bytes (1096) ou UTF-16 (1044) passaria do limite e tiraria a foto")
    r.check(L.tamanho("ç" * 1024) == 1024 and L.tamanho("😀" * 1024) == 1024
            and L.tamanho("ç" * 1025) == 1025, "05.acento_e_emoji_contam_1")
    for nome in ("BYTES", "CODEPOINTS", "dividir", "cabe_numa_mensagem", "bytes_utf8",
                 "unidades_utf16", "TEXTO_MAX_CARACTERES", "TEXTO_MAX_BYTES"):
        r.check(not hasattr(L, nome), f"05.sem_{nome}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), f"LIMITES DO TELEGRAM · Telethon real {telethon.__version__}"))
