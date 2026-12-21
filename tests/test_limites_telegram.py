"""LIMITES DO TELEGRAM (pipeline/limites_telegram.py) contra o Telethon REAL
1.45.0 — os tipos verdadeiros (JsonObject, help.AppConfig, MessageEntity*) e
o parser de markdown verdadeiro (telethon.extensions.markdown), o mesmo que
o send_file/send_message usa com parse_mode="md".

A conta de produção é COMUM (21/12/2026): nada de Premium nem de get_me.

NÃO usa tests/_harness_e5.preparar (Telethon FALSO): como test_ack_imediato.

  01  limite da conta comum: caption_length_limit_default do app config
      (bytes), senão caption_length_max do config (code points), senão 1024
      (bytes); a chave de Premium nunca é lida; valor inválido cai adiante
  02  _json: o JSONValue do Telegram vira dict/list/número
  03  limite_legenda(): só help.getAppConfig e, sem a chave, help.getConfig —
      nunca get_me; guarda o resultado; 1024 por pouco tempo quando falha
  04  analisar: o texto FINAL e as entidades do parser real
  05  medidas: bytes UTF-8, unidades UTF-16 e tamanho() na unidade da fonte
  06  cabe_numa_mensagem: 4096 CARACTERES (code points), 35.000 bytes, 100
      entidades
  07  dividir (parser real): partes no limite, nada some, formatação inteira,
      entidades em UTF-16 dentro da parte, corte no fim de linha
  08  dividir: o corte duro nunca parte caractere composto — bandeira (par
      regional e por tags), keycap, ZWJ, tom de pele, seletor, acento
      combinante, CR+LF
  09  dividir: o limite de bytes e o de entidades também mandam
  10  dividir: a entidade que atravessa o corte vira uma por parte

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
    B, C = L.BYTES, L.CODEPOINTS
    r.check(L.limite_da_conta({"caption_length_limit_default": 1024.0})
            == (1024, B, "app_config"), "01.app_config_em_bytes")
    r.check(L.limite_da_conta(None, 1024) == (1024, C, "config"), "01.config_em_codepoints")
    r.check(L.limite_da_conta({"outra": 1.0}, 1024) == (1024, C, "config"), "01.sem_a_chave_usa_o_config")
    r.check(L.limite_da_conta(None, None) == (1024, B, "padrao"), "01.padrao_1024_em_bytes")
    r.check(L.limite_da_conta({"caption_length_limit_default": 2048.0})[0] == 2048,
            "01.dinamico_vence")
    r.check(L.limite_da_conta({"caption_length_limit_premium": 4096.0}, None) == (1024, B, "padrao"),
            "01.nunca_le_premium")
    r.check(L.limite_da_conta({"caption_length_limit_premium": 4096.0}, 1024) == (1024, C, "config"),
            "01.premium_ignorado_vai_ao_config")
    for ruim in (0, -5, 1.5, "4096", True, 10 ** 9, None):
        r.check(L.limite_da_conta({"caption_length_limit_default": ruim}, ruim) == (1024, B, "padrao"),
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


def test_03_limite_legenda_consulta_e_guarda(r):
    c = _Cliente(app=_app(caption_length_limit_default=1024, caption_length_limit_premium=4096))
    v, log = _rodar(c)
    r.check(v == (1024, L.BYTES, "app_config") and c.chamadas == ["GetAppConfigRequest"],
            "03.app_config", f"{v} {c.chamadas}")
    r.check(log == ["🧾 [LIMITE_LEGENDA] limite=1024 unidade=bytes_utf8 fonte=app_config"],
            "03.log_exato", str(log))
    v2 = asyncio.run(L.limite_legenda(c))
    r.check(v2 == v and c.chamadas == ["GetAppConfigRequest"], "03.guardado", str(c.chamadas))
    # sem a chave da conta comum (só a de Premium): o config, em code points
    c = _Cliente(app=_app(caption_length_limit_premium=4096),
                 cfg=pytypes.SimpleNamespace(caption_length_max=1024))
    v, log = _rodar(c)
    r.check(v == (1024, L.CODEPOINTS, "config")
            and c.chamadas == ["GetAppConfigRequest", "GetConfigRequest"], "03.config",
            f"{v} {c.chamadas}")
    # as duas falham: 1024 em bytes, e nova consulta logo
    c = _Cliente()
    v, log = _rodar(c)
    r.check(v == (1024, L.BYTES, "padrao") and "fonte=padrao" in log[-1], "03.padrao", str(log))
    r.check(L._GUARDADO["ate"] - time.monotonic() <= L._TTL_PADRAO_S + 1, "03.padrao_tenta_de_novo_logo")
    r.check("get_me" not in c.chamadas, "03.nunca_get_me", str(c.chamadas))


def test_04_analisar_com_o_parser_real(r):
    t, e = L.analisar("  **Fritadeira Mondial** ção 👨‍👩‍👧\n[🛒 Comprar](https://leoind.com.br/c1)  \n")
    r.check(t == "Fritadeira Mondial ção 👨‍👩‍👧\n🛒 Comprar", "04.texto_final", repr(t))
    r.check([type(x).__name__ for x in e] == ["MessageEntityBold", "MessageEntityTextUrl"]
            and (e[0].offset, e[0].length) == (0, 18), "04.entidades", str(e))
    t2, e2 = markdown.parse("`CUPOM10` e **x**")
    r.check(L.analisar("`CUPOM10` e **x**")[0] == t2 and len(e2) == 2, "04.igual_ao_telethon")


def test_05_medidas(r):
    r.check((L.bytes_utf8("ção"), L.unidades_utf16("ção"), len("ção")) == (5, 3, 3), "05.acentos")
    r.check((L.bytes_utf8("😀"), L.unidades_utf16("😀"), len("😀")) == (4, 2, 1), "05.emoji")
    fam = "👨‍👩‍👧"
    r.check((L.bytes_utf8(fam), L.unidades_utf16(fam), len(fam)) == (18, 8, 5), "05.familia")
    r.check(L.tamanho("ção", L.BYTES) == 5 and L.tamanho("ção", L.CODEPOINTS) == 3,
            "05.tamanho_na_unidade_da_fonte")


def test_06_cabe_numa_mensagem(r):
    r.check(L.cabe_numa_mensagem("a" * 4096) and not L.cabe_numa_mensagem("a" * 4097), "06.4096")
    r.check(L.cabe_numa_mensagem("😀" * 4096), "06.emoji_conta_1_caractere",
            "4096 emojis = 4096 code points (8192 unidades UTF-16): cabe")
    r.check(not L.cabe_numa_mensagem("😀" * 4097), "06.4097_emojis_nao")
    r.check(L.cabe_numa_mensagem("ç" * 4096), "06.4096_cedilhas_8192_bytes")
    ents = [types.MessageEntityBold(offset=i, length=1) for i in range(101)]
    r.check(not L.cabe_numa_mensagem("a" * 200, ents), "06.101_entidades")
    r.check(L.cabe_numa_mensagem("a" * 200, ents[:100]), "06.100_entidades")


def _marcados(pares):
    out = []
    for t, ents in pares:
        b = t.encode("utf-16-le")
        for e in ents:
            out.append((type(e).__name__, getattr(e, "url", None),
                        b[e.offset * 2:(e.offset + e.length) * 2].decode("utf-16-le")))
    return out


def test_07_dividir_com_o_parser_real(r):
    linhas = [f"**Oferta {i} — Fritadeira ção** R$ {i},90 cupom `CUPOM{i}` 😀👍🏽 "
              f"[🛒 Comprar](https://leoind.com.br/c{i})" for i in range(160)]
    md = "\n".join(linhas)
    t, e = markdown.parse(md)
    r.check(len(t) > 4096 and len(e) > 100, "07.cenario", f"{len(t)} {len(e)}")
    partes = L.dividir(t, e)
    r.check(len(partes) >= 2, "07.partes", str(len(partes)))
    for i, (pt, pe) in enumerate(partes):
        r.check(len(pt) <= 4096 and L.bytes_utf8(pt) <= 35000 and len(pe) <= 100,
                f"07.parte{i}.limites", f"{len(pt)} {L.bytes_utf8(pt)} {len(pe)}")
        r.check(all(0 <= x.offset and x.length > 0 and x.offset + x.length <= U(pt) for x in pe),
                f"07.parte{i}.entidades_dentro")
        r.check(pt == pt.strip(), f"07.parte{i}.aparada")
    r.check("".join("".join(p.split()) for p, _ in partes) == "".join(t.split()), "07.nada_some")
    r.check(_marcados(partes) == _marcados([(t, e)]), "07.formatacao_inteira")
    # cada corte caiu num fim de linha: toda parte termina como uma linha inteira
    r.check(all(p.endswith(")") or p.endswith("Comprar") for p, _ in partes), "07.corte_no_fim_de_linha",
            str([p[-12:] for p, _ in partes]))


def test_08_corte_duro_nao_quebra_caractere_composto(r):
    """Sem espaço nem fim de linha, o corte é entre caracteres. O prefixo de
    1, 2, … "x" desloca a sequência em relação ao limite de 4096 code points:
    o corte cai em CADA posição interna dela e tem de recuar até a fronteira."""
    casos = [("bandeira", "🇧🇷", 2500),
             ("bandeira_por_tags", "🏴\U000E0067\U000E0062\U000E0065\U000E006E\U000E0067\U000E007F", 800),
             ("keycap", "1\ufe0f\u20e3", 1500), ("familia_zwj", "👨\u200d👩\u200d👧", 900),
             ("tom_de_pele", "👍🏽", 2100), ("seletor", "❤\ufe0f", 2100),
             ("acento_combinante", "e\u0301", 2100)]
    for nome, seq, k in casos:
        for desloc in range(1, len(seq) + 1):
            t = "x" * desloc + seq * k
            partes = L.dividir(t, [])
            chave = f"08.{nome}.d{desloc}"
            r.check(len(partes) >= 2 and "".join(p for p, _ in partes) == t,
                    f"{chave}.nada_some", str([len(p) for p, _ in partes]))
            corpo = [p[desloc:] if i == 0 else p for i, (p, _) in enumerate(partes)]
            r.check(all(c == seq * (len(c) // len(seq)) for c in corpo), f"{chave}.inteiros",
                    str([(len(c), repr(c[:4]), repr(c[-4:])) for c in corpo])[:200])
            r.check(all(len(p) <= 4096 for p, _ in partes), f"{chave}.no_limite")
    t = "x" + "a\r\n" * 1400
    partes = L.dividir(t, [])
    r.check("".join("".join(p.split()) for p, _ in partes) == "".join(t.split())
            and all(not p.startswith("\n") for p, _ in partes), "08.crlf")
    r.check([len(p) for p, _ in L.dividir("a" * 5000, [])] == [4096, 904], "08.palavra_unica")


def test_09_limite_de_bytes_e_de_entidades(r):
    t = "ção " * 100
    partes = L.dividir(t.strip(), [], limite_bytes=50)
    r.check(all(L.bytes_utf8(p) <= 50 for p, _ in partes)
            and "".join("".join(p.split()) for p, _ in partes) == "".join(t.split()), "09.bytes")
    md = " ".join(f"**p{i}**" for i in range(250))
    tt, ee = markdown.parse(md)
    partes = L.dividir(tt, ee)
    r.check(len(partes) == 3 and all(len(pe) <= 100 for _, pe in partes)
            and sum(len(pe) for _, pe in partes) == 250, "09.entidades",
            str([len(pe) for _, pe in partes]))
    r.check(L.dividir("😀", [], limite_bytes=2) == [("😀", [])], "09.nunca_trava")
    r.check(L.dividir("", []) == [], "09.vazio")


def test_10_entidade_que_atravessa_o_corte(r):
    md = "**" + ("palavra " * 700).strip() + "**"
    t, e = markdown.parse(md)
    partes = L.dividir(t, e)
    r.check(len(partes) == 2, "10.duas", str(len(partes)))
    r.check(all(len(pe) == 1 and pe[0].offset == 0 and pe[0].length == U(p)
                and type(pe[0]).__name__ == "MessageEntityBold" for p, pe in partes),
            "10.negrito_inteiro_em_cada_parte", str([(U(p), pe) for p, pe in partes]))
    r.check(e[0].offset == 0 and e[0].length == U(t), "10.original_intocada")


if __name__ == "__main__":
    sys.exit(rodar(globals(), f"LIMITES DO TELEGRAM · Telethon real {telethon.__version__}"))
