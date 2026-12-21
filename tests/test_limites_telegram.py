"""LIMITES DO TELEGRAM (pipeline/limites_telegram.py) contra o Telethon REAL
1.45.0 — os tipos verdadeiros (User, JsonObject, help.AppConfig, as
entidades) e o parser de markdown verdadeiro (telethon.extensions.markdown),
o mesmo que o send_file/send_message usa com parse_mode="md".

NÃO usa tests/_harness_e5.py (Telethon FALSO): como tests/test_ack_imediato.py.

  01  limite pela conta: comum, Premium, bot, sem resposta, Premium não
      confirmado; o valor DINÂMICO (help.getAppConfig, help.getConfig) vence
      o padrão; valor inválido cai no padrão; nunca presume Premium
  02  _json: o JSONValue do Telegram vira dict/list/número
  03  limite_legenda(): consulta a conta e o app config de verdade (cliente
      falso respondendo tipos reais), guarda o resultado, bot não consulta o
      app config, falha = 1024 por pouco tempo; o log não traz id, telefone,
      @ nem nome
  04  analisar: o texto FINAL e as entidades do parser real
  05  medidas: bytes UTF-8 e unidades UTF-16 com acentos e emojis
  06  cabe_numa_mensagem: 4096 unidades, 35.000 bytes, 100 entidades
  07  dividir (parser real): partes no limite, nada some, formatação inteira,
      entidades dentro da parte, corte no fim de linha
  08  dividir: corte duro nunca quebra emoji (ZWJ, tom de pele, seletor) nem
      separa o acento combinante
  09  dividir: o limite de bytes e o de entidades também mandam
  10  dividir: a entidade que atravessa o corte vira uma por parte

Execução (standalone, stdlib + Telethon instalado):
    python3 tests/test_limites_telegram.py
"""
from __future__ import annotations

import asyncio
import logging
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


def _user(**kw):
    base = dict(id=777000111, first_name="Leo Nome Real", username="usuario_secreto",
                phone="5511988887777", access_hash=123456789)
    base.update(kw)
    return types.User(**base)


# ══════════════════════════════════════════════════════════════════
def test_01_limite_pela_conta(r):
    comum = _user(premium=False)
    premium = _user(premium=True)
    r.check(L.limite_da_conta(comum, {"caption_length_limit_default": 1024.0})
            == (1024, "comum", "app_config"), "01.comum_app_config")
    r.check(L.limite_da_conta(comum, None, 1024) == (1024, "comum", "config"), "01.comum_config")
    r.check(L.limite_da_conta(comum, None, None) == (1024, "comum", "padrao"), "01.comum_padrao")
    r.check(L.limite_da_conta(comum, {"caption_length_limit_default": 2048.0})[0] == 2048,
            "01.comum_dinamico_vence")
    r.check(L.limite_da_conta(premium, {"caption_length_limit_premium": 4096.0})
            == (4096, "premium", "app_config"), "01.premium_app_config")
    r.check(L.limite_da_conta(premium, {"caption_length_limit_premium": 2048.0})[0] == 2048,
            "01.premium_dinamico_vence")
    r.check(L.limite_da_conta(premium, None) == (4096, "premium", "padrao"), "01.premium_padrao")
    r.check(L.limite_da_conta(premium, {"caption_length_limit_default": 1024.0})[0] == 4096,
            "01.premium_nao_usa_o_padrao_da_comum")
    r.check(L.limite_da_conta(_user(bot=True, premium=True), {"caption_length_limit_premium": 4096.0})
            == (1024, "bot", "conservador"), "01.bot")
    r.check(L.limite_da_conta(None, {"caption_length_limit_premium": 4096.0})
            == (1024, "desconhecida", "conservador"), "01.sem_resposta")
    r.check(L.limite_da_conta(_user(), None)[0] == 1024
            and L.limite_da_conta(_user(), None)[1] == "desconhecida", "01.premium_nao_confirmado")
    for ruim in (0, -5, 1.5, "4096", True, 10 ** 9, None):
        r.check(L.limite_da_conta(premium, {"caption_length_limit_premium": ruim})[0] == 4096,
                f"01.invalido_{ruim!r}")
        r.check(L.limite_da_conta(comum, {"caption_length_limit_default": ruim}, ruim)[0] == 1024,
                f"01.invalido_comum_{ruim!r}")
    # o User do servidor: premium vem como bool
    r.check(_user(premium=False).premium is False, "01.flag_bool")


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
    def __init__(self, me, app=None, cfg=None, erro_me=None):
        self.me, self.app, self.cfg, self.erro_me = me, app, cfg, erro_me
        self.chamadas = []

    async def get_me(self):
        self.chamadas.append("get_me")
        if self.erro_me:
            raise self.erro_me
        return self.me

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
    c = _Cliente(_user(premium=True), app=_app(caption_length_limit_premium=4096,
                                              caption_length_limit_default=1024))
    v, log = _rodar(c)
    r.check(v == 4096 and c.chamadas == ["get_me", "GetAppConfigRequest"], "03.premium",
            f"{v} {c.chamadas}")
    r.check(log == ["🧾 [LIMITE_LEGENDA] conta=premium limite=4096 fonte=app_config"],
            "03.log_exato", str(log))
    r.check(all(s not in " ".join(log) for s in ("777000111", "usuario_secreto", "5511988887777",
                                                   "Leo Nome Real", "123456789")),
            "03.log_sem_dado_da_conta")
    v2 = asyncio.run(L.limite_legenda(c))
    r.check(v2 == 4096 and c.chamadas == ["get_me", "GetAppConfigRequest"], "03.guardado",
            str(c.chamadas))
    # comum sem a chave no app config → help.getConfig
    c = _Cliente(_user(premium=False), app=_app(outra=1),
                 cfg=pytypes.SimpleNamespace(caption_length_max=1024))
    v, log = _rodar(c)
    r.check(v == 1024 and c.chamadas == ["get_me", "GetAppConfigRequest", "GetConfigRequest"]
            and "fonte=config" in log[-1], "03.comum_config", f"{c.chamadas} {log}")
    # bot: nem consulta o app config
    c = _Cliente(_user(bot=True))
    v, log = _rodar(c)
    r.check(v == 1024 and c.chamadas == ["get_me"] and "conta=bot" in log[-1], "03.bot", str(c.chamadas))
    # get_me falha: 1024 e nova consulta em pouco tempo (não fica 6 h)
    c = _Cliente(None, erro_me=ConnectionError("rede"))
    v, log = _rodar(c)
    r.check(v == 1024 and "conta=desconhecida" in log[-1], "03.falha_1024", str(log))
    r.check(L._CACHE["ate"] - __import__("time").monotonic() <= L._TTL_INCERTO_S + 1,
            "03.falha_tenta_de_novo_logo")
    # Premium sem app config: o padrão 4096
    c = _Cliente(_user(premium=True), app=None)
    v, log = _rodar(c)
    r.check(v == 4096 and "fonte=padrao" in log[-1], "03.premium_padrao", str(log))


def test_04_analisar_com_o_parser_real(r):
    t, e = L.analisar("  **Fritadeira Mondial** ção 👨‍👩‍👧\n[🛒 Comprar](https://leoind.com.br/c1)  \n")
    r.check(t == "Fritadeira Mondial ção 👨‍👩‍👧\n🛒 Comprar", "04.texto_final", repr(t))
    r.check([type(x).__name__ for x in e] == ["MessageEntityBold", "MessageEntityTextUrl"]
            and (e[0].offset, e[0].length) == (0, 18), "04.entidades", str(e))
    t2, e2 = markdown.parse("`CUPOM10` e **x**")
    r.check(L.analisar("`CUPOM10` e **x**")[0] == t2 and len(e2) == 2, "04.igual_ao_telethon")


def test_05_medidas(r):
    r.check((L.bytes_utf8("ção"), L.unidades_utf16("ção")) == (5, 3), "05.acentos")
    r.check((L.bytes_utf8("😀"), L.unidades_utf16("😀")) == (4, 2), "05.emoji")
    fam = "👨‍👩‍👧"
    r.check((L.bytes_utf8(fam), L.unidades_utf16(fam), len(fam)) == (18, 8, 5), "05.familia")


def test_06_cabe_numa_mensagem(r):
    r.check(L.cabe_numa_mensagem("a" * 4096) and not L.cabe_numa_mensagem("a" * 4097), "06.4096")
    r.check(not L.cabe_numa_mensagem("😀" * 2049), "06.emoji_conta_2_unidades")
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
    r.check(U(t) > 4096 and len(e) > 100, "07.cenario", f"{U(t)} {len(e)}")
    partes = L.dividir(t, e)
    r.check(len(partes) >= 2, "07.partes", str(len(partes)))
    for i, (pt, pe) in enumerate(partes):
        r.check(U(pt) <= 4096 and L.bytes_utf8(pt) <= 35000 and len(pe) <= 100,
                f"07.parte{i}.limites", f"{U(pt)} {L.bytes_utf8(pt)} {len(pe)}")
        r.check(all(0 <= x.offset and x.length > 0 and x.offset + x.length <= U(pt) for x in pe),
                f"07.parte{i}.entidades_dentro")
        r.check(pt == pt.strip(), f"07.parte{i}.aparada")
    r.check("".join("".join(p.split()) for p, _ in partes) == "".join(t.split()), "07.nada_some")
    r.check(_marcados(partes) == _marcados([(t, e)]), "07.formatacao_inteira")
    # cada corte caiu num fim de linha: toda parte termina como uma linha inteira
    r.check(all(p.endswith(")") or p.endswith("Comprar") for p, _ in partes), "07.corte_no_fim_de_linha",
            str([p[-12:] for p, _ in partes]))


def test_08_corte_duro_nao_quebra_emoji_nem_acento(r):
    """Sem espaço nem fim de linha, o corte é entre caracteres. Um "x" na
    frente desalinha a sequência do limite de 4096 unidades: o corte cairia
    NO MEIO dela, e tem de recuar até a fronteira."""
    casos = [("familia_zwj", "👨\u200d👩\u200d👧", 700), ("tom_de_pele", "👍🏽", 1500),
             ("acento_combinante", "e\u0301", 3000), ("seletor", "❤\ufe0f", 2500)]
    for nome, seq, k in casos:
        t = "x" + seq * k
        partes = L.dividir(t, [])
        r.check(len(partes) >= 2 and "".join(p for p, _ in partes) == t, f"08.{nome}.nada_some",
                str([len(p) for p, _ in partes]))
        corpo = [p[1:] if i == 0 else p for i, (p, _) in enumerate(partes)]
        r.check(all(c == seq * (len(c) // len(seq)) for c in corpo), f"08.{nome}.sequencias_inteiras",
                str([(len(c), c[:3], c[-3:]) for c in corpo]))
        r.check(all(U(p) <= 4096 for p, _ in partes), f"08.{nome}.no_limite")
    r.check([U(p) for p, _ in L.dividir("a" * 5000, [])] == [4096, 904], "08.palavra_unica")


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
