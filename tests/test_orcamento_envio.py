"""
ORÇAMENTO DE ENVIO — pipeline.saida é o dono ÚNICO do _SEM_ENVIO (F20).

Até a main ecdffdc, pipeline.espelho_cupons também adquiria o semáforo
(o seu _io), com política própria de nova tentativa (FloodWait, falha de
conexão), e chamava as internas _no_sem de saida — duas fronteiras para
o mesmo invariante (CLAUDE.md §3: _SEM_ENVIO não é reentrante). A MR-C
moveu o _io, sem alterar uma linha, para saida.operar; o espelho só o usa.

  O01  dono único: no código de produção, só pipeline/saida.py lê o
       _SEM_ENVIO (AST: atributo, nome, import, getattr por texto) —
       globals.py o cria (escrita) e main.py só loga id(...)
  O02  o canal de cupons não tem I/O nem política de envio próprios: desde
       a limpeza do espelho (16/12/2026) pipeline.espelho_cupons só
       classifica e liga o canal — não importa saida nem client, não define
       tentativa nem teto de FloodWait (todo envio passa por pipeline.saida)
  O03  sucesso: a op roda com a vaga tomada, recebe client.client, marca
       medicao_edicao.comecou() dentro da vaga e devolve o valor da op
  O04  FloodWait curto (até _FLOOD_MAX_S): espera e.seconds FORA da vaga
       e tenta de novo
  O05  FloodWait acima de _FLOOD_MAX_S: sobe na hora, sem esperar
  O06  FloodWait em toda tentativa: _TENTATIVAS tentativas, e sobe
  O07  falha de conexão (ConnectionError, OSError, TimeoutError): espera
       2**tentativa FORA da vaga e tenta de novo; na última, sobe
  O08  conexao=False: a falha de conexão sobe na hora
  O09  qualquer outro erro sobe na hora, sem nova tentativa
  O10  sem semáforo (None, antes de globals): roda sem vaga
  O11  a política é a mesma da main ecdffdc: _TENTATIVAS 3, _FLOOD_MAX_S 300
"""
import ast
import asyncio
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, preparar, rodar  # noqa: E402

preparar()

import client as modulo_client                       # noqa: E402
import config                                        # noqa: E402
import medicao_edicao                                # noqa: E402
from telethon.errors import FloodWaitError           # noqa: E402

from pipeline import espelho_cupons, saida           # noqa: E402

DONO = "pipeline/saida.py"
_DORMIR = asyncio.sleep                 # o de verdade, antes de qualquer troca


# ─────────────────────────────────────────────────────────────────
# Fronteira estática
# ─────────────────────────────────────────────────────────────────
_FORA = ("tests/", "testes_ml/")        # .caminhos.fora_da_producao do .gitlab-ci.yml


def _producao():
    """Arquivos .py rastreados de produção: fora de tests/ e testes_ml/."""
    saida_git = subprocess.run(["git", "-C", RAIZ, "ls-files", "*.py"],
                               capture_output=True, text=True)
    if saida_git.returncode == 0 and saida_git.stdout.strip():
        arqs = saida_git.stdout.split()
    else:                                  # cópia sem .git (ex.: mutações)
        arqs = []
        for raiz, dirs, nomes in os.walk(RAIZ):
            dirs[:] = [d for d in dirs if not d.startswith(".") and d not in ("__pycache__", "venv")]
            arqs += [os.path.relpath(os.path.join(raiz, n), RAIZ) for n in nomes if n.endswith(".py")]
    return sorted(a for a in arqs if not a.startswith(_FORA))


def _leituras_do_semaforo():
    """[(arquivo, linha, forma)] de toda LEITURA do _SEM_ENVIO em produção,
    fora do dono e fora de id(...)."""
    out = []
    for rel in _producao():
        arv = ast.parse(open(os.path.join(RAIZ, rel), encoding="utf-8").read())
        pais = {f: p for p in ast.walk(arv) for f in ast.iter_child_nodes(p)}
        for n in ast.walk(arv):
            forma = None
            if isinstance(n, ast.Attribute) and n.attr == "_SEM_ENVIO" and isinstance(n.ctx, ast.Load):
                p = pais.get(n)
                so_id = (isinstance(p, ast.Call) and isinstance(p.func, ast.Name)
                         and p.func.id == "id" and p.args == [n])
                forma = None if so_id else "atributo"
            elif isinstance(n, ast.Name) and n.id == "_SEM_ENVIO" and isinstance(n.ctx, ast.Load):
                forma = "nome"
            elif isinstance(n, ast.ImportFrom) and any(a.name == "_SEM_ENVIO" for a in n.names):
                forma = "import"
            elif isinstance(n, ast.Constant) and n.value == "_SEM_ENVIO":
                forma = "texto"
            if forma:
                out.append((rel, n.lineno, forma))
    return out


def test_O01_dono_unico(r):
    leituras = _leituras_do_semaforo()
    fora = [f"{a}:{l} {f}" for a, l, f in leituras if a != DONO]
    r.check(not fora, "O01.so_saida_le_o_semaforo", str(fora))
    no_dono = [x for x in leituras if x[0] == DONO]
    arquivos = _producao()
    r.check(len(arquivos) > 50 and DONO in arquivos and no_dono, "O01.varredura_nao_vazia",
            f"{len(arquivos)} arquivos; {len(no_dono)} leituras em {DONO}")


def test_O02_canal_de_cupons_sem_io_proprio(r):
    r.check(not hasattr(espelho_cupons, "_io"), "O02.sem_porta_propria",
            repr(getattr(espelho_cupons, "_io", None)))
    arv = ast.parse(open(os.path.join(RAIZ, "pipeline/espelho_cupons.py"), encoding="utf-8").read())
    importa = sorted({a.name for n in ast.walk(arv) if isinstance(n, ast.ImportFrom)
                      for a in n.names} | {a.name for n in ast.walk(arv)
                                           if isinstance(n, ast.Import) for a in n.names})
    r.check(not {"saida", "client", "telethon"} & set(importa)
            and not any(i.startswith("telethon") for i in importa),
            "O02.nao_fala_com_o_telegram", str(importa))
    proprios = sorted({t.id for n in arv.body if isinstance(n, (ast.Assign, ast.AnnAssign))
                       for t in (n.targets if isinstance(n, ast.Assign) else [n.target])
                       if isinstance(t, ast.Name) and t.id in ("_TENTATIVAS", "_FLOOD_MAX_S")})
    r.check(not proprios, "O02.sem_politica_propria", str(proprios))


# ─────────────────────────────────────────────────────────────────
# Semântica de saida.operar (sem rede, sem Telegram, sem espera real)
# ─────────────────────────────────────────────────────────────────
def _flood(s):
    try:
        return FloodWaitError(request=None, capture=s)     # Telethon real
    except TypeError:
        return FloodWaitError(s)                           # fake do harness


class _Cena:
    """Instrumenta uma chamada de saida.operar: semáforo de 1 vaga, cliente
    sentinela, comecou() e asyncio.sleep gravados (sem esperar de verdade)."""

    def __init__(self, roteiro, semaforo=True):
        self.roteiro = list(roteiro)       # por tentativa: exceção ou valor
        self.semaforo = semaforo
        self.tentativas = 0
        self.clientes = []
        self.vaga_na_op = []
        self.comecou = []                  # vaga tomada quando comecou() rodou
        self.esperas = []                  # (segundos, vaga livre?)

    def _sem_ocupado(self):
        s = config._SEM_ENVIO
        return s is not None and s.locked()

    async def op(self, c):
        self.tentativas += 1
        self.clientes.append(c)
        self.vaga_na_op.append(self._sem_ocupado())
        await _DORMIR(0)
        passo = self.roteiro.pop(0) if self.roteiro else "ok"
        if isinstance(passo, BaseException):
            raise passo
        return passo

    def rodar(self, **kw):
        cena = self
        sentinela = object()
        ant = (modulo_client.client, config._SEM_ENVIO, medicao_edicao.comecou, asyncio.sleep)
        async def sono(s, *a, **k):
            cena.esperas.append((s, not cena._sem_ocupado()))
            await _DORMIR(0)

        def marca():
            cena.comecou.append(cena._sem_ocupado())

        async def _run():
            config._SEM_ENVIO = asyncio.Semaphore(1) if self.semaforo else None
            modulo_client.client = sentinela
            medicao_edicao.comecou = marca
            asyncio.sleep = sono
            try:
                return ("ok", await asyncio.wait_for(saida.operar(self.op, **kw), 10))
            except BaseException as e:            # noqa: BLE001
                return ("erro", e)
            finally:
                (modulo_client.client, config._SEM_ENVIO,
                 medicao_edicao.comecou, asyncio.sleep) = ant

        self.desfecho, self.valor = asyncio.run(_run())
        self.sentinela = sentinela
        return self


def test_O03_sucesso(r):
    c = _Cena(["resultado"]).rodar()
    r.check(c.desfecho == "ok" and c.valor == "resultado", "O03.devolve_o_valor_da_op",
            f"{c.desfecho} {c.valor!r}")
    r.check(c.tentativas == 1 and c.esperas == [], "O03.uma_tentativa_sem_espera",
            f"{c.tentativas} {c.esperas}")
    r.check(c.vaga_na_op == [True], "O03.op_com_a_vaga_tomada", str(c.vaga_na_op))
    r.check(c.clientes == [c.sentinela], "O03.op_recebe_client_client", str(c.clientes))
    r.check(c.comecou == [True], "O03.comecou_dentro_da_vaga", str(c.comecou))


def test_O04_floodwait_curto_tenta_de_novo_fora_da_vaga(r):
    c = _Cena([_flood(7), "ok"]).rodar()
    r.check(c.desfecho == "ok" and c.tentativas == 2, "O04.tenta_de_novo",
            f"{c.desfecho} {c.tentativas}")
    r.check([s for s, _ in c.esperas] == [7], "O04.espera_os_segundos_do_flood", str(c.esperas))
    r.check(all(livre for _, livre in c.esperas), "O04.espera_fora_da_vaga", str(c.esperas))
    r.check(c.vaga_na_op == [True, True] and c.comecou == [True, True],
            "O04.cada_tentativa_com_a_vaga", f"{c.vaga_na_op} {c.comecou}")
    lim = _Cena([_flood(saida._FLOOD_MAX_S), "ok"]).rodar()
    r.check(lim.desfecho == "ok" and lim.tentativas == 2, "O04.limite_ainda_tenta",
            f"{lim.desfecho} {lim.tentativas} {lim.esperas}")


def test_O05_floodwait_longo_sobe(r):
    c = _Cena([_flood(saida._FLOOD_MAX_S + 1), "ok"]).rodar()
    r.check(c.desfecho == "erro" and isinstance(c.valor, FloodWaitError),
            "O05.floodwait_longo_sobe", f"{c.desfecho} {c.valor!r}")
    r.check(c.tentativas == 1 and c.esperas == [], "O05.sem_espera_nem_nova_tentativa",
            f"{c.tentativas} {c.esperas}")


def test_O06_floodwait_sempre_esgota(r):
    n = saida._TENTATIVAS
    c = _Cena([_flood(1)] * (n + 2)).rodar()
    r.check(c.desfecho == "erro" and isinstance(c.valor, FloodWaitError),
            "O06.esgota_e_sobe", f"{c.desfecho} {c.valor!r}")
    r.check(c.tentativas == n, "O06.exatas_tentativas", f"{c.tentativas} != {n}")
    r.check([s for s, _ in c.esperas] == [1] * (n - 1), "O06.espera_entre_tentativas",
            str(c.esperas))


def test_O07_conexao_tenta_de_novo_fora_da_vaga(r):
    n = saida._TENTATIVAS
    for exc in (ConnectionError("x"), OSError("x"), asyncio.TimeoutError()):
        nome = type(exc).__name__
        c = _Cena([exc, "ok"]).rodar()
        r.check(c.desfecho == "ok" and c.tentativas == 2, f"O07.{nome}_tenta_de_novo",
                f"{c.desfecho} {c.valor!r} {c.tentativas}")
        r.check(c.esperas == [(2, True)], f"O07.{nome}_espera_2s_fora_da_vaga", str(c.esperas))
    c = _Cena([ConnectionError("x")] * (n + 2)).rodar()
    r.check(c.desfecho == "erro" and isinstance(c.valor, ConnectionError) and c.tentativas == n,
            "O07.esgota_e_sobe", f"{c.desfecho} {c.valor!r} {c.tentativas}")
    r.check(c.esperas == [(2 ** t, True) for t in range(1, n)], "O07.recuo_exponencial",
            str(c.esperas))


def test_O08_conexao_false_sobe_na_hora(r):
    for exc in (ConnectionError("x"), OSError("x"), asyncio.TimeoutError()):
        nome = type(exc).__name__
        c = _Cena([exc, "ok"]).rodar(conexao=False)
        r.check(c.desfecho == "erro" and c.valor is exc and c.tentativas == 1 and c.esperas == [],
                f"O08.{nome}_sobe_na_hora", f"{c.desfecho} {c.valor!r} {c.tentativas} {c.esperas}")
    c = _Cena([_flood(3), "ok"]).rodar(conexao=False)
    r.check(c.desfecho == "ok" and c.tentativas == 2, "O08.floodwait_ainda_tenta",
            f"{c.desfecho} {c.tentativas}")


def test_O09_outro_erro_sobe_sem_nova_tentativa(r):
    for exc in (ValueError("x"), RuntimeError("x"), KeyError("x")):
        nome = type(exc).__name__
        c = _Cena([exc, "ok"]).rodar()
        r.check(c.desfecho == "erro" and c.valor is exc and c.tentativas == 1 and c.esperas == [],
                f"O09.{nome}_sobe", f"{c.desfecho} {c.valor!r} {c.tentativas} {c.esperas}")


def test_O10_sem_semaforo_roda_sem_vaga(r):
    c = _Cena(["v"], semaforo=False).rodar()
    r.check(c.desfecho == "ok" and c.valor == "v" and c.tentativas == 1,
            "O10.roda_sem_semaforo", f"{c.desfecho} {c.valor!r} {c.tentativas}")
    r.check(c.comecou == [False], "O10.comecou_tambem_marca", str(c.comecou))


def test_O11_politica_da_main(r):
    r.check((saida._TENTATIVAS, saida._FLOOD_MAX_S) == (3, 300), "O11.constantes",
            str((saida._TENTATIVAS, saida._FLOOD_MAX_S)))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "ORÇAMENTO DE ENVIO · saida dono único do _SEM_ENVIO (F20)"))
