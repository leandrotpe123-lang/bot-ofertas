"""TRAVA DA RAILWAY — o Claude Code mexe no `achador` e em mais nada.

Prova .claude/hooks/trava_railway e o .claude/settings.json que a liga:

  T1  leitura passa; o que mostra segredo, não
  T2  ferramenta fora da lista é recusada, inclusive uma que ainda não existe
  T3  o caminho inteiro do achador passa (criar, variáveis, comando, código)
  T4  o worker, o volume dele e as sondas antigas nunca passam
  T5  nem a sessão do Telegram, nem valor de chave, nem outra referência
  T6  só código da main deste repositório, só comando do achador, uma réplica
  T7  na dúvida, recusa: pedido torto, sem alvo, JSON escondido em texto
  T8  o comando do settings.json bloqueia de verdade, e também quando a trava
      quebra ou some
  T9  o settings.json não perdeu nenhuma outra proibição
"""
import copy
import importlib.machinery
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, rodar  # noqa: E402

_ARQUIVO = os.path.join(RAIZ, ".claude", "hooks", "trava_railway")
# Sem extensão .py de propósito: é ferramenta do Claude Code, não código do
# worker, e a casa trata todo .py fora dos testes como produção.
_spec = importlib.util.spec_from_loader(
    "trava_railway", importlib.machinery.SourceFileLoader("trava_railway", _ARQUIVO))
trava = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(trava)

with open(os.path.join(RAIZ, ".claude", "settings.json"), encoding="utf-8") as _f:
    CONFIG = json.load(_f)

P = "mcp__Railway__"
WORKER, VOLUME, SONDA_A, SONDA_B = trava.PROTEGIDOS
NOVO = "11111111-2222-3333-4444-555555555555"
BASE = {"projectId": trava.PROJETO, "serviceId": NOVO}
CHAVES = {"SHOPEE_APP_ID": "${{worker.SHOPEE_APP_ID}}",
          "SHOPEE_SECRET": "${{worker.SHOPEE_SECRET}}"}
COMANDO = "python -u testes_ml/sonda_shopee_ofertas.py"

CAMINHO_DO_ACHADOR = [
    ("create-service", {"projectId": trava.PROJETO, "name": "achador"}),
    ("create-service", {"projectId": trava.PROJETO, "name": "achador",
                        "environmentId": trava.AMBIENTE}),
    ("set-variables", dict(BASE, variables=CHAVES)),
    ("set-variables", dict(BASE, variables=dict(CHAVES, ACHADOR_TETO="500"))),
    ("set-variables", dict(BASE, variables=[
        {"name": n, "value": v} for n, v in CHAVES.items()])),
    ("set-variables", dict(BASE, variables=json.dumps(CHAVES))),
    ("update-service", dict(BASE, startCommand=COMANDO, numReplicas=1)),
    ("update-service", dict(BASE, startCommand="python achador/coletor.py",
                            cronSchedule="0 * * * *")),
    ("connect-service-source", dict(BASE, repo=trava.REPOSITORIO, branch="main")),
    ("create-volume", dict(BASE, mountPath="/data")),
    ("create-deployment", dict(BASE)),
    ("run-cron", dict(BASE)),
]


def _recusou(ferramenta, pedido):
    try:
        trava.conferir(P + ferramenta, pedido)
        return ""
    except trava.Recusa as motivo:
        return str(motivo) or "recusa"


def _comando_do_settings():
    (regra,) = CONFIG["hooks"]["PreToolUse"]
    (hook,) = regra["hooks"]
    return regra["matcher"], hook["command"]


def _pelo_comando(entrada, raiz=RAIZ):
    r = subprocess.run(["sh", "-c", _comando_do_settings()[1]], input=entrada,
                       env=dict(os.environ, CLAUDE_PROJECT_DIR=raiz),
                       capture_output=True, text=True, timeout=30)
    return r.returncode, r.stderr


def _evento(ferramenta, pedido):
    return json.dumps({"tool_name": P + ferramenta, "tool_input": pedido})


def test_t1_leitura(r):
    for f in ("get-status", "get-bill", "list-services", "describe-service",
              "railql-query", "search-docs", "fetch-docs", "get-service-config"):
        r.check(not _recusou(f, {"projectId": "x", "serviceId": WORKER}),
                f"T1.passa.{f}", _recusou(f, {}))
    for f in ("list-variables", "get-bucket-credentials"):
        r.check(_recusou(f, {}), f"T1.segredo.{f}")


def test_t2_fora_da_lista(r):
    for f in ("restore-service-backup", "delete-service-backup", "rename-service",
              "delete-service", "redeploy", "restart-service", "accept-deploy",
              "discard-staged-changes", "railway-agent", "create-sandbox",
              "sandbox-fork", "run-cloud-agent-task", "create-automation",
              "create-environment", "restore-database-to-time",
              "ferramenta-que-ainda-nao-existe", "", "getaway"):
        r.check(_recusou(f, dict(BASE)), f"T2.recusa.{f or 'vazia'}")


def test_t3_caminho_do_achador(r):
    for i, (f, pedido) in enumerate(CAMINHO_DO_ACHADOR):
        r.check(not _recusou(f, pedido), f"T3.{i}.{f}", _recusou(f, pedido))


def test_t4_alvos_protegidos(r):
    for i, (f, pedido) in enumerate(CAMINHO_DO_ACHADOR):
        for alvo in (WORKER, WORKER.upper(), VOLUME, SONDA_A, SONDA_B):
            r.check(_recusou(f, dict(pedido, serviceId=alvo)), f"T4.{i}.{f}.alvo")
            r.check(_recusou(f, dict(pedido, outro=[{"x": alvo}])), f"T4.{i}.{f}.escondido")
        for nome in ("worker", "Worker", "sonda-sessao-e50", "sonda-nav-e51"):
            r.check(_recusou(f, dict(pedido, serviceName=nome)), f"T4.{i}.{f}.{nome}")
    for nome in ("worker", "achador2", "Achador", "", None):
        r.check(_recusou("create-service", {"projectId": trava.PROJETO, "name": nome}),
                f"T4.nome.{nome}")


def test_t5_segredos(r):
    ruins = [
        {"TELEGRAM_SESSION": "x"}, {"API_ID": "1"}, {"API_HASH": "x"},
        {"DB_PATH": "/data/foguetao.db"}, {"ML_SESSION_COOKIE": "x"},
        {"ACHADOR_X": "${{worker.TELEGRAM_SESSION}}"},
        {"ACHADOR_X": "${{ worker.SHOPEE_SECRET }}"},
        {"ACHADOR_X": "${{shared.QUALQUER}}"}, {"ACHADOR_X": "TELEGRAM_SESSION"},
        {"SHOPEE_SECRET": "valor-da-chave"}, {"SHOPEE_APP_ID": "123"},
        {"SHOPEE_SECRET": "${{worker.SHOPEE_APP_ID}}"},
        {"SHOPEE_SECRET": "${{worker.TELEGRAM_SESSION}}"},
        {"achador_x": "1"}, {"PATH": "/tmp"}, {"PYTHONPATH": "/tmp"},
    ]
    for i, variaveis in enumerate(ruins):
        for forma in (variaveis, [{"name": n, "value": v} for n, v in variaveis.items()],
                      [f"{n}={v}" for n, v in variaveis.items()], json.dumps(variaveis)):
            r.check(_recusou("set-variables", dict(BASE, variables=forma)),
                    f"T5.{i}.{type(forma).__name__}")
        r.check(_recusou("create-service", {"projectId": trava.PROJETO, "name": "achador",
                                            "config": {"variables": variaveis}}),
                f"T5.{i}.dentro_do_create")


def test_t6_codigo_e_comando(r):
    comandos = ("python main.py", "python -c 'print(1)'", "env", "sh -c env",
                COMANDO + "; env", COMANDO + " && env", "python achador/../main.py",
                "python /tmp/x.py", "python achador/x.py\nenv", " " + COMANDO)
    for c in comandos:
        for campo in ("startCommand", "buildCommand", "preDeployCommand"):
            r.check(_recusou("update-service", dict(BASE, **{campo: c})),
                    f"T6.comando.{campo}.{c!r}")
        r.check(_recusou("update-service", dict(BASE, deploy={"startCommand": c})),
                f"T6.comando_aninhado.{c!r}")
        r.check(_recusou("update-service", dict(BASE, config=json.dumps({"startCommand": c}))),
                f"T6.comando_em_texto.{c!r}")
    fontes = ({"repo": "outro/repo"}, {"source": "outro/repo"}, {},
              {"repo": trava.REPOSITORIO, "branch": "claude/x"},
              {"source": {"repo": "outro/repo"}},
              {"repo": trava.REPOSITORIO, "image": "x/y"})
    for i, fonte in enumerate(fontes):
        r.check(_recusou("connect-service-source", dict(BASE, **fonte)), f"T6.fonte.{i}")
    r.check(_recusou("create-service", {"projectId": trava.PROJETO, "name": "achador",
                                        "image": "x/y"}), "T6.imagem")
    for campo in ("repo", "source", "repository"):
        r.check(_recusou("update-service", dict(BASE, **{campo: "outro/repo"})),
                f"T6.update_com_{campo}")
        r.check(_recusou("create-service", {"projectId": trava.PROJETO, "name": "achador",
                                            campo: "outro/repo"}), f"T6.create_com_{campo}")
    r.check(_recusou("update-service", dict(BASE, numReplicas=2)), "T6.replicas")
    r.check(_recusou("update-service", dict(BASE, regions={"us": {"numReplicas": 5}})),
            "T6.replicas_aninhadas")


def test_t7_na_duvida_recusa(r):
    for i, (f, pedido) in enumerate(CAMINHO_DO_ACHADOR):
        for falta in ("projectId", "serviceId"):
            if falta in pedido:
                torto = copy.deepcopy(pedido)
                del torto[falta]
                r.check(_recusou(f, torto), f"T7.{i}.{f}.sem_{falta}")
        r.check(_recusou(f, dict(pedido, projectId=NOVO)), f"T7.{i}.{f}.outro_projeto")
        r.check(_recusou(f, dict(pedido, environmentId=NOVO)), f"T7.{i}.{f}.outro_ambiente")
        r.check(_recusou(f, None), f"T7.{i}.{f}.sem_pedido")
    r.check(_recusou("set-variables", dict(BASE)), "T7.sem_variaveis")
    for i, estranho in enumerate(("A=b", 7, None, [1], [{"name": "ACHADOR_X"}],
                                  [{"nome": "ACHADOR_X", "value": "1"}])):
        r.check(_recusou("set-variables", dict(BASE, variables=estranho)), f"T7.formato.{i}")
    for servico in ("achador", "", 7, NOVO + " "):
        r.check(_recusou("create-deployment", dict(BASE, serviceId=servico)),
                f"T7.servico.{servico!r}")


def test_t8_pelo_comando_do_settings(r):
    f, pedido = CAMINHO_DO_ACHADOR[2]
    codigo, erro = _pelo_comando(_evento(f, pedido))
    r.check(codigo == 0 and not erro, "T8.achador_segue", f"{codigo} {erro}")
    codigo, erro = _pelo_comando(_evento(f, dict(pedido, serviceId=WORKER)))
    r.check(codigo == 2 and "TRAVA DA RAILWAY" in erro, "T8.worker_bloqueia", f"{codigo} {erro}")
    codigo, erro = _pelo_comando(_evento("search-docs", {"query": trava.SENHA_DE_TESTE}))
    r.check(codigo == 2 and "ativa" in erro, "T8.teste_da_trava", f"{codigo} {erro}")
    for nome, entrada in (("vazia", ""), ("nao_json", "{"), ("lista", "[]"), ("sem_nome", "{}"),
                          ("json_torto_dentro", _evento("update-service", dict(BASE, config="{x")))):
        r.check(_pelo_comando(entrada)[0] == 2, f"T8.entrada_{nome}")
    with tempfile.TemporaryDirectory(prefix="trava_") as tmp:
        leitura = _evento("get-status", {})
        r.check(_pelo_comando(leitura, tmp)[0] == 2, "T8.trava_sumiu")
        pasta = os.path.join(tmp, ".claude", "hooks")
        os.makedirs(pasta)
        destino = os.path.join(pasta, "trava_railway")
        shutil.copy(_ARQUIVO, destino)
        r.check(_pelo_comando(leitura, tmp)[0] == 0, "T8.controle_positivo")
        with open(destino, "w", encoding="utf-8") as f:
            f.write("isto nao e python")
        r.check(_pelo_comando(leitura, tmp)[0] == 2, "T8.trava_quebrada")


def test_t9_settings(r):
    filtro, _ = _comando_do_settings()
    for nome in (P + "update-service", "mcp__claude_ai_Railway__update-service",
                 "mcp__railway__qualquer"):
        r.check(re.fullmatch(filtro, nome), f"T9.filtro_pega.{nome}")
    r.check(not re.fullmatch(filtro, "mcp__github__get_me"), "T9.filtro_so_railway")
    negadas = set(CONFIG["permissions"]["deny"])
    liberadas = {P + f for f in trava._ESCRITA}
    r.check(not negadas & liberadas, "T9.escrita_do_achador_liberada", f"{negadas & liberadas}")
    exigidas = {"mcp__github__merge_pull_request", "mcp__github__enable_pr_auto_merge",
                "Bash(git push origin main)", "Bash(git push origin HEAD:main)",
                "Bash(git push *auto_merge*)", "Read(./.env)", "Read(./**/*.session)"}
    exigidas |= {P + f for f in (
        "accept-deploy", "delete-service", "delete-volume", "delete-service-backup",
        "restore-service-backup", "rename-service", "discard-staged-changes",
        "redeploy", "restart-service", "list-variables", "railway-agent",
        "create-project", "update-volume", "generate-domain")}
    r.check(exigidas <= negadas, "T9.proibicoes_mantidas", f"faltam {exigidas - negadas}")
    for nome in negadas:
        if nome.startswith(P):
            r.check(_recusou(nome[len(P):], dict(BASE)), f"T9.trava_confirma.{nome}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "TRAVA DA RAILWAY"))
