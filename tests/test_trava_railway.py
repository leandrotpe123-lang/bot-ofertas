"""TRAVA DA RAILWAY — o Claude Code mexe no `achador` e em mais nada.

Prova .claude/hooks/trava_railway e o .claude/settings.json que a liga:

  T1  leitura só pelo nome exato; a que mostra segredo ou é nova, não
  T2  ferramenta fora da lista é recusada, inclusive uma que ainda não existe
  T3  fase 1 (sem id): só criar o `achador` vazio, e o dono confirma na tela;
      fase 2 (id fixo): criar é recusado, e o resto exige exatamente esse id
  T4  worker, volume dele, sondas antigas e qualquer outro serviço: nunca
  T5  nem a sessão do Telegram, nem valor de chave, nem outra referência
  T6  só código da main deste repositório, só comando do achador, uma réplica
  T7  na dúvida, recusa: pedido torto, sem alvo, JSON escondido em texto
  T8  o comando do settings.json bloqueia de verdade, e também quando a trava
      quebra, some ou demora
  T9  o settings.json não perdeu nenhuma outra proibição, e o GitLab parado
      (cujo job `deploy` poria código antigo no worker) não recebe merge
  T10 o ACHADOR_ID gravado é vazio ou um id de verdade, fora dos protegidos
"""
import copy
import importlib.machinery
import importlib.util
import json
import os
import re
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

OUTRO = "99999999-8888-7777-6666-555555555555"
CRIAR = {"projectId": trava.PROJETO, "name": "achador"}
# Tudo o que a fase 2 libera, já com o id fixo.
CONFIGURAR = [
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


def _recusou(ferramenta, pedido, achador=NOVO):
    """Motivo da recusa, ou "" se passou. `achador` é o id fixo na trava:
    preenchido é a fase 2, vazio é a fase 1."""
    guardado, trava.ACHADOR_ID = trava.ACHADOR_ID, achador
    try:
        trava.conferir(P + ferramenta, pedido)
        return ""
    except trava.Recusa as motivo:
        return str(motivo) or "recusa"
    finally:
        trava.ACHADOR_ID = guardado


def _comando_do_settings():
    (regra,) = CONFIG["hooks"]["PreToolUse"]
    (hook,) = regra["hooks"]
    return regra["matcher"], hook["command"]


def _copia_da_trava(tmp, achador):
    """Raiz falsa com a trava real e o id pedido, para testar pelo comando."""
    pasta = os.path.join(tmp, ".claude", "hooks")
    os.makedirs(pasta, exist_ok=True)
    with open(_ARQUIVO, encoding="utf-8") as f:
        fonte = f.read()
    fonte, trocas = re.subn(r'(?m)^ACHADOR_ID = "[^"]*"', f'ACHADOR_ID = "{achador}"', fonte)
    assert trocas == 1, "a trava não tem uma linha ACHADOR_ID"
    destino = os.path.join(pasta, "trava_railway")
    with open(destino, "w", encoding="utf-8") as f:
        f.write(fonte)
    return destino


def _pelo_comando(entrada, raiz=RAIZ):
    r = subprocess.run(["sh", "-c", _comando_do_settings()[1]], input=entrada,
                       env=dict(os.environ, CLAUDE_PROJECT_DIR=raiz),
                       capture_output=True, text=True, timeout=30)
    return r.returncode, r.stderr, r.stdout


def _evento(ferramenta, pedido):
    return json.dumps({"tool_name": P + ferramenta, "tool_input": pedido})


def test_t1_leitura(r):
    for f in ("get-status", "get-bill", "list-services", "describe-service",
              "railql-query", "search-docs", "fetch-docs", "get-service-config"):
        r.check(not _recusou(f, {"projectId": "x", "serviceId": WORKER}),
                f"T1.passa.{f}", _recusou(f, {}))
    for f in ("list-variables", "get-bucket-credentials", "get-bucket-file",
              "get-function-source-code", "get-cloud-agent-transcript"):
        r.check(_recusou(f, {}), f"T1.nao_liberada.{f}")
    for f in ("get-secrets", "list-tokens", "describe-variables", "search-logs-x",
              "railql-write", "get-", "list-", "get-status2", "xget-status", "GET-STATUS"):
        r.check(_recusou(f, {}), f"T1.leitura_desconhecida.{f}")


def test_t2_fora_da_lista(r):
    for f in ("restore-service-backup", "delete-service-backup", "rename-service",
              "delete-service", "redeploy", "restart-service", "accept-deploy",
              "discard-staged-changes", "railway-agent", "create-sandbox",
              "sandbox-fork", "run-cloud-agent-task", "create-automation",
              "create-environment", "restore-database-to-time",
              "ferramenta-que-ainda-nao-existe", "", "getaway"):
        for achador in ("", NOVO):
            r.check(_recusou(f, dict(BASE), achador), f"T2.recusa.{f or 'vazia'}.{bool(achador)}")


def test_t3_as_duas_fases(r):
    completo = dict(CRIAR, environmentId=trava.AMBIENTE)
    for pedido in (CRIAR, completo):
        r.check(not _recusou("create-service", pedido, ""), "T3.fase1.cria",
                _recusou("create-service", pedido, ""))
        r.check(_recusou("create-service", pedido, NOVO), "T3.fase2.nao_cria_outro")
    for extra in ({"repo": trava.REPOSITORIO}, {"source": {"repo": trava.REPOSITORIO}},
                  {"variables": CHAVES}, {"startCommand": COMANDO}, {"image": "x/y"},
                  {"serviceId": NOVO}, {"staged": True}, {"qualquer": 1}):
        r.check(_recusou("create-service", dict(CRIAR, **extra), ""),
                f"T3.fase1.so_vazio.{next(iter(extra))}")
    for nome in ("worker", "achador2", "Achador", "achador ", "", None):
        r.check(_recusou("create-service", dict(CRIAR, name=nome), ""), f"T3.nome.{nome!r}")
    for i, (f, pedido) in enumerate(CONFIGURAR):
        r.check(not _recusou(f, pedido), f"T3.fase2.{i}.{f}", _recusou(f, pedido))
        r.check(_recusou(f, pedido, ""), f"T3.fase1.{i}.{f}.bloqueada")
        r.check(_recusou(f, dict(pedido, serviceId=""), ""), f"T3.fase1.{i}.{f}.id_vazio")


def test_t4_so_o_achador(r):
    for i, (f, pedido) in enumerate(CONFIGURAR):
        for alvo in (OUTRO, WORKER, WORKER.upper(), VOLUME, SONDA_A, SONDA_B,
                     NOVO.replace("1", "2"), NOVO + " ", NOVO[:-1], "achador", "", 7, None):
            r.check(_recusou(f, dict(pedido, serviceId=alvo)), f"T4.{i}.{f}.{alvo!r}")
        for alvo in (OUTRO, WORKER, VOLUME, SONDA_A, SONDA_B):
            r.check(_recusou(f, dict(pedido, alvo=[{"serviceId": alvo}])),
                    f"T4.{i}.{f}.escondido")
        for alvo in (WORKER, VOLUME, SONDA_A, SONDA_B):
            r.check(_recusou(f, dict(pedido, outro=[{"x": alvo}])), f"T4.{i}.{f}.citado")
            r.check(_recusou(f, dict(pedido, serviceId=alvo), alvo), f"T4.{i}.{f}.mesmo_fixado")
        for nome in ("worker", "Worker", "sonda-sessao-e50", "sonda-nav-e51"):
            r.check(_recusou(f, dict(pedido, serviceName=nome)), f"T4.{i}.{f}.{nome}")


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
        r.check(_recusou("update-service", dict(BASE, config={"variables": variaveis})),
                f"T5.{i}.dentro_do_update")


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
    r.check(_recusou("update-service", dict(BASE, image="x/y")), "T6.imagem")
    for campo in ("repo", "source", "repository"):
        r.check(_recusou("update-service", dict(BASE, **{campo: "outro/repo"})),
                f"T6.update_com_{campo}")
    r.check(_recusou("update-service", dict(BASE, numReplicas=2)), "T6.replicas")
    r.check(_recusou("update-service", dict(BASE, regions={"us": {"numReplicas": 5}})),
            "T6.replicas_aninhadas")


def test_t7_na_duvida_recusa(r):
    for i, (f, pedido) in enumerate(CONFIGURAR):
        for falta in ("projectId", "serviceId"):
            torto = copy.deepcopy(pedido)
            del torto[falta]
            r.check(_recusou(f, torto), f"T7.{i}.{f}.sem_{falta}")
        r.check(_recusou(f, dict(pedido, projectId=NOVO)), f"T7.{i}.{f}.outro_projeto")
        r.check(_recusou(f, dict(pedido, environmentId=NOVO)), f"T7.{i}.{f}.outro_ambiente")
        r.check(_recusou(f, None), f"T7.{i}.{f}.sem_pedido")
    for troca in ({"projectId": OUTRO}, {"environmentId": OUTRO}, {"projectId": None}):
        r.check(_recusou("create-service", dict(CRIAR, **troca), ""), f"T7.criar.{troca}")
    r.check(_recusou("set-variables", dict(BASE)), "T7.sem_variaveis")
    for i, estranho in enumerate(("A=b", 7, None, [1], [{"name": "ACHADOR_X"}],
                                  [{"nome": "ACHADOR_X", "value": "1"}])):
        r.check(_recusou("set-variables", dict(BASE, variables=estranho)), f"T7.formato.{i}")


def test_t8_pelo_comando_do_settings(r):
    f, pedido = CONFIGURAR[0]
    leitura = _evento("get-status", {})
    with tempfile.TemporaryDirectory(prefix="trava_") as tmp:
        r.check(_pelo_comando(leitura, tmp)[0] == 2, "T8.trava_sumiu")

        _copia_da_trava(tmp, "")
        codigo, erro, saida = _pelo_comando(_evento("create-service", CRIAR), tmp)
        decisao = json.loads(saida or "{}").get("hookSpecificOutput", {})
        r.check(codigo == 0 and decisao.get("permissionDecision") == "ask"
                and decisao.get("hookEventName") == "PreToolUse",
                "T8.fase1.criar_pergunta_ao_dono", f"{codigo} {erro} {saida}")
        r.check(_pelo_comando(_evento(f, pedido), tmp)[0] == 2, "T8.fase1.configurar_bloqueia")

        destino = _copia_da_trava(tmp, NOVO)
        codigo, erro, saida = _pelo_comando(_evento(f, pedido), tmp)
        r.check((codigo, erro, saida) == (0, "", ""), "T8.fase2.achador_segue",
                f"{codigo} {erro} {saida}")
        r.check(_pelo_comando(_evento("create-service", CRIAR), tmp)[0] == 2,
                "T8.fase2.criar_bloqueia")
        for alvo in (WORKER, OUTRO):
            codigo, erro, _ = _pelo_comando(_evento(f, dict(pedido, serviceId=alvo)), tmp)
            r.check(codigo == 2 and "TRAVA DA RAILWAY" in erro, f"T8.fase2.bloqueia.{alvo}")
        r.check(_pelo_comando(_evento("update-service", dict(BASE, config="{x")), tmp)[0] == 2,
                "T8.json_torto_dentro")
        r.check(_pelo_comando(leitura, tmp)[0] == 0, "T8.controle_positivo")

        with open(destino, "w", encoding="utf-8") as arquivo:
            arquivo.write("isto nao e python")
        r.check(_pelo_comando(leitura, tmp)[0] == 2, "T8.trava_quebrada")

    codigo, erro, _ = _pelo_comando(_evento("search-docs", {"query": trava.SENHA_DE_TESTE}))
    r.check(codigo == 2 and "ativa" in erro, "T8.teste_da_trava", f"{codigo} {erro}")
    for nome, entrada in (("vazia", ""), ("nao_json", "{"), ("lista", "[]"), ("sem_nome", "{}")):
        r.check(_pelo_comando(entrada)[0] == 2, f"T8.entrada_{nome}")
    hook = CONFIG["hooks"]["PreToolUse"][0]["hooks"][0]
    r.check(hook.get("onFailure") == "block" and 0 < hook.get("timeout", 0) <= 30,
            "T8.demora_tambem_bloqueia", f"{hook}")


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
    gitlab = {"mcp__gitlab__" + f for f in (
        "accept_merge_request", "add_commit", "apply_suggestion", "save_merge_request",
        "save_pipeline", "save_pipeline_job", "save_project")}
    r.check(gitlab <= negadas, "T9.gitlab_parado", f"faltam {gitlab - negadas}")
    for nome in negadas:
        if nome.startswith(P):
            r.check(_recusou(nome[len(P):], dict(BASE)), f"T9.trava_confirma.{nome}")


def test_t10_id_gravado(r):
    r.check(trava.ACHADOR_ID == "" or re.fullmatch(
        r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", trava.ACHADOR_ID),
        "T10.formato", trava.ACHADOR_ID)
    r.check(trava.ACHADOR_ID not in trava.PROTEGIDOS, "T10.fora_dos_protegidos")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "TRAVA DA RAILWAY"))
