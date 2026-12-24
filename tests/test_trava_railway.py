"""TRAVA DA RAILWAY — o Claude Code mexe no `achador` e em mais nada.

Prova .claude/hooks/trava_railway e o .claude/settings.json que a liga:

  T1  a investigação continua inteira: logs, métricas, deploys, diagnóstico,
      configuração e estado do worker e do achador; sem valor de credencial
  T2  ferramenta fora da lista é recusada, inclusive uma que ainda não existe
  T3  fase 1 (sem id): só criar o `achador` vazio, e o dono confirma na tela;
      fase 2 (id fixo): criar é recusado, e o resto exige exatamente esse id
  T4  worker, volume dele, sondas antigas e qualquer outro serviço: nunca
  T5  nem a sessão do Telegram, nem valor de chave, nem outra referência
  T6  só comando do achador, só repositório e branch autorizados
  T7  projeto, ambiente e serviço explícitos em toda escrita; campo a mais, a
      menos ou em outro formato é recusado
  T8  o comando do settings.json bloqueia de verdade, e também quando a trava
      quebra, some ou demora
  T9  o settings.json não perdeu nenhuma outra proibição, e o GitLab parado
      (cujo job `deploy` poria código antigo no worker) não recebe merge
  T10 o id e a região gravados são de verdade, fora dos protegidos, e a trava
      como está no disco só aceita esse serviço e não cria outro
  T11 só o commit que está na `main` agora é ligado ao achador
  T12 exatamente uma região, a que foi lida do serviço, com uma réplica
  T13 CPU, memória, prazo, agendamento e tamanho do volume têm limite
  T14 merge, auto-merge e push na main negados nas formas usuais (filtro de
      texto do Claude Code, não barreira do GitHub)
  T15 matriz estática: a trava exige os campos conferidos pelo revisor nos
      esquemas reais, e nenhum outro (não lê o esquema do servidor da Railway)
  T16 nenhuma ligação de código ao vivo, que valeria em todos os ambientes
"""
import copy
import fnmatch
import importlib.machinery
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
import urllib.error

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
CRIAR = {"projectId": trava.PROJETO, "environmentId": trava.AMBIENTE, "name": "achador"}
BASE = {"projectId": trava.PROJETO, "environmentId": trava.AMBIENTE, "serviceId": NOVO}
OUTRO = "99999999-8888-7777-6666-555555555555"
CHAVES = {"SHOPEE_APP_ID": "${{worker.SHOPEE_APP_ID}}",
          "SHOPEE_SECRET": "${{worker.SHOPEE_SECRET}}"}
COMANDO = "timeout -k 10 300 python -u testes_ml/sonda_shopee_ofertas.py"
COLETOR = "timeout -k 10 60 python -u achador/coletor.py"
MAIN = "a1b2c3d4e5" * 4      # o commit que o GitHub falso diz estar na main
OUTRO_COMMIT = "0f" * 20
REGIAO = "regiao-lida"       # de mentira, como o id NOVO; os reais estão no T10

SERVICO = dict(BASE, startCommand=COMANDO, cronSchedule="17 3 * * *",
               restartPolicyType="NEVER", limits={"vCPUs": 0.5, "memoryGB": 0.5},
               regions={REGIAO: {"numReplicas": 1}})
FONTE = dict(BASE, repo=trava.REPOSITORIO, branch="main", commitSha=MAIN, staged=True)
# Tudo o que a fase 2 libera, já com o id e a região fixos.
CONFIGURAR = [
    ("set-variables", dict(BASE, variables=CHAVES)),
    ("set-variables", dict(BASE, variables=dict(CHAVES, ACHADOR_TETO="500"))),
    ("update-service", SERVICO),
    ("update-service", dict(SERVICO, startCommand=COLETOR, cronSchedule="*/15 * * * *",
                            limits={"vCPUs": 0.25, "memoryGB": 0.25})),
    ("connect-service-source", FONTE),
    ("create-volume", dict(BASE, mountPath="/data", sizeMB=1024)),
]

# CONTRATO: os campos que a trava exige em cada ferramenta. Em 24/12/2026 o
# ChatGPT, que revisou o PR, conferiu TODOS à mão contra os esquemas reais da
# Railway: os nomes existem. `sizeMB` entrou depois, no mesmo dia: o Claude Code
# passou a ver os esquemas e leu lá o nome e o tipo. Alguns são opcionais lá (`environmentId`,
# `serviceId`, `name`) e obrigatórios aqui de propósito, para a Railway não
# escolher um destino padrão; `commitSha` lá aceita de 7 a 40 caracteres.
# É uma MATRIZ ESTÁTICA: nenhum teste consulta o servidor da Railway. Se ela
# mudar um esquema, estes testes continuam verdes; quem percebe é a trava,
# recusando, ou a ferramenta, devolvendo erro.
CONTRATO = {
    "create-service": {"projectId", "environmentId", "name"},
    "connect-service-source": {"projectId", "environmentId", "serviceId", "repo", "branch",
                               "commitSha", "staged"},
    "update-service": {"projectId", "environmentId", "serviceId", "startCommand",
                       "cronSchedule", "restartPolicyType", "limits", "regions"},
    "set-variables": {"projectId", "environmentId", "serviceId", "variables"},
    "create-volume": {"projectId", "environmentId", "serviceId", "mountPath", "sizeMB"},
}


def _github_falso(resposta):
    """Troca a consulta ao GitHub. `resposta` é o texto devolvido ou um erro."""
    class Resposta:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def read(self, _tamanho):
            return resposta

    def abrir(pedido, timeout):
        abrir.pedidos.append(pedido.full_url)
        if isinstance(resposta, Exception):
            raise resposta
        return Resposta()
    abrir.pedidos = []
    return abrir


# Nenhum teste deste arquivo usa a rede: sem isto, a consulta seria real.
trava.urllib.request.urlopen = _github_falso(MAIN.encode())


def _recusou(ferramenta, pedido, achador=NOVO, regiao=REGIAO):
    """Motivo da recusa, ou "" se passou. `achador` é o id fixo na trava:
    preenchido é a fase 2, vazio é a fase 1."""
    guardado = trava.ACHADOR_ID, trava.ACHADOR_REGIAO
    trava.ACHADOR_ID, trava.ACHADOR_REGIAO = achador, regiao
    try:
        trava.conferir(P + ferramenta, pedido)
        return ""
    except trava.Recusa as motivo:
        return str(motivo) or "recusa"
    finally:
        trava.ACHADOR_ID, trava.ACHADOR_REGIAO = guardado


def _comando_do_settings():
    (regra,) = CONFIG["hooks"]["PreToolUse"]
    (hook,) = regra["hooks"]
    return regra["matcher"], hook["command"]


def _copia_da_trava(tmp, achador):
    """Raiz falsa com a trava real, o id pedido e a região dos testes."""
    pasta = os.path.join(tmp, ".claude", "hooks")
    os.makedirs(pasta, exist_ok=True)
    with open(_ARQUIVO, encoding="utf-8") as f:
        fonte = f.read()
    for nome, valor in (("ACHADOR_ID", achador), ("ACHADOR_REGIAO", REGIAO)):
        fonte, trocas = re.subn(rf'(?m)^{nome} = "[^"]*"', f'{nome} = "{valor}"', fonte)
        assert trocas == 1, f"a trava não tem uma linha {nome}"
    destino = os.path.join(pasta, "trava_railway")
    with open(destino, "w", encoding="utf-8") as f:
        f.write(fonte)
    return destino


def _pelo_comando(entrada, raiz=RAIZ, **ambiente):
    r = subprocess.run(["sh", "-c", _comando_do_settings()[1]], input=entrada,
                       env=dict(os.environ, CLAUDE_PROJECT_DIR=raiz, **ambiente),
                       capture_output=True, text=True, timeout=30)
    return r.returncode, r.stderr, r.stdout


def _evento(ferramenta, pedido):
    return json.dumps({"tool_name": P + ferramenta, "tool_input": pedido})


def test_t1_investigacao(r):
    # O que o dono exigiu manter em 24/12/2026. Tirar um nome daqui é tirar
    # do engenheiro um instrumento de investigação.
    exigidas = {
        "railql-query", "railql-schema", "railql-validate",        # logs e métricas
        "list-deployments", "get-deployment-diagnosis",            # deploys
        "describe-service", "get-service-config", "describe-environment",
        "get-staged-changes", "list-services", "list-projects",    # configuração
        "get-status", "environment-status", "list-service-backups",  # estado
        "get-observability-dashboard", "list-dashboard-items", "get-tracing",
        "get-bill", "search-docs", "fetch-docs"}
    r.check(exigidas <= trava._LEITURA, "T1.exigidas", f"faltam {exigidas - trava._LEITURA}")
    negadas = set(CONFIG["permissions"]["deny"])
    for achador in ("", NOVO):
        for servico in (WORKER, NOVO, SONDA_A):
            for f in sorted(trava._LEITURA):
                r.check(not _recusou(f, dict(BASE, serviceId=servico), achador),
                        f"T1.passa.{f}.{servico[:4]}.{bool(achador)}")
        for servico in ("worker", "achador"):
            consulta = {"projectId": trava.PROJETO, "query":
                        f'logs{{service={servico} "SYNC_FALHOU"}}'}
            r.check(not _recusou("railql-query", consulta, achador), f"T1.logs.{servico}")
    for f in trava._LEITURA:
        r.check(P + f not in negadas, f"T1.settings_nao_nega.{f}")
    for regra in negadas:
        r.check(not regra.startswith(("Grep", "Glob", "Edit", "Write"))
                and (not regra.startswith("Read") or ".env" in regra or ".session" in regra),
                f"T1.codigo_inteiro_legivel.{regra}")
    for f in ("list-variables", "get-bucket-credentials", "get-bucket-file",
              "get-function-source-code", "get-cloud-agent-transcript", "list-webhooks"):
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
              "create-deployment", "run-cron",
              "ferramenta-que-ainda-nao-existe", "", "getaway"):
        for achador in ("", NOVO):
            r.check(_recusou(f, dict(BASE), achador), f"T2.recusa.{f or 'vazia'}.{bool(achador)}")


def test_t3_as_duas_fases(r):
    r.check(not _recusou("create-service", CRIAR, ""), "T3.fase1.cria",
            _recusou("create-service", CRIAR, ""))
    r.check(_recusou("create-service", CRIAR, NOVO), "T3.fase2.nao_cria_outro")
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
        # Id gravado e região ainda não lida: só o que depende dela espera.
        r.check(bool(_recusou(f, pedido, regiao="")) is (f == "update-service"),
                f"T3.sem_regiao.{i}.{f}")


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
    ruins += [{f"ACHADOR_{n}": "abc"} for n in ("TOKEN", "SESSION", "COOKIE", "SENHA", "API_KEY")]
    ruins += [{"ACHADOR_X": v} for v in ("a" * 61, "$HOME", "a;b", "{}", "a\nb", 7, None, ["a"])]
    for i, variaveis in enumerate(ruins):
        for forma in (variaveis, dict(CHAVES, **variaveis)):
            r.check(_recusou("set-variables", dict(BASE, variables=forma)),
                    f"T5.{i}.{len(forma)}")
        r.check(_recusou("update-service", dict(SERVICO, variables=variaveis)),
                f"T5.{i}.dentro_do_update")


def test_t6_codigo_e_comando(r):
    comandos = ("python main.py", "timeout -k 10 60 python -u main.py", "env", "sh -c env",
                "python -u achador/coletor.py", COMANDO + "; env", COMANDO + " && env",
                "timeout -k 10 60 python -u achador/../main.py", COMANDO + "\n", " " + COMANDO,
                "timeout -k 10 60 python -u /tmp/x.py", COLETOR + "\nenv", "", None, [COLETOR],
                "timeout 60 python -u achador/coletor.py")
    for c in comandos:
        r.check(_recusou("update-service", dict(SERVICO, startCommand=c)), f"T6.comando.{c!r}")
    for i, troca in enumerate(({"repo": "outro/repo"}, {"repo": None}, {"branch": "claude/x"},
                               {"branch": None}, {"branch": "refs/heads/main"})):
        r.check(_recusou("connect-service-source", dict(FONTE, **troca)), f"T6.fonte.{i}")
    for caminho in ("/", "/app", "/data/", None):
        r.check("/data" in _recusou("create-volume", dict(BASE, mountPath=caminho, sizeMB=500)),
                f"T6.volume.{caminho}")


def test_t7_alvo_explicito_e_campos_exatos(r):
    todas = [("create-service", CRIAR, "")] + [(f, p, NOVO) for f, p in CONFIGURAR]
    for i, (f, pedido, achador) in enumerate(todas):
        r.check(not _recusou(f, pedido, achador), f"T7.{i}.{f}.controle")
        for campo in pedido:
            torto = copy.deepcopy(pedido)
            del torto[campo]
            motivo = _recusou(f, torto, achador)
            r.check(motivo, f"T7.{i}.{f}.sem_{campo}")
            if campo in ("projectId", "environmentId"):
                r.check(f"{campo} ausente" in motivo, f"T7.{i}.{f}.motivo_{campo}", motivo)
        for campo in ("projectId", "environmentId"):
            for valor in (OUTRO, "", "production", None, [pedido[campo]], pedido[campo].upper()):
                r.check(_recusou(f, dict(pedido, **{campo: valor}), achador),
                        f"T7.{i}.{f}.{campo}.{valor!r}")
        for extra in ("region", "buildCommand", "preDeployCommand", "image", "source",
                      "config", "serviceName", "volumeId", "overlapSeconds", "confirm",
                      "limitOverride", "numReplicas", "multiRegionConfig", "environmentIds"):
            r.check(_recusou(f, dict(pedido, **{extra: "x"}), achador),
                    f"T7.{i}.{f}.a_mais_{extra}")
        for torto in (None, [], "x", json.dumps(pedido)):
            r.check(_recusou(f, torto, achador), f"T7.{i}.{f}.formato_{type(torto).__name__}")
    # `variables` é um objeto de nomes e valores; nenhum outro formato existe.
    lista = [{"name": n, "value": v} for n, v in CHAVES.items()]
    for i, torto in enumerate((lista, [f"{n}={v}" for n, v in CHAVES.items()], json.dumps(CHAVES),
                               list(CHAVES.items()), "A=b", 7, None, [], {}, {"ACHADOR_X": 7},
                               {"ACHADOR_X": None}, {"ACHADOR_X": {"value": "1"}})):
        r.check(_recusou("set-variables", dict(BASE, variables=torto)), f"T7.variaveis.{i}")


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
        # Porta fechada no lugar da rede: sem confirmar a main, não liga o código.
        codigo, erro, _ = _pelo_comando(_evento("connect-service-source", FONTE), tmp,
                                        https_proxy="http://127.0.0.1:9")
        r.check(codigo == 2 and "não consegui confirmar" in erro, "T8.sem_rede_nao_liga",
                f"{codigo} {erro}")
        for alvo in (WORKER, OUTRO):
            codigo, erro, _ = _pelo_comando(_evento(f, dict(pedido, serviceId=alvo)), tmp)
            r.check(codigo == 2 and "TRAVA DA RAILWAY" in erro, f"T8.fase2.bloqueia.{alvo}")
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
    liberadas = {P + f for f in trava._CAMPOS}
    r.check(not negadas & liberadas, "T9.escrita_do_achador_liberada", f"{negadas & liberadas}")
    exigidas = {"mcp__github__merge_pull_request", "mcp__github__enable_pr_auto_merge",
                "Bash(git push origin main)", "Bash(git push origin HEAD:main)",
                "Bash(git push *auto_merge*)", "Read(./.env)", "Read(./**/*.session)"}
    exigidas |= {P + f for f in (
        "accept-deploy", "delete-service", "delete-volume", "delete-service-backup",
        "restore-service-backup", "rename-service", "discard-staged-changes",
        "redeploy", "restart-service", "list-variables", "railway-agent",
        "create-project", "update-volume", "generate-domain", "create-deployment",
        "run-cron")}
    r.check(exigidas <= negadas, "T9.proibicoes_mantidas", f"faltam {exigidas - negadas}")
    gitlab = {"mcp__gitlab__" + f for f in (
        "accept_merge_request", "add_commit", "apply_suggestion", "save_merge_request",
        "save_pipeline", "save_pipeline_job", "save_project")}
    r.check(gitlab <= negadas, "T9.gitlab_parado", f"faltam {gitlab - negadas}")
    for nome in negadas:
        if nome.startswith(P):
            r.check(_recusou(nome[len(P):], dict(BASE)), f"T9.trava_confirma.{nome}")


def test_t10_id_e_regiao_gravados(r):
    r.check(re.fullmatch(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", trava.ACHADOR_ID),
            "T10.formato", trava.ACHADOR_ID)
    r.check(trava.ACHADOR_ID not in trava.PROTEGIDOS, "T10.fora_dos_protegidos")
    r.check(re.fullmatch(r"[a-z]+-[a-z0-9-]+", trava.ACHADOR_REGIAO), "T10.formato_da_regiao",
            trava.ACHADOR_REGIAO)
    # A trava do disco, sem trocar id nem região, pelo comando do settings.json.
    real = dict(SERVICO, serviceId=trava.ACHADOR_ID,
                regions={trava.ACHADOR_REGIAO: {"numReplicas": 1}})
    r.check(_pelo_comando(_evento("update-service", real)) == (0, "", ""), "T10.o_achador_passa",
            f'{_pelo_comando(_evento("update-service", real))}')
    r.check(_pelo_comando(_evento("create-service", CRIAR))[0] == 2, "T10.nao_cria_outro")
    for alvo in (NOVO, OUTRO, WORKER, SONDA_A, SONDA_B, trava.ACHADOR_ID[:-1], ""):
        r.check(_pelo_comando(_evento("update-service", dict(real, serviceId=alvo)))[0] == 2,
                f"T10.outro_alvo.{alvo}")
    for regioes in (SERVICO["regions"], {"us-east4": {"numReplicas": 1}}):
        r.check(_pelo_comando(_evento("update-service", dict(real, regions=regioes)))[0] == 2,
                f"T10.outra_regiao.{next(iter(regioes))}")


def test_t11_so_o_commit_da_main(r):
    def ligar(commit, resposta, **troca):
        antes = trava.urllib.request.urlopen
        trava.urllib.request.urlopen = falso = _github_falso(resposta)
        try:
            return (_recusou("connect-service-source", dict(FONTE, commitSha=commit, **troca)),
                    falso.pedidos)
        finally:
            trava.urllib.request.urlopen = antes

    motivo, pedidos = ligar(MAIN, MAIN.encode() + b"\n")
    r.check(not motivo, "T11.main_passa", motivo)
    r.check(pedidos == ["https://api.github.com/repos/leandrotpe123-lang/bot-ofertas/commits/main"],
            "T11.pergunta_ao_repositorio_certo", f"{pedidos}")
    r.check("não é o commit" in ligar(OUTRO_COMMIT, MAIN.encode())[0], "T11.outro_commit")
    sem = {c: v for c, v in FONTE.items() if c != "commitSha"}
    r.check(_recusou("connect-service-source", sem), "T11.sem_commit")
    for torto in (MAIN[:7], MAIN.upper(), MAIN + " ", "main", "HEAD", "", None, [MAIN], 7):
        motivo, pedidos = ligar(torto, MAIN.encode())
        r.check(motivo and not pedidos, f"T11.formato.{torto!r}")
    # A ferramenta de deploy cria um serviço novo: não é por ela que se
    # escolhe commit, e ela não passa com campo nenhum.
    for pedido in (dict(BASE, commitSha=MAIN), dict(CRIAR), dict(BASE), {}):
        for achador in ("", NOVO):
            r.check(_recusou("create-deployment", pedido, achador), "T11.create_deployment")
    # GitHub fora do ar, limite estourado ou resposta estranha: não liga.
    for resposta in (urllib.error.URLError("x"), TimeoutError(), OSError(), b"", b"Not Found",
                     b"\xff\xfe", MAIN[:20].encode(),
                     urllib.error.HTTPError("u", 403, "x", None, None)):
        r.check("não consegui confirmar" in ligar(MAIN, resposta)[0],
                f"T11.sem_confirmacao.{resposta!r}")


def test_t12_uma_regiao_uma_replica(r):
    def recusou(regioes, **troca):
        return _recusou("update-service", dict(SERVICO, regions=regioes, **troca))

    um = {"numReplicas": 1}
    r.check(not recusou({REGIAO: um}), "T12.a_regiao_lida_passa", recusou({REGIAO: um}))
    for n in (0, 2, 5, -1, True, 1.0, "1", None, [1]):
        r.check(recusou({REGIAO: {"numReplicas": n}}), f"T12.numero.{n!r}")
    for i, torto in enumerate((
            {REGIAO: um, "us-west2": um}, {REGIAO: um, "us-west2": {"numReplicas": 0}},
            {REGIAO: um, "us-west2": None}, {"us-west2": um}, {REGIAO.upper(): um}, {"": um},
            {}, None, [REGIAO], REGIAO, {REGIAO: 1}, {REGIAO: None}, {REGIAO: {}},
            {REGIAO: dict(um, outro=1)}, json.dumps({REGIAO: um}))):
        r.check(recusou(torto), f"T12.regioes.{i}")
    # Região não lida: nenhum mapa serve, nem o que repete o vazio.
    for regioes in ({REGIAO: um}, {"us-west2": um}, {"": um}, {}):
        r.check("ainda não foi lida" in _recusou(
            "update-service", dict(SERVICO, regions=regioes), regiao=""), "T12.nao_adivinha")
    for campo, valor in (("numReplicas", 1), ("region", REGIAO), ("multiRegionConfig", {REGIAO: um})):
        r.check(_recusou("update-service", dict(SERVICO, **{campo: valor})), f"T12.a_mais.{campo}")
        sem = {c: v for c, v in SERVICO.items() if c != "regions"}
        r.check(_recusou("update-service", dict(sem, **{campo: valor})), f"T12.no_lugar.{campo}")


def test_t13_limites_de_recurso_e_agendamento(r):
    def recusou(**troca):
        return _recusou("update-service", dict(SERVICO, **troca))

    def limites(**troca):
        return dict(SERVICO["limits"], **troca)

    for campo in ("vCPUs", "memoryGB"):
        for valor in (0.51, 1, 8, 0, -1, True, "0.5", None, [0.5], float("nan"), float("inf")):
            r.check(recusou(limits=limites(**{campo: valor})), f"T13.{campo}.{valor!r}")
        for valor in (0.5, 0.1):
            r.check(not recusou(limits=limites(**{campo: valor})), f"T13.{campo}.passa.{valor}")
    for i, torto in enumerate((None, {}, [], "x", {"vCPUs": 0.5}, {"memoryGB": 0.5},
                               limites(diskGB=1), {"cpu": 0.5, "memoryGB": 0.5},
                               {"vCPUs": 0.5, "memoryBytes": 1}, json.dumps(limites()),
                               {"containers": {"cpu": 0.5, "memoryBytes": 1}})):
        r.check(recusou(limits=torto), f"T13.sem_limite.{i}")
    sem = {c: v for c, v in SERVICO.items() if c != "limits"}
    r.check(_recusou("update-service", dict(sem, limitOverride={"containers": {
        "cpu": 0.5, "memoryBytes": 512 * 1024 * 1024}})), "T13.campo_inventado")
    for politica in ("ALWAYS", "ON_FAILURE", "never", "", None):
        r.check(recusou(restartPolicyType=politica), f"T13.reinicio.{politica!r}")

    def execucao(segundos, cron):
        return recusou(startCommand=f"timeout -k 10 {segundos} python -u achador/coletor.py",
                       cronSchedule=cron)

    # (prazo, cron, o agendamento cabe em 3 h por dia?), contando os 10 s do `-k`
    for prazo, cron, cabe in (
            (600, "0 3 * * *", True), (601, "0 3 * * *", False), (9999, "0 3 * * *", False),
            (440, "0 * * * *", True), (441, "0 * * * *", False),
            (27, "*/5 * * * *", True), (28, "*/5 * * * *", False),
            (440, "*/5 0-1 * * *", True), (441, "*/5 0,1 * * *", False),
            (590, "0,30 0-8 * * *", True), (591, "0,30 0-8 * * *", False),
            (590, "5/30 6/6,12-14,0-23/8 * * *", True), (60, "* * * * *", False)):
        r.check(bool(execucao(prazo, cron)) is not cabe, f"T13.tempo.{prazo}.{cron}",
                execucao(prazo, cron))
    for cron in (None, "", "0", "0 0 * *", "0 0 1 * *", "0 0 * * 1", "0 0 * * * *", "60 * * * *",
                 "0 24 * * *", "5-1 * * * *", "*/0 * * * *", "@hourly", "a * * * *", "0  0 * * *",
                 "-1 * * * *", "0, * * * *", 7, ["0"], "0 0 * * *\n"):
        r.check(execucao(1, cron), f"T13.cron_torto.{cron!r}")
    r.check(execucao(0, "0 3 * * *"), "T13.prazo_zero_seria_sem_prazo")

    # Regra da Railway: 5 minutos entre quaisquer duas execuções, inclusive na
    # virada da hora. Com 1 s de prazo o teto diário não esconde o motivo.
    def perto_demais(cron):
        return "menos de 5 minutos" in execucao(1, cron)

    for cron in ("* * * * *", "*/2 * * * *", "*/3 * * * *", "*/4 * * * *", "*/7 * * * *",
                 "0,3 * * * *", "0,30,34 * * * *", "10-12 * * * *", "0-59/4 * * * *",
                 "3/4 * * * *", "0,3 5 * * *",
                 "0,58 * * * *", "56,0 * * * *", "0,56 7,8 * * *", "0-56/7 7-8 * * *",
                 "0,59 0,23 * * *", "0,56 */23 * * *"):
        r.check(perto_demais(cron), f"T13.intervalo.{cron}", execucao(1, cron))
    for cron in ("*/5 * * * *", "*/6 * * * *", "*/15 * * * *", "0,5 * * * *", "0,55 * * * *",
                 "0-55/5 * * * *", "59 * * * *", "17 3 * * *", "0,55 0,23 * * *",
                 "0,58 3 * * *", "*/7 3 * * *", "0,59 1,3 * * *"):
        r.check(not execucao(1, cron), f"T13.intervalo.valido.{cron}", execucao(1, cron))
    # Todos os passos de 1 a 59. Os inválidos estão escritos à mão: até 4, e os
    # que deixam menos de 5 minutos entre a última execução da hora e a seguinte.
    invalidos = {1, 2, 3, 4, 7, 8, 14, 19, 28, 29, 56, 57, 58, 59}
    for passo in range(1, 60):
        r.check(perto_demais(f"*/{passo} * * * *") is (passo in invalidos),
                f"T13.intervalo.passo.{passo}")
    # Rodar à mão não passa pela trava em fase nenhuma.
    for achador in ("", NOVO):
        r.check(_recusou("run-cron", BASE, achador), "T13.execucao_manual")

    # O volume da Railway cresce, mas não encolhe: sem tamanho, viria o do plano.
    def volume(**troca):
        return _recusou("create-volume", dict(BASE, mountPath="/data", **troca))

    for mb in (1, 512, 1024):
        r.check(not volume(sizeMB=mb), f"T13.volume.passa.{mb}", volume(sizeMB=mb))
    for mb in (1025, 5000, 0, -1, True, 512.0, "512", None, [512]):
        r.check("sizeMB" in volume(sizeMB=mb), f"T13.volume.{mb!r}", volume(sizeMB=mb))
    r.check("sizeMB" in volume(), "T13.volume.sem_tamanho")

    # Preço público da Railway em 12/2026: US$ por minuto de 1 vCPU e de 1 GB.
    por_minuto = trava.VCPUS_MAX * 0.000463 + trava.MEMORIA_GB_MAX * 0.000231
    agendado = trava.SEGUNDOS_POR_DIA / 60 * 31 * por_minuto
    sem_parar = 24 * 60 * 31 * por_minuto
    r.check(round(agendado, 2) == 1.94, "T13.custo_do_agendamento", f"US$ {agendado:.2f}")
    r.check(round(sem_parar, 2) == 15.49, "T13.pior_caso_dos_limites", f"US$ {sem_parar:.2f}")


def test_t14_merge_e_push_na_main(r):
    """Compara com os padrões do settings.json; o `*` deles casa qualquer
    texto. É um filtro: um comando escrito de outro jeito escapa. Push direto
    é barrado no GitHub, pelo ruleset. Merge não é: o ruleset exige 0
    aprovações, e a identidade é a do dono (docs/governanca/F0.md §2 e §3)."""
    padroes = [n[5:-1] for n in CONFIG["permissions"]["deny"] if n.startswith("Bash(")]

    def negado(comando):
        return any(fnmatch.fnmatchcase(comando, padrao) for padrao in padroes)

    api = "repos/leandrotpe123-lang/bot-ofertas"
    for c in ("git push origin main", "git push -u origin main", "git push origin HEAD:main",
              "git push --force origin main", "git push origin +main", "git push -f origin main",
              "git push origin claude/x:main", "git push origin claude/x:refs/heads/main",
              "git push origin main --no-verify", "git push gitlab main",
              "git push -o merge_request.auto_merge origin claude/x",
              f"gh api -X PUT {api}/pulls/58/merge", f"gh api {api}/pulls/58/merge -X PUT",
              f"gh api -X PUT {api}/pulls/58/merge -f merge_method=squash",
              f"gh api -X PUT {api}/pulls/58/ccr/auto_merge -f merge_method=squash",
              f"gh api -X POST {api}/merges -f base=main -f head=claude/x",
              f"gh api -X PATCH {api}/git/refs/heads/main -f sha=x",
              "gh pr merge 58 --squash", "gh pr merge 58 --auto"):
        r.check(negado(c), f"T14.negado.{c}")
    # O trabalho de engenharia continua livre.
    for c in ("git push -u origin claude/achador-governanca", "git push origin claude/x",
              "git fetch origin main", "git merge --no-edit origin/main", "git log main",
              f"gh api {api}/pulls/58 --jq '.merged,.mergeable_state'",
              f"gh api {api}/commits/main/check-runs", f"gh api {api}/pulls -f head=claude/x",
              f"gh api -X PATCH {api}/pulls/58 -F body=@pr.md", "bash scripts/testes.sh"):
        r.check(not negado(c), f"T14.livre.{c}")


def test_t15_matriz_estatica_de_campos(r):
    """Consistência entre a trava e a tabela CONTRATO, que foi conferida à mão.
    Não é leitura automática do esquema do servidor da Railway."""
    r.check(set(CONTRATO) == set(trava._CAMPOS), "T15.mesmas_ferramentas")
    for f, conferidos in CONTRATO.items():
        alvo = trava._ALVO - ({"serviceId"} if f == "create-service" else set())
        r.check(trava._CAMPOS[f] | alvo == conferidos, f"T15.campo_nao_conferido.{f}")
    # Os dois primeiros a revisão mostrou que não existem na ferramenta real; os
    # outros estão fora da tabela conferida. Não passam nem somados ao pedido
    # certo, nem no lugar do campo verdadeiro.
    inventados = (
        ("update-service", "limitOverride", "limits"), ("update-service", "numReplicas", "regions"),
        ("update-service", "multiRegionConfig", "regions"),
        ("connect-service-source", "commit", "commitSha"),
        ("connect-service-source", "checkSuites", "staged"),
        ("set-variables", "vars", "variables"))
    for f, falso, real in inventados:
        certo = next(p for g, p in CONFIGURAR if g == f)
        r.check(not _recusou(f, certo), f"T15.controle.{f}")
        r.check(falso in _recusou(f, dict(certo, **{falso: certo[real]})), f"T15.a_mais.{falso}")
        sem = {c: v for c, v in certo.items() if c != real}
        r.check(falso in _recusou(f, dict(sem, **{falso: certo[real]})), f"T15.no_lugar.{falso}")
    # Cria serviço novo, sem serviceId; e roda à mão, sem limite.
    negadas = set(CONFIG["permissions"]["deny"])
    for f in ("create-deployment", "run-cron"):
        r.check(f not in trava._CAMPOS and P + f in negadas, f"T15.fora_das_duas_listas.{f}")


def test_t16_nenhuma_ligacao_ao_vivo(r):
    """Ao vivo, a Railway liga o repositório em todos os ambientes: o
    environmentId só vale junto com `staged`."""
    r.check(not _recusou("connect-service-source", FONTE), "T16.preparada_no_production")
    for valor in (False, None, 0, 1, "true", "", [True]):
        motivo = _recusou("connect-service-source", dict(FONTE, staged=valor))
        r.check("todos os ambientes" in motivo, f"T16.staged.{valor!r}", motivo)
    sem_staged = {c: v for c, v in FONTE.items() if c != "staged"}
    sem_ambiente = {c: v for c, v in FONTE.items() if c != "environmentId"}
    r.check("staged" in _recusou("connect-service-source", sem_staged), "T16.staged_ausente")
    r.check(_recusou("connect-service-source", sem_ambiente), "T16.preparada_sem_ambiente")
    r.check(_recusou("connect-service-source", dict(FONTE, environmentId=OUTRO)),
            "T16.preparada_em_outro_ambiente")
    for f, pedido in CONFIGURAR + [("create-service", CRIAR)]:
        if f != "connect-service-source":
            for campo in ("repo", "source", "commitSha"):
                r.check(_recusou(f, dict(pedido, **{campo: trava.REPOSITORIO}),
                                 "" if f == "create-service" else NOVO), f"T16.por_fora.{f}.{campo}")
    # Quem aplica o que está preparado é o dono, no painel.
    for f in ("accept-deploy", "redeploy", "railway-agent"):
        r.check(_recusou(f, BASE) and P + f in CONFIG["permissions"]["deny"], f"T16.aplicar.{f}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "TRAVA DA RAILWAY"))
