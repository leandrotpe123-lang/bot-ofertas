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
  T10 o ACHADOR_ID gravado é vazio ou um id de verdade, fora dos protegidos
  T11 só o commit que está na `main` agora vai para o achador
  T12 uma réplica no total, somando as regiões
  T13 CPU, memória, tempo e frequência têm teto, e o teto cabe no orçamento
  T14 merge, auto-merge e push na main bloqueados em todas as formas usuais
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

SERVICO = dict(BASE, startCommand=COMANDO, cronSchedule=None, restartPolicyType="NEVER",
               numReplicas=1, limitOverride={"containers": {
                   "cpu": 0.5, "memoryBytes": 512 * 1024 * 1024}})
# Tudo o que a fase 2 libera, já com o id fixo.
CONFIGURAR = [
    ("set-variables", dict(BASE, variables=CHAVES)),
    ("set-variables", dict(BASE, variables=dict(CHAVES, ACHADOR_TETO="500"))),
    ("set-variables", dict(BASE, variables=[
        {"name": n, "value": v} for n, v in CHAVES.items()])),
    ("update-service", SERVICO),
    ("update-service", dict(SERVICO, startCommand=COLETOR, cronSchedule="*/15 * * * *")),
    ("connect-service-source", dict(BASE, repo=trava.REPOSITORIO, branch="main")),
    ("create-volume", dict(BASE, mountPath="/data")),
    ("create-deployment", dict(BASE, commitSha=MAIN)),
    ("run-cron", dict(BASE)),
]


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
        for forma in (variaveis, dict(CHAVES, **variaveis),
                      [{"name": n, "value": v} for n, v in variaveis.items()],
                      [f"{n}={v}" for n, v in variaveis.items()], json.dumps(variaveis)):
            r.check(_recusou("set-variables", dict(BASE, variables=forma)),
                    f"T5.{i}.{type(forma).__name__}")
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
    fontes = ({"repo": "outro/repo", "branch": "main"}, {"repo": trava.REPOSITORIO},
              {"branch": "main"}, {}, {"repo": trava.REPOSITORIO, "branch": "claude/x"},
              {"repo": trava.REPOSITORIO, "branch": None}, {"source": trava.REPOSITORIO},
              {"repo": trava.REPOSITORIO, "branch": "main", "image": "x/y"})
    for i, fonte in enumerate(fontes):
        r.check(_recusou("connect-service-source", dict(BASE, **fonte)), f"T6.fonte.{i}")
    for caminho in ("/", "/app", "/data/", None):
        r.check(_recusou("create-volume", dict(BASE, mountPath=caminho)), f"T6.volume.{caminho}")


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
                      "config", "serviceName", "volumeId", "overlapSeconds", "confirm"):
            r.check(_recusou(f, dict(pedido, **{extra: "x"}), achador),
                    f"T7.{i}.{f}.a_mais_{extra}")
        for torto in (None, [], "x", json.dumps(pedido)):
            r.check(_recusou(f, torto, achador), f"T7.{i}.{f}.formato_{type(torto).__name__}")
    for i, estranho in enumerate(("A=b", 7, None, [], {}, [1], [{"name": "ACHADOR_X"}],
                                  [{"nome": "ACHADOR_X", "value": "1"}],
                                  [{"name": ["ACHADOR_X"], "value": "1"}])):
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
        # Porta fechada no lugar da rede: sem confirmar a main, não há deploy.
        codigo, erro, _ = _pelo_comando(_evento("create-deployment", dict(
            BASE, commitSha=MAIN)), tmp, https_proxy="http://127.0.0.1:9")
        r.check(codigo == 2 and "main" in erro, "T8.sem_rede_nao_implanta", f"{codigo} {erro}")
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


def test_t11_so_o_commit_da_main(r):
    def deploy(commit, resposta):
        antes = trava.urllib.request.urlopen
        trava.urllib.request.urlopen = falso = _github_falso(resposta)
        try:
            return _recusou("create-deployment", dict(BASE, commitSha=commit)), falso.pedidos
        finally:
            trava.urllib.request.urlopen = antes

    motivo, pedidos = deploy(MAIN, MAIN.encode() + b"\n")
    r.check(not motivo, "T11.main_passa", motivo)
    r.check(pedidos == ["https://api.github.com/repos/leandrotpe123-lang/bot-ofertas/commits/main"],
            "T11.pergunta_ao_repositorio_certo", f"{pedidos}")
    r.check(deploy(OUTRO_COMMIT, MAIN.encode())[0], "T11.commit_que_nao_e_a_main")
    for torto in (MAIN[:7], MAIN.upper(), MAIN + " ", "main", "HEAD", "", None, [MAIN], 7):
        motivo, pedidos = deploy(torto, MAIN.encode())
        r.check(motivo and not pedidos, f"T11.formato.{torto!r}")
    # GitHub fora do ar, limite estourado ou resposta estranha: não implanta,
    # nem quando o pedido repete a própria resposta estranha.
    for resposta in (urllib.error.URLError("x"), TimeoutError(), OSError(), b"", b"Not Found",
                     b"\xff\xfe", MAIN[:20].encode(),
                     urllib.error.HTTPError("u", 403, "x", None, None)):
        r.check("não consegui confirmar" in deploy(MAIN, resposta)[0],
                f"T11.sem_confirmacao.{resposta!r}")


def test_t12_uma_replica_no_total(r):
    for n in (0, 2, 5, -1, True, 1.0, "1", None, [1]):
        r.check(_recusou("update-service", dict(SERVICO, numReplicas=n)), f"T12.numero.{n!r}")
    um = {"numReplicas": 1}
    regioes = ({"us-west2": um, "europe-west4-drams3a": um}, {"us-west2": um},
               {"europe-west4-drams3a": um}, {"us-west2": {"numReplicas": 2}}, {}, None)
    sem_total = {c: v for c, v in SERVICO.items() if c != "numReplicas"}
    for i, mapa in enumerate(regioes):
        for campo in ("multiRegionConfig", "regions"):
            r.check(_recusou("update-service", dict(SERVICO, **{campo: mapa})),
                    f"T12.regiao_somada.{campo}.{i}")
            r.check(_recusou("update-service", dict(sem_total, **{campo: mapa})),
                    f"T12.regiao_no_lugar.{campo}.{i}")
    r.check(_recusou("update-service", dict(SERVICO, region="us-west2")), "T12.trocar_regiao")


def test_t13_teto_de_recursos_e_custo(r):
    def recusou(**troca):
        return _recusou("update-service", dict(SERVICO, **troca))

    def limites(**troca):
        return {"containers": dict(SERVICO["limitOverride"]["containers"], **troca)}

    for cpu in (0.51, 1, 8, 0, -1, True, "0.5", None, float("nan"), float("inf")):
        r.check(recusou(limitOverride=limites(cpu=cpu)), f"T13.cpu.{cpu!r}")
    for memoria in (512 * 1024 * 1024 + 1, 8 * 1024 ** 3, 0, -1, True, 1e8, "512", None):
        r.check(recusou(limitOverride=limites(memoryBytes=memoria)), f"T13.memoria.{memoria!r}")
    for i, torto in enumerate((None, {}, {"containers": None}, {"containers": {"cpu": 0.5}},
                               {"containers": {"memoryBytes": 1}}, limites(diskBytes=1), "x",
                               dict(limites(), outro=1), json.dumps(limites()))):
        r.check(recusou(limitOverride=torto), f"T13.sem_limite.{i}")
    for politica in ("ALWAYS", "ON_FAILURE", "never", "", None):
        r.check(recusou(restartPolicyType=politica), f"T13.reinicio.{politica!r}")

    def execucao(segundos, cron):
        return recusou(startCommand=f"timeout -k 10 {segundos} python -u achador/coletor.py",
                       cronSchedule=cron)

    # (prazo, cron, cabe em 3 h por dia?), contando os 10 s do `-k`
    for prazo, cron, cabe in (
            (600, None, True), (601, None, False), (9999, None, False),
            (440, "0 * * * *", True), (441, "0 * * * *", False),
            (27, "*/5 * * * *", True), (28, "*/5 * * * *", False),
            (440, "*/5 0-1 * * *", True), (441, "*/5 0,1 * * *", False),
            (590, "0,30 0-8 * * *", True), (591, "0,30 0-8 * * *", False),
            (590, "5/30 6/6,12-14,0-23/8 * * *", True), (60, "* * * * *", False)):
        r.check(bool(execucao(prazo, cron)) is not cabe, f"T13.tempo.{prazo}.{cron}",
                execucao(prazo, cron))
    for cron in ("", "0", "0 0 * *", "0 0 1 * *", "0 0 * * 1", "0 0 * * * *", "60 * * * *",
                 "0 24 * * *", "5-1 * * * *", "*/0 * * * *", "@hourly", "a * * * *", "0  0 * * *",
                 "-1 * * * *", "0, * * * *", 7, ["0"], "0 0 * * *\n"):
        r.check(execucao(1, cron), f"T13.cron_torto.{cron!r}")
    r.check(execucao(0, None), "T13.prazo_zero_seria_sem_prazo")

    # Preço público da Railway em 12/2026: US$ por minuto de 1 vCPU e de 1 GB.
    minutos = trava.SEGUNDOS_POR_DIA / 60 * 31
    custo = minutos * (trava.CPU_MAX * 0.000463 + trava.MEMORIA_MAX / 1024 ** 3 * 0.000231)
    r.check(custo < 2.0, "T13.teto_em_dolar", f"US$ {custo:.2f} por mês")


def test_t14_merge_e_push_na_main(r):
    """Compara com os padrões do settings.json; o `*` deles casa qualquer
    texto. A barreira de verdade contra push é o ruleset da main no GitHub."""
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


if __name__ == "__main__":
    sys.exit(rodar(globals(), "TRAVA DA RAILWAY"))
