"""
MEDIÇÃO DIFERENCIAL da remoção do Brain — o que SÓ os testes de eventos
protegiam? Relatório reproduzível (MR !28).

Contra uma cópia da main ANTERIOR à remoção (5737222, com eventos/ e os
tests/test_eventos_*.py): para cada módulo de negócio que os testes de
eventos exercitavam, gera mutações por AST — comparação invertida,
and/or trocados, if negado, return vazio, chamada removida — FORA das
linhas de evento. Cada mutação:
  1. roda os testes de EVENTOS do módulo; se nenhum a mata, não interessa;
  2. se matam, roda os testes SEM eventos que importam o módulo;
  3. se ainda vive, roda a suíte inteira sem eventos.
Morta SÓ pelos testes de eventos = LACUNA: garantia que a remoção perderia.
Toda falha explícita roda de novo e só conta se se repetir (teste instável
sob carga não vira detecção).

O que conta como "morta" (critério único, tests/_desfecho.py): SÓ a falha
EXPLÍCITA — código 1 com UM resumo do runner, teste rodado, FALHAS > 0 e a
lista de falhas. Teste que estoura TEMPO_MAX é TIMEOUT e NÃO é detecção:
fica registrado à parte, com o arquivo, para ser reproduzido isolado com
controle sem mutação. Sem evidência completa (sem resumo, import quebrado,
ambiente, código incoerente) é ERRO, também à parte e também NÃO é
detecção. A primeira versão deste executor contava o timeout como morte; a
tabela RESULTADO abaixo é dela. A medição com este critério vai na
descrição do MR que trouxe a correção (MR-A).

Base, por módulo, arquivo por arquivo, com o módulo re-gerado por unparse:
  inicial  eventos e importadores têm de PASSAR, senão o módulo é inválido;
           do resto da suíte, o arquivo que não PASSA sai da medição e fica
           em `excluidos_base` (nenhum ponto depende dele)
  final    depois de todos os pontos, o mesmo conjunto roda de novo; algo
           que não passa invalida o módulo (`erro_base_final`)

Categoria de cada ponto (`registros`, com a evidência de cada execução):
  viva_ev           os testes de eventos passam: não interessa
  ev_timeout/ev_erro  os de eventos só estouram ou quebram: não é detecção
                    (`fora_desfecho` diz o que os sem eventos fazem)
  e, quando os de eventos FALHAM explicitamente:
    coberta         os sem eventos também falham explicitamente
    so_timeout      os sem eventos só estouram (reproduzir isolado)
    so_erro         os sem eventos só quebram (investigar)
    lacuna          os sem eventos passam
  invalido_sintaxe  a mutação não compila (não roda)

A árvore medida tem de ser um repositório git LIMPO (senão: saída 4). O JSON
é gravado a cada ponto, e o log tem uma linha por ponto. Rodar de novo com a
MESMA saída retoma de onde parou só se a assinatura for a mesma — o commit
exato da árvore, o conteúdo de tudo que a cópia leva (inclusive arquivos
ignorados pelo git), este executor, o critério, o Python e os parâmetros —;
senão recusa (saída 3) e a saída antiga fica intacta. Os componentes vão em
claro no JSON (`componentes`); `inicios` lista cada partida, `retomadas`
conta as retomadas e `terminou` só existe se a última execução chegou ao
fim: medição com UM início, `retomadas` 0 e `terminou` começou do zero e
terminou numa execução só.

A amostra padrão é de 35 pontos por módulo (semente 7); RESTANTES=1 roda
os pontos que a amostra não cobriu; PARTE=i/n divide os pontos entre
processos. Sem cache de bytecode; a árvore indicada nunca é alterada (tudo
roda numa cópia temporária).

Uso (cópia da main antes da remoção):
    git worktree add /tmp/main-5737222 5737222
    python tests/diferencial_remocao_brain.py /tmp/main-5737222 saida.json
    RESTANTES=1 MODULOS=pipeline/sucessao.py python tests/diferencial_remocao_brain.py /tmp/main-5737222 resto.json

Não faz parte de scripts/testes.sh (leva horas).

RESULTADO DA PRIMEIRA VERSÃO (timeout contava como morte; main 5737222,
01/12/2026 — amostra de 35 + RESTANTES=1, todos os pontos):
    módulo                 pontos  mortas por eventos  lacunas
    orchestrator             11/11          9               0
    orchestrator_fila        13/13          9               1
    orchestrator_pipeline    24/24         11               1
    origem_apagada           54/54         25               4
    sucessao                 48/48         39               7
    completude             102/102         48               6
    post_apagado           172/172          6               1
    convergencia             75/75         22               2
    espelho_cupons         259/259         63               9
    esquecimento             11/11          2               0
    total                  769/769                         31
Cada uma das 31 lacunas ganhou um teste sem eventos e uma sabotagem em
tests/mutacoes_remocao_brain.py, que tem de morrer na checagem migrada.
"""
import ast, copy, fnmatch, hashlib, json, os, random, shutil, subprocess, sys, tempfile, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _desfecho import ERRO, FALHA, PASSA, TIMEOUT, agregar, executar  # noqa: E402

RAIZ = sys.argv[1]
SAIDA = sys.argv[2]
EV = {
    "pipeline/orchestrator.py": ["tests/test_eventos_entrada.py", "tests/test_eventos_recuperacao.py"],
    "pipeline/orchestrator_fila.py": ["tests/test_eventos_entrada.py", "tests/test_eventos_recuperacao.py"],
    "pipeline/orchestrator_pipeline.py": ["tests/test_eventos_entrada.py", "tests/test_eventos_recuperacao.py"],
    "pipeline/origem_apagada.py": ["tests/test_eventos_exclusao.py"],
    "pipeline/sucessao.py": ["tests/test_eventos_exclusao.py", "tests/test_eventos_recuperacao.py"],
    "pipeline/completude.py": ["tests/test_eventos_recuperacao.py"],
    "pipeline/post_apagado.py": ["tests/test_eventos_tarefas.py"],
    "pipeline/convergencia.py": ["tests/test_eventos_tarefas.py"],
}
MAX_POR_MODULO = int(os.environ.get("MAX_POR_MODULO", "35"))
_SO = [m for m in os.environ.get("MODULOS", "").split(",") if m]
EV.update({
    "pipeline/espelho_cupons.py": ["tests/test_eventos_tarefas.py"],
    "pipeline/esquecimento.py": ["tests/test_eventos_exclusao.py"],
})
if _SO:
    EV = {k: EV[k] for k in _SO}
TODOS = sorted(f for f in os.listdir(os.path.join(RAIZ, "tests"))
               if f.startswith("test_") and f.endswith(".py"))
SEM_EVENTOS = ["tests/" + f for f in TODOS if not f.startswith("test_eventos")]

def importadores(mod):
    nome = os.path.splitext(os.path.basename(mod))[0]
    out = []
    for f in SEM_EVENTOS:
        s = open(os.path.join(RAIZ, f), encoding="utf-8").read()
        if nome in s:
            out.append(f)
    return out

def linhas_evento(src):
    ruins = set()
    arv = ast.parse(src)
    for n in ast.walk(arv):
        if isinstance(n, ast.Call):
            t = ast.unparse(n.func)
            if t.startswith("eventos.") or t in ("_retrato", "_ids"):
                ruins.update(range(n.lineno, n.end_lineno + 1))
        if isinstance(n, ast.With) and any("eventos." in ast.unparse(i.context_expr) for i in n.items):
            ruins.add(n.lineno)
        if isinstance(n, ast.FunctionDef) and n.name in ("_retrato", "_ids", "_encaminhada"):
            ruins.update(range(n.lineno, n.end_lineno + 1))
    return ruins

class Mut(ast.NodeTransformer):
    def __init__(self, alvo):
        self.alvo, self.i, self.feito = alvo, -1, None
    def _conta(self, node, nova):
        self.i += 1
        if self.i == self.alvo:
            self.feito = (getattr(node, "lineno", 0), ast.unparse(node)[:90])
            return nova
        return node
    def visit_Compare(self, node):
        self.generic_visit(node)
        troca = {ast.Eq: ast.NotEq, ast.NotEq: ast.Eq, ast.Lt: ast.GtE, ast.GtE: ast.Lt,
                 ast.Gt: ast.LtE, ast.LtE: ast.Gt, ast.In: ast.NotIn, ast.NotIn: ast.In,
                 ast.Is: ast.IsNot, ast.IsNot: ast.Is}
        op = type(node.ops[0])
        if op in troca and len(node.ops) == 1:
            nova = copy.deepcopy(node); nova.ops = [troca[op]()]
            return self._conta(node, nova)
        return node
    def visit_BoolOp(self, node):
        self.generic_visit(node)
        nova = copy.deepcopy(node)
        nova.op = ast.Or() if isinstance(node.op, ast.And) else ast.And()
        return self._conta(node, nova)
    def visit_If(self, node):
        self.generic_visit(node)
        nova = copy.deepcopy(node)
        nova.test = ast.UnaryOp(op=ast.Not(), operand=node.test)
        return self._conta(node, nova)
    def visit_Return(self, node):
        self.generic_visit(node)
        if node.value is None or (isinstance(node.value, ast.Constant) and node.value.value is None):
            return node
        return self._conta(node, ast.Return(value=ast.Constant(value=None)))
    def visit_Expr(self, node):
        self.generic_visit(node)
        if isinstance(node.value, (ast.Call, ast.Await)):
            return self._conta(node, ast.Pass())
        return node

def candidatos(src, ruins):
    arv = ast.parse(src)
    m = Mut(-1); total = 0
    # conta quantos pontos existem e quais caem em linha de evento
    pontos = []
    i = 0
    while True:
        mm = Mut(i)
        mm.visit(copy.deepcopy(arv))
        if mm.feito is None:
            break
        if mm.feito[0] not in ruins:
            pontos.append(i)
        i += 1
    return pontos

def mutar(src, alvo):
    arv = ast.parse(src)
    mm = Mut(alvo)
    nova = mm.visit(arv)
    ast.fix_missing_locations(nova)
    return ast.unparse(nova), mm.feito

def _evid(e):
    """A evidência de UMA execução, como vai para o JSON."""
    return {"teste": e.teste, "desfecho": e.desfecho, "rc": e.rc, "motivo": e.motivo,
            "resumo": e.resumo, "duracao_s": round(e.duracao_s, 1), "falhas": e.falhas[:3]}

def roda(tmp, testes, env):
    """(desfecho agregado, evidência de TODAS as execuções). Para na
    primeira FALHA explícita CONFIRMADA (o arquivo roda de novo e falha de
    novo); TIMEOUT, ERRO e falha que não se repete não param — outro
    arquivo ainda pode falhar explicitamente, e só isso conta como
    detecção. Lista vazia de testes = ERRO (tests/_desfecho.agregar)."""
    prazo = int(os.environ.get("TEMPO_MAX", "180"))
    evids = []
    for t in testes:
        e = executar(t, tmp, env, prazo)
        ev = _evid(e)
        evids.append(ev)
        if e.desfecho == FALHA:
            # a falha tem de se REPETIR: teste instável sob carga não vira
            # detecção (só pode diminuir as mortas, nunca aumentar)
            c = executar(t, tmp, env, prazo)
            ev["confirmacao"] = _evid(c)
            if c.desfecho == FALHA:
                break
            ev["desfecho"], ev["motivo"] = ERRO, "falha não se repetiu"
    return agregar([ev["desfecho"] for ev in evids]), evids

def base(tmp, testes, env):
    """Cada arquivo, sem mutação: {arquivo: evidência}. Roda todos (não para)."""
    prazo = int(os.environ.get("TEMPO_MAX", "180"))
    return {t: _evid(executar(t, tmp, env, prazo)) for t in testes}

IGNORAR = (".git", "__pycache__", "*.pyc")      # o que a cópia NÃO leva (e o hash também não)

def _git(*args):
    return subprocess.run(["git", "-C", RAIZ, *args], capture_output=True, text=True,
                          check=True).stdout

def _conteudo(pasta):
    """sha256 do conteúdo de TODOS os arquivos que a medição copia — os
    versionados e também os ignorados pelo git (um .db ou .log esquecido na
    pasta também muda o que os testes veem)."""
    h = hashlib.sha256()
    for raiz, dirs, arqs in os.walk(pasta):
        dirs[:] = sorted(d for d in dirs if not any(fnmatch.fnmatch(d, p) for p in IGNORAR))
        for a in sorted(arqs):
            if any(fnmatch.fnmatch(a, p) for p in IGNORAR):
                continue
            c = os.path.join(raiz, a)
            h.update(os.path.relpath(c, pasta).encode() + b"\0")
            h.update(os.readlink(c).encode() if os.path.islink(c) else open(c, "rb").read())
            h.update(b"\0")
    return h.hexdigest()

def _componentes(copia):
    """O que define a medição, em claro (vai para o JSON): o commit exato da
    árvore medida (limpa), o conteúdo do que roda, este executor, o critério,
    o Python e os parâmetros. Árvore suja ou fora do git: não mede."""
    try:
        sha = _git("rev-parse", "HEAD").strip()
        sujos = _git("status", "--porcelain", "--untracked-files=all")
    except (OSError, subprocess.CalledProcessError) as e:
        print(f"ABORTA: {RAIZ} não é um repositório git legível ({e})", flush=True)
        sys.exit(4)
    if sujos.strip():
        print(f"ABORTA: árvore medida suja (git status):\n{sujos}", flush=True)
        sys.exit(4)
    aqui = os.path.dirname(os.path.abspath(__file__))
    return {
        "arvore_sha": sha,
        "arvore_limpa": True,
        "conteudo_sha256": _conteudo(copia),
        "executor_sha256": hashlib.sha256(open(os.path.abspath(__file__), "rb").read()).hexdigest(),
        "criterio_sha256": hashlib.sha256(open(os.path.join(aqui, "_desfecho.py"), "rb").read()).hexdigest(),
        "python": sys.version,
        "parametros": {k: os.environ.get(k, "") for k in
                       ("TEMPO_MAX", "MAX_POR_MODULO", "PARTE", "RESTANTES", "MODULOS")},
    }

def _assinatura(comp):
    return hashlib.sha256(json.dumps(comp, sort_keys=True).encode()).hexdigest()

def main():
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    with tempfile.TemporaryDirectory(prefix="diferencial_") as tmp:
        shutil.copytree(RAIZ, tmp, dirs_exist_ok=True, ignore=shutil.ignore_patterns(*IGNORAR))
        comp = _componentes(tmp)
        assin = _assinatura(comp)
        rel = {"assinatura": assin, "componentes": comp, "raiz": RAIZ, "retomadas": 0, "modulos": {}}
        # retomada: só com a MESMA assinatura — mesmo commit, mesmo conteúdo,
        # mesmo executor, critério, Python e parâmetros. Senão, recusa: não
        # se misturam medições (a saída antiga fica intacta)
        if os.path.exists(SAIDA):
            velho = json.load(open(SAIDA, encoding="utf-8"))
            if velho.get("assinatura") != assin:
                dif = sorted(k for k in comp if (velho.get("componentes") or {}).get(k) != comp[k])
                print(f"ABORTA: a saída existe com outra assinatura ({dif}); não misturo medições",
                      flush=True)
                sys.exit(3)
            rel = velho
            rel["retomadas"] = rel.get("retomadas", 0) + 1
            rel.pop("terminou", None)
        rel.setdefault("inicios", []).append(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
        def salvar():
            tmpf = SAIDA + ".tmp"
            json.dump(rel, open(tmpf, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
            os.replace(tmpf, SAIDA)
        processou = False
        for mod, evs in EV.items():
            r = rel["modulos"].get(mod)
            if r and r.get("concluido"):
                continue
            processou = True
            caminho = os.path.join(tmp, mod)
            src = open(caminho, encoding="utf-8").read()
            # base: o módulo re-gerado por unparse (sem comentários)
            base_src = ast.unparse(ast.parse(src))
            pontos = candidatos(src, linhas_evento(src))
            random.Random(7).shuffle(pontos)
            if os.environ.get("RESTANTES") == "1":
                pontos = sorted(pontos[MAX_POR_MODULO:])   # o que a amostra não cobriu
            else:
                pontos = sorted(pontos[:MAX_POR_MODULO])
            if os.environ.get("PARTE"):
                i, n = map(int, os.environ["PARTE"].split("/"))
                pontos = pontos[i::n]
            imp = importadores(mod)
            resto_todo = [t for t in SEM_EVENTOS if t not in imp]
            # BASE INICIAL, arquivo por arquivo, com o módulo re-gerado: eventos e
            # importadores têm de PASSAR (senão o módulo inteiro é inválido); do
            # resto da suíte, o que não passa sai da medição e fica registrado
            open(caminho, "w", encoding="utf-8").write(base_src)
            b0 = base(tmp, evs + imp + resto_todo, env)
            resto = [t for t in resto_todo if b0[t]["desfecho"] == PASSA]
            r = {"pontos": len(pontos), "alvos": pontos, "imp": imp, "excluidos_base": {
                     t: b0[t] for t in resto_todo if b0[t]["desfecho"] != PASSA},
                 "base_inicial": {t: (e["desfecho"], e["resumo"]) for t, e in b0.items()},
                 "registros": {}, "erro_base": None, "erro_base_final": None, "concluido": False}
            ruim = {t: b0[t] for t in evs + imp if b0[t]["desfecho"] != PASSA}
            if ruim:
                r["erro_base"] = ruim       # base sem mutação não passa: módulo inválido
                r["concluido"] = True
                open(caminho, "w", encoding="utf-8").write(src)
                rel["modulos"][mod] = r
                salvar()
                print(mod, "BASE INVÁLIDA", {t: e["desfecho"] for t, e in ruim.items()}, flush=True)
                continue
            # retomada do módulo só com a MESMA exclusão de base; senão recomeça
            velho_r = rel["modulos"].get(mod) or {}
            velho = (velho_r.get("registros", {})
                     if set(velho_r.get("excluidos_base", {})) == set(r["excluidos_base"]) else {})
            if velho_r and not velho:
                print(mod, "base mudou desde a rodada anterior: o módulo recomeça", flush=True)
            for alvo in pontos:
                if str(alvo) in velho:
                    r["registros"][str(alvo)] = velho[str(alvo)]
                    continue
                novo, feito = mutar(src, alvo)
                reg = {"linha": feito[0], "trecho": feito[1]}
                try:
                    compile(novo, mod, "exec")
                except SyntaxError as e:
                    reg["categoria"] = "invalido_sintaxe"
                    reg["erro"] = str(e)
                    r["registros"][str(alvo)] = reg
                    continue
                open(caminho, "w", encoding="utf-8").write(novo)
                try:
                    d_ev, ex_ev = roda(tmp, evs, env)
                    reg["ev"] = ex_ev
                    if d_ev == PASSA:
                        reg["categoria"] = "viva_ev"
                    else:
                        # fora dos eventos: os testes que importam o módulo e, se
                        # nenhum falhar explicitamente, o resto da suíte sem eventos
                        d_fora, ex_fora = roda(tmp, imp, env) if imp else ("", [])
                        if d_fora != FALHA:
                            d_resto, ex_resto = roda(tmp, resto, env)
                            ex_fora = ex_fora + ex_resto
                            d_fora = agregar([e["desfecho"] for e in ex_fora])
                        reg["fora"] = ex_fora
                        fora = {FALHA: "coberta", TIMEOUT: "timeout", ERRO: "erro"}.get(d_fora, "nenhuma")
                        reg["fora_desfecho"] = fora
                        if d_ev == FALHA:
                            reg["categoria"] = {"coberta": "coberta", "timeout": "so_timeout",
                                                "erro": "so_erro", "nenhuma": "lacuna"}[fora]
                        else:           # TIMEOUT ou ERRO nos eventos: não é detecção
                            reg["categoria"] = "ev_timeout" if d_ev == TIMEOUT else "ev_erro"
                finally:
                    open(caminho, "w", encoding="utf-8").write(src)
                r["registros"][str(alvo)] = reg
                rel["modulos"][mod] = r
                salvar()
                print(f"{mod} alvo={alvo} linha={feito[0]} {reg['categoria']} "
                      f"{sum(e['duracao_s'] for e in reg.get('ev', []) + reg.get('fora', [])):.0f}s",
                      flush=True)
            # BASE FINAL: o mesmo conjunto, de novo, sem mutação. Se algo não passa
            # agora, a cópia derivou durante a medição e o módulo inteiro é inválido
            open(caminho, "w", encoding="utf-8").write(base_src)
            b1 = base(tmp, evs + imp + resto, env)
            open(caminho, "w", encoding="utf-8").write(src)
            ruim = {t: e for t, e in b1.items() if e["desfecho"] != PASSA}
            r["erro_base_final"] = ruim or None
            r["concluido"] = True
            rel["modulos"][mod] = r
            salvar()
            cats = {}
            for reg in r["registros"].values():
                cats[reg["categoria"]] = cats.get(reg["categoria"], 0) + 1
            print(mod, "FIM", cats, "excluídos na base:", sorted(r["excluidos_base"]),
                  "base final:", "OK" if not ruim else sorted(ruim), flush=True)
        if processou:               # nada a medir: a saída fica byte a byte como estava
            rel["terminou"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            salvar()
    print("FIM", flush=True)

main()
