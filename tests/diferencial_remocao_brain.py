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
Teste que trava além de TEMPO_MAX conta como morte (o teste detectou).

A amostra padrão é de 35 pontos por módulo (semente 7); RESTANTES=1 roda
os pontos que a amostra não cobriu; PARTE=i/n divide os pontos entre
processos. Sem cache de bytecode; a árvore indicada nunca é alterada (tudo
roda numa cópia temporária).

Uso (cópia da main antes da remoção):
    git worktree add /tmp/main-5737222 5737222
    python tests/diferencial_remocao_brain.py /tmp/main-5737222 saida.json
    RESTANTES=1 MODULOS=pipeline/sucessao.py python tests/diferencial_remocao_brain.py /tmp/main-5737222 resto.json

Não faz parte de scripts/testes.sh (leva horas).

RESULTADO (main 5737222, 01/12/2026 — amostra de 35 + RESTANTES=1, todos os pontos):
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
import ast, copy, json, os, random, shutil, subprocess, sys, tempfile

RAIZ = sys.argv[1]
SAIDA = sys.argv[2]
PY = sys.executable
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

def roda(tmp, testes, env):
    for t in testes:
        try:
            p = subprocess.run([PY, t], cwd=tmp, capture_output=True, text=True,
                               timeout=int(os.environ.get("TEMPO_MAX", "180")), env=env)
        except subprocess.TimeoutExpired:
            return t + " (TIMEOUT)"         # travou: a mutação foi detectada
        if p.returncode != 0:
            return t
    return None

def main():
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    rel = {"modulos": {}}
    with tempfile.TemporaryDirectory(prefix="diferencial_") as tmp:
        shutil.copytree(RAIZ, tmp, dirs_exist_ok=True,
                        ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))
        for mod, evs in EV.items():
            caminho = os.path.join(tmp, mod)
            src = open(caminho, encoding="utf-8").read()
            # base: o módulo re-gerado por unparse (sem comentários) tem de passar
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
            r = {"pontos": len(pontos), "so_evento": [], "mortas_ev": 0, "vivas_ev": 0, "erro_base": None}
            open(caminho, "w", encoding="utf-8").write(base_src)
            falha = roda(tmp, evs + imp, env)
            if falha:
                r["erro_base"] = falha
                open(caminho, "w", encoding="utf-8").write(src)
                rel["modulos"][mod] = r
                continue
            for alvo in pontos:
                novo, feito = mutar(src, alvo)
                try:
                    compile(novo, mod, "exec")
                except SyntaxError:
                    continue
                open(caminho, "w", encoding="utf-8").write(novo)
                try:
                    if roda(tmp, evs, env) is None:
                        r["vivas_ev"] += 1
                        continue
                    r["mortas_ev"] += 1
                    if roda(tmp, imp, env) is not None:
                        continue
                    if roda(tmp, [t for t in SEM_EVENTOS if t not in imp], env) is not None:
                        continue
                    r["so_evento"].append({"alvo": alvo, "linha": feito[0], "trecho": feito[1]})
                finally:
                    open(caminho, "w", encoding="utf-8").write(src)
            rel["modulos"][mod] = r
            json.dump(rel, open(SAIDA, "w"), ensure_ascii=False, indent=1)
            print(mod, {k: (v if k != "so_evento" else len(v)) for k, v in r.items()}, flush=True)
    json.dump(rel, open(SAIDA, "w"), ensure_ascii=False, indent=1)
    print("FIM", flush=True)

main()
