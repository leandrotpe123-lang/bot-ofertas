"""
O DESFECHO de uma execução de arquivo de teste — o critério único dos
executores de mutação (tests/mutacoes_*.py e
tests/diferencial_remocao_brain.py) para dizer se uma mutação morreu.

A evidência é o RESUMO de um dos dois runners da casa (tests/_harness_e5.rodar
e o main() próprio de 5 arquivos, no mesmo formato), que aparece exatamente
uma vez, no começo de uma linha:

    TESTES: a/b verdes | ASSERCOES: n | FALHAS: k

  PASSA    código 0, UM resumo, b >= 1 teste rodado, a == b (todos
           verdes) e k == 0
  FALHA    código 1, UM resumo, b >= 1, a < b, k > 0 e a lista de falhas
           do runner ("   > ..." ou "        -> ..."): falha EXPLÍCITA de
           checagem. É o ÚNICO desfecho que conta como detecção
  TIMEOUT  passou do prazo; o grupo de processos inteiro é morto. NÃO é
           detecção: pode ser lentidão, interferência ou um travamento sem
           relação com a mutação — reproduzir isolado, com controle sem
           mutação, antes de concluir qualquer coisa
  ERRO     todo o resto, e NÃO é detecção: o arquivo não rodou (interpretador
           ou arquivo ausente), quebrou fora dos testes (import, ambiente),
           não usa o runner (sem resumo), imprimiu mais de um resumo, não
           rodou teste algum, ou o código de saída não bate com o resumo

Sem evidência completa não há PASSA nem FALHA. A base (o arquivo sem
mutação) tem de dar PASSA; base que não passa invalida a medição que
depende dela. Um conjunto vazio de execuções também é ERRO: não rodar nada
não prova nada.

Só biblioteca padrão. Não faz parte da suíte (não começa com test_).
"""
import os
import re
import signal
import subprocess
import sys
import time

PASSA, FALHA, TIMEOUT, ERRO = "PASSA", "FALHA", "TIMEOUT", "ERRO"

_RESUMO = re.compile(r"^TESTES: (\d+)/(\d+) verdes \| ASSERCOES: (\d+) \| FALHAS: (\d+)\s*$",
                     re.MULTILINE)
# A linha de falha dos DOIS runners da casa: tests/_harness_e5.rodar imprime
# "   > <teste> :: <checagem> :: <detalhe>"; o main() próprio de 5 arquivos
# (test_ack_imediato, test_completude_entrada, test_completude_reinicio,
# test_heartbeat_sessao, test_sonda_entrega) imprime "        -> <falha>".
# tests/test_desfecho.py D04 confere que todo tests/test_*.py usa um dos dois.
_LINHA_FALHA = re.compile(r"^(?:   > |        -> )\S", re.MULTILINE)


class Execucao:
    __slots__ = ("teste", "desfecho", "rc", "saida", "duracao_s", "motivo")

    def __init__(self, teste, desfecho, rc, saida, duracao_s, motivo=""):
        self.teste, self.desfecho, self.rc = teste, desfecho, rc
        self.saida, self.duracao_s, self.motivo = saida, duracao_s, motivo

    @property
    def resumo(self) -> str:
        """O resumo do runner, se houver exatamente um; senão, vazio."""
        m = _RESUMO.findall(self.saida)
        return _RESUMO.search(self.saida).group(0).strip() if len(m) == 1 else ""

    @property
    def falhas(self) -> list:
        """As linhas de falha dos runners da casa (`   > ...` e `-> ...`)."""
        return [l.strip() for l in self.saida.splitlines()
                if l.strip().startswith((">", "->"))]

    def __repr__(self):
        extra = f" ({self.motivo})" if self.motivo else ""
        return f"{os.path.basename(self.teste)}: {self.desfecho}{extra} rc={self.rc} {self.duracao_s:.1f}s"


def diagnosticar(rc, saida: str, estourou: bool = False) -> tuple:
    """(desfecho, motivo) pelo código de saída e pela saída. `estourou` =
    passou do prazo; `rc` None sem estouro = o processo nem rodou."""
    if estourou:
        return TIMEOUT, "prazo estourado"
    if rc is None:
        return ERRO, "não executou"
    resumos = _RESUMO.findall(saida)
    if len(resumos) != 1:
        return ERRO, f"{len(resumos)} resumos do runner (esperado 1)"
    verdes, total, _asserts, falhas = map(int, resumos[0])
    if total < 1:
        return ERRO, "nenhum teste rodou"
    if rc == 0:
        if verdes == total and falhas == 0:
            return PASSA, ""
        return ERRO, "código 0 com falha no resumo"
    if rc == 1:
        if falhas > 0 and verdes < total and _LINHA_FALHA.search(saida):
            return FALHA, ""
        return ERRO, "código 1 sem falha completa no resumo"
    return ERRO, f"código {rc}"


def classificar(rc, saida: str, estourou: bool = False) -> str:
    return diagnosticar(rc, saida, estourou)[0]


def executar(teste: str, cwd: str, env: dict, prazo_s: float, python: str = "") -> Execucao:
    """Roda `python <teste>` em `cwd` com prazo. No prazo estourado, mata o
    GRUPO de processos (o teste pode ter filhos, ex.: git) e devolve TIMEOUT.
    Se o processo nem sobe (interpretador ausente), devolve ERRO."""
    t0 = time.monotonic()
    try:
        p = subprocess.Popen([python or sys.executable, teste], cwd=cwd, env=env, text=True,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                             start_new_session=True)
    except OSError as e:
        return Execucao(teste, ERRO, None, f"não executou: {e}", time.monotonic() - t0, "não executou")
    estourou = False
    try:
        saida, _ = p.communicate(timeout=prazo_s)
    except subprocess.TimeoutExpired:
        estourou = True
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            saida, _ = p.communicate(timeout=30)
        except subprocess.TimeoutExpired:   # um descendente fora do grupo segura a saída
            p.kill()
            saida = ""
    rc = None if estourou else p.returncode
    d, motivo = diagnosticar(rc, saida or "", estourou)
    return Execucao(teste, d, rc, saida or "", time.monotonic() - t0, motivo)


def agregar(execucoes) -> str:
    """O desfecho de uma mutação que rodou vários arquivos: FALHA se algum
    falhou explicitamente; senão TIMEOUT, se algum estourou; senão PASSA só
    se TODOS passaram — qualquer outro (ERRO, desconhecido) é ERRO. Nenhuma execução é ERRO, nunca PASSA.
    Aceita Execucao ou o desfecho já registrado (str)."""
    ds = [e if isinstance(e, str) else e.desfecho for e in execucoes]
    if not ds:
        return ERRO
    for d in (FALHA, TIMEOUT):
        if d in ds:
            return d
    return PASSA if all(d == PASSA for d in ds) else ERRO


# ── O que UMA sabotagem provou ─────────────────────────────────────
# Uma falha explícita só prova a garantia que a sabotagem quebrou se for NA
# checagem que protege essa garantia. Falha em outra checagem prova outra
# coisa; falha num executor que não declara a checagem esperada não prova
# garantia nenhuma em particular.
GARANTIA = "GARANTIA"           # falha explícita NA checagem esperada
OUTRA = "OUTRA_CHECAGEM"        # falha explícita, mas só em outra checagem
SEM_DECL = "SEM_DECLARACAO"     # falha explícita; o executor não declara a checagem esperada
VIVA = "VIVA"                   # todos os arquivos passaram


def julgar(execucoes, marcas=None) -> tuple:
    """(rótulo, linhas que provam) de uma sabotagem que rodou `execucoes`.
    `marcas`: trechos que casam com a linha de falha da checagem esperada
    (ex.: "T11.falha_vira_log ::"); None = o executor não declara.
    Rótulos: GARANTIA, OUTRA, SEM_DECL, VIVA, TIMEOUT ou ERRO."""
    d = agregar(execucoes)
    if d == PASSA:
        return VIVA, []
    if d != FALHA:
        return d, [f"{os.path.basename(e.teste)}: {e.desfecho} ({e.motivo})"
                   for e in execucoes if e.desfecho != PASSA]
    falhas = [l for e in execucoes if e.desfecho == FALHA for l in e.falhas]
    if marcas is None:
        return SEM_DECL, falhas[:2]
    prova = [l for l in falhas if any(m in l for m in marcas)]
    return (GARANTIA, prova) if prova else (OUTRA, falhas[:2])


def linha_resumo(contagem: dict, total: int) -> str:
    """A linha final de todo executor de mutação: cada rótulo à parte."""
    return (f"MUTAÇÕES: {total} | na checagem esperada {contagem.get(GARANTIA, 0)} | "
            f"em outra checagem {contagem.get(OUTRA, 0)} | sem checagem declarada "
            f"{contagem.get(SEM_DECL, 0)} | vivas {contagem.get(VIVA, 0)} | "
            f"timeout {contagem.get(TIMEOUT, 0)} | erro {contagem.get(ERRO, 0)}")
