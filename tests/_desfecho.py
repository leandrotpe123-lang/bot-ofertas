"""
O DESFECHO de uma execução de arquivo de teste — o critério único dos
executores de mutação (tests/mutacoes_*.py e
tests/diferencial_remocao_brain.py) para dizer se uma mutação morreu.

  PASSA    código de saída 0
  FALHA    código 1 COM o resumo do runner da casa ("TESTES: a/b verdes |
           ASSERCOES: n | FALHAS: k", k > 0): falha EXPLÍCITA de checagem.
           É o ÚNICO desfecho que conta como detecção
  TIMEOUT  passou do prazo; o grupo de processos inteiro é morto. NÃO é
           detecção: pode ser lentidão, interferência ou um travamento sem
           relação com a mutação — reproduzir isolado, com controle sem
           mutação, antes de concluir qualquer coisa
  ERRO     qualquer outro fim: código fora de {0, 1}, ou código 1 sem o
           resumo (o arquivo quebrou fora dos testes: import, ambiente,
           infraestrutura). NÃO é detecção; é investigação

A base (o arquivo sem mutação) tem de dar PASSA; base que não passa
invalida a rodada inteira daquele arquivo.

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


class Execucao:
    __slots__ = ("teste", "desfecho", "rc", "saida", "duracao_s")

    def __init__(self, teste, desfecho, rc, saida, duracao_s):
        self.teste, self.desfecho, self.rc = teste, desfecho, rc
        self.saida, self.duracao_s = saida, duracao_s

    @property
    def resumo(self) -> str:
        m = _RESUMO.search(self.saida)
        return m.group(0).strip() if m else ""

    @property
    def falhas(self) -> list:
        """As linhas de falha dos runners da casa (`   > ...` e `-> ...`)."""
        return [l.strip() for l in self.saida.splitlines()
                if l.strip().startswith((">", "->"))]

    def __repr__(self):
        return f"{os.path.basename(self.teste)}: {self.desfecho} rc={self.rc} {self.duracao_s:.1f}s"


def classificar(rc, saida: str) -> str:
    """O desfecho pelo código de saída e pela saída (rc None = timeout)."""
    if rc is None:
        return TIMEOUT
    if rc == 0:
        return PASSA
    if rc == 1:
        m = _RESUMO.search(saida)
        if m and int(m.group(4)) > 0:
            return FALHA
    return ERRO


def executar(teste: str, cwd: str, env: dict, prazo_s: float) -> Execucao:
    """Roda `python <teste>` em `cwd` com prazo. No prazo estourado, mata o
    GRUPO de processos (o teste pode ter filhos, ex.: git) e devolve TIMEOUT."""
    t0 = time.monotonic()
    p = subprocess.Popen([sys.executable, teste], cwd=cwd, env=env, text=True,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                         start_new_session=True)
    try:
        saida, _ = p.communicate(timeout=prazo_s)
        rc = p.returncode
    except subprocess.TimeoutExpired:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        saida, _ = p.communicate()
        rc = None
    return Execucao(teste, classificar(rc, saida or ""), rc, saida or "", time.monotonic() - t0)


def agregar(execucoes) -> str:
    """O desfecho de uma mutação que rodou vários arquivos: FALHA se algum
    falhou explicitamente; senão TIMEOUT, se algum estourou; senão ERRO, se
    algum quebrou; senão PASSA."""
    ds = {e.desfecho for e in execucoes}
    for d in (FALHA, TIMEOUT, ERRO):
        if d in ds:
            return d
    return PASSA
