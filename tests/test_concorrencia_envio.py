"""
CONCORRÊNCIA DO ORÇAMENTO DE ENVIO — saida.operar com várias chamadas ao
mesmo tempo sob o semáforo REAL de 3 vagas (F20; cartão D do mapa: "provas
fortes de concorrência").

tests/test_orcamento_envio.py (O01–O11) prova a semântica de UMA chamada,
com um semáforo de 1 vaga. Aqui várias chamadas correm juntas contra um
asyncio.Semaphore(3): a mesma classe e a mesma capacidade que
globals._init_globals instala em config._SEM_ENVIO na produção.

  V01  a capacidade é a da produção: globals cria o _SEM_ENVIO uma única
       vez, como asyncio.Semaphore(3); o semáforo dos cenários é dessa
       classe, com essas vagas
  V02  seis chamadas simultâneas: entram exatamente 3 e as outras ficam NA
       FILA DO SEMÁFORO; cada saída (fora da ordem de chegada) deixa entrar
       exatamente uma; todas terminam, com uma tentativa cada; nunca mais de
       3 dentro; cada op roda segurando exatamente uma vaga (sem aquisição
       aninhada); no fim, nenhuma vaga ocupada
  V03  FloodWait sob concorrência: com 3 dentro e 2 na fila, a op que recebe
       FloodWait solta a vaga e espera FORA do semáforo, e uma da fila entra
       no lugar dela; acabada a espera, a nova tentativa volta para a fila
       (com as 3 vagas ocupadas, não entra), entra quando sai uma, e termina
  V04  erro que sobe (FloodWait acima do limite, conexao=False, erro
       qualquer) devolve a vaga na hora: a fila anda e nada fica preso
  V05  carga: 24 chamadas com roteiros mistos (sucesso, FloodWait, falha de
       conexão, erro), liberadas numa ordem pseudoaleatória de semente fixa
       (3 sementes). A cada passo: no máximo 3 dentro, vaga ocupada só por
       op rodando, nenhuma vaga livre com fila, nenhuma aquisição aninhada.
       No fim, cada chamada tem o desfecho, as tentativas e as esperas que o
       roteiro manda, e todas as esperas foram fora da vaga

DETERMINISMO (nada depende de relógio):
  · cada op espera uma porta (asyncio.Event) do teste antes de devolver ou
    levantar o que o roteiro manda;
  · a espera do operar (o asyncio.sleep do FloodWait e do recuo) vira uma
    porta que anota quem esperou, quantos segundos e quantas vagas a tarefa
    segurava;
  · "assentar" é ceder a vez ao loop _ASSENTAR vezes com o asyncio.sleep(0)
    de verdade (zero segundos) e conferir que outras _ASSENTAR vezes não
    mudam nada: o loop parou, e só uma porta aberta pelo teste destrava
    alguém. O loop do asyncio é de uma thread só, então a sequência é a
    mesma em toda execução;
  · travamento ou vaga perdida vira falha EXPLÍCITA de checagem; as tarefas
    que sobram são canceladas no fim do cenário. O prazo _PRAZO_S em volta
    de cada cenário só existe para o teste nunca pendurar a suíte: nenhuma
    checagem depende dele.

INSTRUMENTO: o semáforo é um asyncio.Semaphore(3) (type(...) is
asyncio.Semaphore). Só o acquire/release DA INSTÂNCIA é embrulhado, para
anotar que tarefa segura cada vaga, quantas estão na fila e o pico. O
embrulho chama os métodos originais, então FIFO, vagas e despertar são os do
asyncio. O `async with` do operar passa pelo embrulho porque o __aenter__ e o
__aexit__ do asyncio chamam self.acquire() e self.release().

O arquivo só usa saida.operar: para comparar com a base (main ecdffdc), basta
apontar saida.operar para o espelho_cupons._io de lá.
"""
import ast
import asyncio
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, preparar, rodar  # noqa: E402

preparar()

import client as modulo_client                       # noqa: E402
import config                                        # noqa: E402
import medicao_edicao                                # noqa: E402
from telethon.errors import FloodWaitError           # noqa: E402

from pipeline import saida                           # noqa: E402

VAGAS = 3                       # globals._init_globals: asyncio.Semaphore(3) (V01 confere)
_DORMIR = asyncio.sleep         # o de verdade, guardado antes de qualquer troca
_ASSENTAR = 100                 # vezes que se cede a vez ao loop por passo (0 s cada)
_PRAZO_S = 60                   # só para nunca pendurar a suíte; nenhuma checagem depende dele
_SEMENTES = (1, 2, 3)           # V05


def _flood(s):
    try:
        return FloodWaitError(request=None, capture=s)     # Telethon real
    except TypeError:
        return FloodWaitError(s)                           # fake do harness


# ─────────────────────────────────────────────────────────────────
# V01 · a capacidade dos cenários é a da produção
# ─────────────────────────────────────────────────────────────────
def _criacoes_do_semaforo():
    """[(linha, construtor, argumentos, nomeados)] de toda atribuição a
    <x>._SEM_ENVIO em globals.py."""
    arv = ast.parse(open(os.path.join(RAIZ, "globals.py"), encoding="utf-8").read())
    out = []
    for n in ast.walk(arv):
        if isinstance(n, (ast.Assign, ast.AnnAssign)):
            alvos = n.targets if isinstance(n, ast.Assign) else [n.target]
            if any(isinstance(t, ast.Attribute) and t.attr == "_SEM_ENVIO" for t in alvos):
                v = n.value
                if isinstance(v, ast.Call):
                    out.append((n.lineno, ast.unparse(v.func),
                                [a.value if isinstance(a, ast.Constant) else ast.unparse(a) for a in v.args],
                                [k.arg for k in v.keywords]))
                else:
                    out.append((n.lineno, ast.unparse(v) if v is not None else None, [], []))
    return out


def test_V01_capacidade_da_producao(r):
    c = _criacoes_do_semaforo()
    r.check(len(c) == 1 and c[0][1] == "asyncio.Semaphore" and c[0][2] == [VAGAS] and not c[0][3],
            "V01.capacidade_da_producao", f"globals.py: {c}; cenários: {VAGAS}")
    sem = _Vagas().sem
    r.check(type(sem) is asyncio.Semaphore and not sem.locked(), "V01.semaforo_real",
            f"{type(sem)!r} locked={sem.locked()}")


# ─────────────────────────────────────────────────────────────────
# Instrumento: semáforo real, cenário, ops e esperas com porta
# ─────────────────────────────────────────────────────────────────
class _Vagas:
    """Um asyncio.Semaphore(VAGAS) de verdade. O acquire/release da instância
    é embrulhado só para anotar; quem faz o trabalho são os originais."""

    def __init__(self):
        self.sem = asyncio.Semaphore(VAGAS)
        self.donos = {}           # tarefa → vagas que ela segura agora
        self.ocupadas = 0
        self.pico = 0
        self.na_fila = 0          # tarefas dentro do acquire, ainda sem vaga
        self.aninhadas = []       # tarefa que pediu vaga já segurando uma
        self.alheias = []         # release por tarefa que não segurava vaga
        adquirir, soltar = self.sem.acquire, self.sem.release

        async def acquire():
            t = asyncio.current_task()
            if self.donos.get(t, 0):
                self.aninhadas.append(t.get_name())
            self.na_fila += 1
            try:
                await adquirir()
            finally:
                self.na_fila -= 1
            self.donos[t] = self.donos.get(t, 0) + 1
            self.ocupadas += 1
            self.pico = max(self.pico, self.ocupadas)
            return True

        def release():
            t = asyncio.current_task()
            if self.donos.get(t, 0) < 1:
                self.alheias.append(t.get_name() if t else None)
            else:
                self.donos[t] -= 1
            self.ocupadas -= 1
            soltar()

        self.sem.acquire, self.sem.release = acquire, release

    def da(self, tarefa):
        return self.donos.get(tarefa, 0)


class _Espera:
    """Uma espera do operar (asyncio.sleep trocado): quem, quanto, com
    quantas vagas da própria tarefa, e a porta que o teste abre."""
    __slots__ = ("nome", "segundos", "vagas_da_tarefa", "porta")

    def __init__(self, nome, segundos, vagas_da_tarefa):
        self.nome, self.segundos, self.vagas_da_tarefa = nome, segundos, vagas_da_tarefa
        self.porta = asyncio.Event()

    def __repr__(self):
        return f"({self.nome}, {self.segundos}s, vagas {self.vagas_da_tarefa})"


class _Op:
    """A op passada a saida.operar. Cada tentativa anota a entrada, espera a
    porta do teste e devolve/levanta o próximo passo do roteiro."""

    def __init__(self, cena, nome, roteiro):
        self.cena, self.nome = cena, nome
        self.roteiro = list(roteiro)
        self.tentativas = 0
        self.portas = []
        self.vagas_proprias = []   # vagas que a própria tarefa segurava ao entrar
        self.clientes = []

    async def __call__(self, c):
        cena = self.cena
        self.tentativas += 1
        self.clientes.append(c)
        self.vagas_proprias.append(cena.vagas.da(asyncio.current_task()))
        cena.dentro.add(self.nome)
        cena.pico_dentro = max(cena.pico_dentro, len(cena.dentro))
        porta = asyncio.Event()
        self.portas.append(porta)
        try:
            await porta.wait()
        finally:
            cena.dentro.discard(self.nome)
        passo = self.roteiro.pop(0) if self.roteiro else "ok"
        if isinstance(passo, BaseException):
            raise passo
        return f"{self.nome}:{passo}"


class _Cena:
    def __init__(self):
        self.vagas = _Vagas()
        self.sentinela = object()
        self.ops = {}              # nome → _Op
        self.tarefas = {}          # nome → Task
        self.esperas = []          # _Espera, na ordem
        self.dentro = set()        # ops rodando agora (entre a entrada e a saída)
        self.pico_dentro = 0
        self.pico_fila = 0
        self.violacoes = []        # invariantes quebradas, com o passo
        self.presas = []           # tarefas que o cenário deixou sem terminar

    def op(self, nome, roteiro=("ok",)):
        self.ops[nome] = _Op(self, nome, roteiro)
        return self.ops[nome]

    def lancar(self, nome, conexao=True):
        o = self.ops[nome]
        coro = saida.operar(o) if conexao else saida.operar(o, conexao=False)
        self.tarefas[nome] = asyncio.create_task(coro, name=nome)

    def soltar(self, nome):
        """Abre a porta da tentativa em curso de `nome`. Falso se não estava dentro."""
        if nome not in self.dentro:
            return False
        self.ops[nome].portas[-1].set()
        return True

    def soltar_espera(self, nome):
        """Abre a espera pendente de `nome`. Falso se não havia."""
        for e in self.esperas:
            if e.nome == nome and not e.porta.is_set():
                e.porta.set()
                return True
        return False

    def esperando(self):
        return [e for e in self.esperas if not e.porta.is_set()]

    async def sono(self, s, *a, **k):
        t = asyncio.current_task()
        e = _Espera(t.get_name(), s, self.vagas.da(t))
        self.esperas.append(e)
        await e.porta.wait()

    def comecou(self):
        pass

    def _foto(self):
        v = self.vagas
        return (tuple(sorted(self.dentro)), v.na_fila, v.ocupadas, len(self.esperas),
                tuple(o.tentativas for o in self.ops.values()),
                tuple(t.done() for t in self.tarefas.values()))

    async def assentar(self, rotulo):
        """Cede a vez ao loop _ASSENTAR vezes (0 s); confere que outras
        _ASSENTAR vezes não mudam nada (o loop parou: só uma porta aberta pelo
        teste destrava alguém) e confere as invariantes."""
        for _ in range(_ASSENTAR):
            await _DORMIR(0)
        foto = self._foto()
        for _ in range(_ASSENTAR):
            await _DORMIR(0)
        if self._foto() != foto:
            self.violacoes.append(f"{rotulo}: o loop não parou em {_ASSENTAR} vezes")
        v, dentro = self.vagas, len(self.dentro)
        self.pico_fila = max(self.pico_fila, v.na_fila)
        if dentro > VAGAS:
            self.violacoes.append(f"{rotulo}: {dentro} ops dentro")
        if v.ocupadas != dentro:
            self.violacoes.append(f"{rotulo}: {v.ocupadas} vagas ocupadas com {dentro} ops rodando")
        if v.na_fila and v.ocupadas < VAGAS:
            self.violacoes.append(f"{rotulo}: vaga livre com {v.na_fila} na fila")

    def desfecho(self, nome):
        t = self.tarefas.get(nome)
        if t is None or not t.done():
            return ("pendente", None)
        if t.cancelled():
            return ("cancelada", None)
        if t.exception() is not None:
            return ("erro", t.exception())
        return ("ok", t.result())

    def sem_tentativa(self):
        return sorted(n for n, o in self.ops.items() if o.tentativas == 0)

    def terminadas_ok(self):
        """[(nome, problema)] de toda op que não terminou com '<nome>:ok'."""
        return [(n, self.desfecho(n)) for n in sorted(self.ops)
                if self.desfecho(n) != ("ok", f"{n}:ok")]


def _rodar(r, prefixo, cenario, *args):
    """Roda `cenario(r, cena, *args)` com o semáforo real em config._SEM_ENVIO,
    cliente sentinela, comecou() neutro e asyncio.sleep trocado pela porta.
    Restaura tudo no fim; cancela o que ficou pendurado e o registra."""
    ant = (modulo_client.client, config._SEM_ENVIO, medicao_edicao.comecou, asyncio.sleep)
    caixa = {}

    async def _run():
        cena = _Cena()
        caixa["cena"] = cena
        config._SEM_ENVIO = cena.vagas.sem
        modulo_client.client = cena.sentinela
        medicao_edicao.comecou = cena.comecou
        asyncio.sleep = cena.sono
        try:
            await asyncio.wait_for(cenario(r, cena, *args), _PRAZO_S)
        finally:
            cena.presas = sorted(n for n, t in cena.tarefas.items() if not t.done())
            for n in cena.presas:
                cena.tarefas[n].cancel()
            if cena.presas:
                await asyncio.gather(*(cena.tarefas[n] for n in cena.presas), return_exceptions=True)
            (modulo_client.client, config._SEM_ENVIO,
             medicao_edicao.comecou, asyncio.sleep) = ant

    try:
        asyncio.run(_run())
        erro = None
    except BaseException as e:                     # noqa: BLE001
        erro = e
    finally:
        (modulo_client.client, config._SEM_ENVIO,
         medicao_edicao.comecou, asyncio.sleep) = ant
    cena = caixa.get("cena")
    r.check(erro is None, f"{prefixo}.cenario_sem_excecao", repr(erro))
    r.check(cena is not None and not cena.presas, f"{prefixo}.nenhuma_tarefa_presa",
            str(cena and cena.presas))
    return cena


def _fim_limpo(cena):
    """(ok, detalhe): no fim, nenhuma vaga ocupada, ninguém na fila, nenhum dono."""
    v = cena.vagas
    donos = {t.get_name(): n for t, n in v.donos.items() if n}
    ok = v.ocupadas == 0 and v.na_fila == 0 and not donos and not v.sem.locked() and not cena.dentro
    return ok, f"ocupadas={v.ocupadas} na_fila={v.na_fila} donos={donos} locked={v.sem.locked()}"


# ─────────────────────────────────────────────────────────────────
# V02 · seis chamadas simultâneas, 3 vagas
# ─────────────────────────────────────────────────────────────────
async def _cenario_V02(r, cena):
    nomes = ["A", "B", "C", "D", "E", "F"]
    for n in nomes:
        cena.op(n)
    for n in nomes:
        cena.lancar(n)
    await cena.assentar("lançadas as 6")
    primeiras = sorted(cena.dentro)
    r.check(len(primeiras) == VAGAS and cena.vagas.ocupadas == VAGAS, "V02.entram_exatamente_tres",
            f"dentro={primeiras} ocupadas={cena.vagas.ocupadas}")
    fila = cena.sem_tentativa()
    r.check(len(fila) == len(nomes) - VAGAS and cena.vagas.na_fila == len(fila)
            and cena.vagas.sem.locked() and not any(cena.tarefas[n].done() for n in fila),
            "V02.a_quarta_espera_na_fila_do_semaforo",
            f"sem tentativa={fila} na_fila={cena.vagas.na_fila} locked={cena.vagas.sem.locked()}")

    # solta uma por vez, sempre a de nome maior entre as que estão dentro
    # (não é a ordem de chegada): cada saída deixa entrar exatamente uma da fila
    passos, ruins = 0, []
    while cena.dentro and passos <= len(nomes):
        passos += 1
        alvo = max(cena.dentro)
        fila_antes = cena.vagas.na_fila
        entraram_antes = {n for n in nomes if cena.ops[n].tentativas}
        cena.soltar(alvo)
        await cena.assentar(f"saiu {alvo}")
        novas = sorted({n for n in nomes if cena.ops[n].tentativas} - entraram_antes)
        esperado = 1 if fila_antes else 0
        if (cena.desfecho(alvo) != ("ok", f"{alvo}:ok") or len(novas) != esperado
                or cena.vagas.na_fila != fila_antes - esperado):
            ruins.append(f"saiu {alvo} ({cena.desfecho(alvo)[0]}): entraram {novas}, "
                         f"fila {fila_antes}→{cena.vagas.na_fila}")
    r.check(not ruins and passos == len(nomes), "V02.cada_saida_deixa_entrar_uma",
            f"{ruins} passos={passos}")

    r.check(not cena.terminadas_ok()
            and all(o.tentativas == 1 and o.clientes == [cena.sentinela] for o in cena.ops.values()),
            "V02.todas_terminam",
            f"{cena.terminadas_ok()} tentativas={ {n: o.tentativas for n, o in cena.ops.items()} }")
    r.check(cena.pico_dentro == VAGAS and cena.vagas.pico == VAGAS, "V02.no_maximo_tres",
            f"pico de ops dentro={cena.pico_dentro} pico de vagas={cena.vagas.pico}")
    r.check(all(o.vagas_proprias == [1] for o in cena.ops.values()), "V02.cada_op_com_uma_vaga",
            str({n: o.vagas_proprias for n, o in cena.ops.items()}))
    r.check(not cena.vagas.aninhadas and not cena.vagas.alheias, "V02.sem_aquisicao_aninhada",
            f"aninhadas={cena.vagas.aninhadas} alheias={cena.vagas.alheias}")
    r.check(not cena.violacoes, "V02.invariantes_a_cada_passo", str(cena.violacoes[:5]))
    ok, det = _fim_limpo(cena)
    r.check(ok, "V02.nenhuma_vaga_presa", det)


def test_V02_seis_simultaneas_tres_vagas(r):
    _rodar(r, "V02", _cenario_V02)


# ─────────────────────────────────────────────────────────────────
# V03 · FloodWait sob concorrência
# ─────────────────────────────────────────────────────────────────
async def _cenario_V03(r, cena):
    cena.op("A", [_flood(7), "ok"])
    for n in "BCDE":
        cena.op(n)
    for n in "ABC":
        cena.lancar(n)
    await cena.assentar("A, B, C lançadas")
    for n in "DE":
        cena.lancar(n)
    await cena.assentar("D, E lançadas")
    r.check(sorted(cena.dentro) == ["A", "B", "C"] and cena.vagas.na_fila == 2,
            "V03.tres_dentro_duas_na_fila", f"dentro={sorted(cena.dentro)} na_fila={cena.vagas.na_fila}")
    tarefa_a = cena.tarefas["A"]

    # 1. A recebe FloodWait(7) com B e C rodando
    cena.soltar("A")
    await cena.assentar("A recebeu FloodWait")
    da_fila = sorted(cena.dentro & {"D", "E"})
    r.check([(e.nome, e.segundos, e.vagas_da_tarefa) for e in cena.esperas] == [("A", 7, 0)]
            and cena.vagas.da(tarefa_a) == 0 and cena.vagas.ocupadas == VAGAS and not tarefa_a.done(),
            "V03.espera_fora_da_vaga",
            f"esperas={cena.esperas} vagas de A={cena.vagas.da(tarefa_a)} ocupadas={cena.vagas.ocupadas}")
    r.check(len(da_fila) == 1 and {"B", "C"} <= cena.dentro and cena.vagas.na_fila == 1,
            "V03.outra_entra_na_vaga_dela", f"dentro={sorted(cena.dentro)} na_fila={cena.vagas.na_fila}")

    # 2. a espera de A acaba com as 3 vagas ocupadas: a nova tentativa vai para a fila
    cena.soltar_espera("A")
    await cena.assentar("acabou a espera de A")
    r.check(cena.ops["A"].tentativas == 1 and "A" not in cena.dentro and cena.vagas.na_fila == 2
            and cena.vagas.da(tarefa_a) == 0 and len(cena.dentro) == VAGAS,
            "V03.nova_tentativa_espera_vaga",
            f"tentativas de A={cena.ops['A'].tentativas} dentro={sorted(cena.dentro)} "
            f"na_fila={cena.vagas.na_fila}")

    # 3. saem B e C: entram, uma a cada saída, a que sobrou da fila e a nova tentativa de A
    entradas = []
    for alvo in ("B", "C"):
        antes = {n: o.tentativas for n, o in cena.ops.items()}
        cena.soltar(alvo)
        await cena.assentar(f"saiu {alvo}")
        entradas.append(sorted(n for n, o in cena.ops.items() if o.tentativas > antes[n]))
    resto_da_fila = sorted({"D", "E"} - set(da_fila))
    r.check(sorted(sum(entradas, [])) == sorted(["A"] + resto_da_fila)
            and all(len(x) == 1 for x in entradas)
            and cena.ops["A"].tentativas == 2 and cena.ops["A"].vagas_proprias == [1, 1],
            "V03.a_original_tenta_de_novo",
            f"entradas={entradas} tentativas de A={cena.ops['A'].tentativas} "
            f"vagas de A ao entrar={cena.ops['A'].vagas_proprias}")

    # 4. saem todas
    passos = 0
    while cena.dentro and passos <= 5:
        passos += 1
        cena.soltar(max(cena.dentro))
        await cena.assentar("fim")
    r.check(not cena.terminadas_ok() and len(cena.esperas) == 1
            and all(o.tentativas == 1 for n, o in cena.ops.items() if n != "A"),
            "V03.todas_terminam",
            f"{cena.terminadas_ok()} esperas={cena.esperas} "
            f"tentativas={ {n: o.tentativas for n, o in cena.ops.items()} }")
    r.check(cena.pico_dentro == VAGAS and cena.vagas.pico == VAGAS, "V03.nunca_mais_de_tres",
            f"pico de ops dentro={cena.pico_dentro} pico de vagas={cena.vagas.pico}")
    r.check(not cena.violacoes, "V03.invariantes_a_cada_passo", str(cena.violacoes[:5]))
    r.check(not cena.vagas.aninhadas and not cena.vagas.alheias
            and all(v == 1 for o in cena.ops.values() for v in o.vagas_proprias),
            "V03.sem_aquisicao_aninhada",
            f"aninhadas={cena.vagas.aninhadas} alheias={cena.vagas.alheias}")
    ok, det = _fim_limpo(cena)
    r.check(ok, "V03.nenhuma_vaga_presa", det)


def test_V03_floodwait_sob_concorrencia(r):
    _rodar(r, "V03", _cenario_V03)


# ─────────────────────────────────────────────────────────────────
# V04 · erro que sobe devolve a vaga
# ─────────────────────────────────────────────────────────────────
async def _cenario_V04(r, cena):
    erros = {"X1": ([_flood(saida._FLOOD_MAX_S + 1)], True, FloodWaitError),
             "X2": ([ConnectionError("x")], False, ConnectionError),
             "X3": ([ValueError("x")], True, ValueError)}
    for n, (roteiro, _, _) in erros.items():
        cena.op(n, roteiro)
    for n in ("Y1", "Y2", "Y3"):
        cena.op(n)
    for n, (_, conexao, _) in erros.items():
        cena.lancar(n, conexao)
    await cena.assentar("X lançadas")
    for n in ("Y1", "Y2", "Y3"):
        cena.lancar(n)
    await cena.assentar("Y lançadas")
    r.check(sorted(cena.dentro) == ["X1", "X2", "X3"] and cena.vagas.na_fila == 3,
            "V04.tres_dentro_tres_na_fila", f"dentro={sorted(cena.dentro)} na_fila={cena.vagas.na_fila}")

    sobem, liberam = [], []
    for n, (_, _, tipo) in erros.items():
        fila_antes = cena.vagas.na_fila
        cena.soltar(n)
        await cena.assentar(f"{n} levantou")
        d, valor = cena.desfecho(n)
        if not (d == "erro" and isinstance(valor, tipo) and cena.ops[n].tentativas == 1):
            sobem.append(f"{n}: {d} {valor!r} tentativas={cena.ops[n].tentativas}")
        if not (cena.vagas.na_fila == fila_antes - 1 and cena.vagas.ocupadas == VAGAS
                and n not in cena.dentro):
            liberam.append(f"{n}: fila {fila_antes}→{cena.vagas.na_fila} ocupadas={cena.vagas.ocupadas}")
    r.check(not sobem and not cena.esperas, "V04.erro_sobe_sem_espera", f"{sobem} esperas={cena.esperas}")
    r.check(not liberam, "V04.erro_libera_a_vaga", str(liberam))

    passos = 0
    while cena.dentro and passos <= 3:
        passos += 1
        cena.soltar(max(cena.dentro))
        await cena.assentar("fim")
    r.check(all(cena.desfecho(n) == ("ok", f"{n}:ok") for n in ("Y1", "Y2", "Y3")),
            "V04.a_fila_termina", str({n: cena.desfecho(n) for n in ("Y1", "Y2", "Y3")}))
    r.check(not cena.violacoes and not cena.vagas.aninhadas and not cena.vagas.alheias
            and cena.vagas.pico <= VAGAS,
            "V04.invariantes_a_cada_passo",
            f"{cena.violacoes[:5]} aninhadas={cena.vagas.aninhadas} pico={cena.vagas.pico}")
    ok, det = _fim_limpo(cena)
    r.check(ok, "V04.nenhuma_vaga_presa", det)


def test_V04_erro_devolve_a_vaga(r):
    _rodar(r, "V04", _cenario_V04)


# ─────────────────────────────────────────────────────────────────
# V05 · carga: 24 chamadas, roteiros mistos, ordem de semente fixa
# ─────────────────────────────────────────────────────────────────
# (roteiro, conexao, desfecho, tentativas, esperas em segundos) — pela
# política da main: _TENTATIVAS 3, _FLOOD_MAX_S 300, recuo 2**tentativa
_MENU = [
    (lambda: ["ok"], True, "ok", 1, []),
    (lambda: [_flood(5), "ok"], True, "ok", 2, [5]),
    (lambda: [ConnectionError("x"), "ok"], True, "ok", 2, [2]),
    (lambda: [_flood(1), OSError("x"), "ok"], True, "ok", 3, [1, 4]),
    (lambda: [asyncio.TimeoutError(), _flood(300), "ok"], True, "ok", 3, [2, 300]),
    (lambda: [_flood(2), _flood(2), _flood(2)], True, FloodWaitError, 3, [2, 2]),
    (lambda: [_flood(301)], True, FloodWaitError, 1, []),
    (lambda: [ConnectionError("x"), "ok"], False, ConnectionError, 1, []),
    (lambda: [ValueError("x")], True, ValueError, 1, []),
]
_CHAMADAS = 24


async def _cenario_V05(r, cena, semente, achados):
    rng = random.Random(semente)
    itens = [_MENU[i % len(_MENU)] for i in range(_CHAMADAS)]     # cada roteiro ao menos 2x
    rng.shuffle(itens)
    plano = {}
    for i, (fabrica, conexao, desfecho, tentativas, esperas) in enumerate(itens):
        nome = f"op{i:02d}"
        cena.op(nome, fabrica())
        plano[nome] = (conexao, desfecho, tentativas, esperas)
    for nome, (conexao, *_) in plano.items():
        cena.lancar(nome, conexao)
    await cena.assentar(f"s{semente} lançadas")

    passos = 0
    while passos < _CHAMADAS * 6:
        acoes = sorted([("op", n) for n in cena.dentro] + [("espera", e.nome) for e in cena.esperando()])
        if not acoes:
            break
        tipo, nome = rng.choice(acoes)
        if tipo == "op":
            cena.soltar(nome)
        else:
            cena.soltar_espera(nome)
        passos += 1
        await cena.assentar(f"s{semente} passo {passos} ({tipo} {nome})")

    errados = []
    for nome, (_, desfecho, tentativas, esperas) in plano.items():
        d, valor = cena.desfecho(nome)
        certo = (d == "ok" and valor == f"{nome}:ok") if desfecho == "ok" else \
                (d == "erro" and isinstance(valor, desfecho))
        feitas = [e.segundos for e in cena.esperas if e.nome == nome]
        if not certo or cena.ops[nome].tentativas != tentativas or feitas != esperas:
            errados.append(f"{nome}: {d} {valor!r} tentativas={cena.ops[nome].tentativas}/{tentativas} "
                           f"esperas={feitas}/{esperas}")
    achados["desfechos"] += [f"s{semente} {x}" for x in errados]
    achados["invariantes"] += cena.violacoes             # o rótulo já traz a semente
    achados["esperas_com_vaga"] += [f"s{semente} {e!r}" for e in cena.esperas if e.vagas_da_tarefa]
    achados["aninhadas"] += [f"s{semente} {x}" for x in cena.vagas.aninhadas + cena.vagas.alheias]
    achados["op_sem_vaga"] += [f"s{semente} {n} {o.vagas_proprias}" for n, o in cena.ops.items()
                               if any(v != 1 for v in o.vagas_proprias)]
    ok, det = _fim_limpo(cena)
    if not ok:
        achados["presa"].append(f"s{semente} {det}")
    achados["carga"].append((semente, passos, cena.pico_dentro, cena.vagas.pico, cena.pico_fila,
                             len(cena.esperas)))


def test_V05_carga_com_semente_fixa(r):
    achados = {k: [] for k in ("desfechos", "invariantes", "esperas_com_vaga", "aninhadas",
                                "op_sem_vaga", "presa", "carga")}
    for semente in _SEMENTES:
        _rodar(r, "V05", _cenario_V05, semente, achados)
    carga = achados["carga"]
    r.check(len(carga) == len(_SEMENTES)
            and all(pd == VAGAS and pv == VAGAS and pf == _CHAMADAS - VAGAS and ne >= _CHAMADAS // 2
                    for _, _, pd, pv, pf, ne in carga),
            "V05.carga_real",
            "(semente, passos, pico dentro, pico de vagas, pico da fila, esperas) = " + str(carga))
    r.check(not achados["desfechos"], "V05.desfecho_do_roteiro", str(achados["desfechos"][:5]))
    r.check(not achados["invariantes"], "V05.invariantes_a_cada_passo", str(achados["invariantes"][:5]))
    r.check(not achados["esperas_com_vaga"], "V05.esperas_fora_da_vaga", str(achados["esperas_com_vaga"][:5]))
    r.check(not achados["op_sem_vaga"], "V05.cada_op_com_uma_vaga", str(achados["op_sem_vaga"][:5]))
    r.check(not achados["aninhadas"], "V05.sem_aquisicao_aninhada", str(achados["aninhadas"][:5]))
    r.check(not achados["presa"], "V05.nenhuma_vaga_presa", str(achados["presa"]))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CONCORRÊNCIA DO ENVIO · saida.operar sob o Semaphore(3) real"))
