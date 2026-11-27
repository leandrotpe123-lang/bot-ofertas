"""
Camada 7 — Banco: a lista própria de cada lista de afiliado de terceiro.

Responsabilidade ÚNICA: a tabela `ml_lista_propria` — para cada lista
de origem (uuid da lista de outro afiliado), QUAL lista da nossa conta
a espelha, o link curto dela e os itens que JÁ entraram. É o que faz
a mesma lista de origem nunca virar duas listas nossas, e o link
publicado nunca mudar.

RESERVA ANTES DA CRIAÇÃO (duas fases)
  1. `db_lista_reservar` grava a linha com `lista=''` ANTES de pedir a
     lista ao Mercado Livre. É um INSERT na chave primária: só um
     pedido — de qualquer processo que use este banco — ganha a reserva.
     Sem reserva, ninguém cria.
  2. Criada a lista, `db_lista_gravar` põe o id dela na linha.
  Linha com `lista=''` = criação em andamento OU interrompida (a lista
  pode existir no Mercado Livre sem o id aqui). Ninguém cria outra por
  causa dela — nem com o passar do tempo. Ela só sai por:
    · `db_lista_liberar` — o servidor RECUSOU a criação DESTA reserva
      (nada foi criado);
    · `db_lista_liberar_autorizada` — o dono mandou liberar
      (ML_LISTA_LIBERAR). Cada autorização (origem + código) é CONSUMIDA
      na tabela `ml_lista_liberacao`, na mesma transação que apaga a
      reserva: vale UMA vez, para sempre — reinício nenhum a reaproveita;
    · `db_lista_adotar` — o dono indicou a lista que existe
      (ML_LISTA_ADOTAR) e o servidor confirmou que ela é nossa.

PÚBLICA (coluna `publica`)
  O Mercado Livre cria a lista PRIVADA. `db_lista_marcar_publica` grava
  o fato DEPOIS de o servidor aceitar o PUT change-privacy — e só para a
  mesma lista. `db_lista_gravar` o preserva enquanto a lista for a
  mesma. Linha antiga (anterior à coluna), reserva e adoção: 0.

LISTA QUE SUMIU (apagada no app)
  `db_lista_esquecer` apaga o registro que aponta para ESSA lista — só
  depois de o servidor dizer, duas vezes, que ela não existe (404 nos
  detalhes). A origem volta a ser livre: a próxima criação passa pela
  reserva normal.

Escritor único: plataformas.mercadolivre.lista_propria, sob o lock da
lista de origem. Não participa de identidade, família, decisão nem
publicação. As funções nunca levantam.
"""
from __future__ import annotations

import json
import sqlite3
import time
from typing import Optional, Tuple

from database_conexao import _db


def db_lista_obter(origem: str) -> Tuple[bool, Optional[dict]]:
    """(ok, registro). ok=False é banco indisponível — DIFERENTE de
    "não existe": quem chama não pode criar lista nova sem saber.
    Registro com `lista` vazia é RESERVA (criação em andamento ou
    interrompida). `publica`: o servidor já aceitou torná-la pública."""
    try:
        with _db() as db:
            row = db.execute(
                "SELECT lista, link, itens, ts, publica FROM ml_lista_propria WHERE origem=?",
                (str(origem),)).fetchone()
    except Exception:
        return False, None
    if row is None:
        return True, None
    try:
        itens = [str(i) for i in json.loads(row[2] or "[]")]
    except Exception:
        itens = []
    return True, {"lista": row[0] or "", "link": row[1] or "", "itens": itens,
                  "ts": float(row[3] or 0), "publica": bool(row[4])}


def db_lista_reservar(origem: str) -> bool:
    """Reserva a origem para UMA criação. True = esta chamada ganhou.
    False = já existe linha (outra criação, de qualquer processo) ou o
    banco falhou — nos dois casos, não se cria."""
    agora = time.time()
    try:
        with _db() as db:
            db.execute(
                "INSERT INTO ml_lista_propria(origem,lista,link,itens,ts,ts_sync)"
                " VALUES(?,'','','[]',?,?)", (str(origem), agora, agora))
        return True
    except sqlite3.IntegrityError:
        return False
    except Exception:
        return False


def db_lista_adotar(origem: str, lista: str) -> bool:
    """Põe uma lista JÁ EXISTENTE na reserva sem lista (reconciliação por
    intervenção do dono, depois de o servidor confirmar que a lista é
    nossa). Condicional: só preenche reserva vazia. True = adotada."""
    agora = time.time()
    try:
        with _db() as db:
            cur = db.execute(
                "UPDATE ml_lista_propria SET lista=?, ts_sync=? WHERE origem=? AND lista=''",
                (str(lista), agora, str(origem)))
            return cur.rowcount == 1
    except Exception:
        return False


def db_lista_liberar(origem: str) -> bool:
    """Desfaz a reserva — só quando o servidor RECUSOU a criação (nada
    foi criado). Nunca apaga linha que já tem lista."""
    try:
        with _db() as db:
            db.execute("DELETE FROM ml_lista_propria WHERE origem=? AND lista=''",
                       (str(origem),))
        return True
    except Exception:
        return False


def db_lista_esquecer(origem: str, lista: str) -> bool:
    """Apaga o registro desta origem que aponta para ESTA lista — a lista
    não existe mais no Mercado Livre (404 confirmado). Outra lista no
    registro não é tocada. True = apagado."""
    try:
        with _db() as db:
            cur = db.execute(
                "DELETE FROM ml_lista_propria WHERE origem=? AND lista=? AND lista<>''",
                (str(origem), str(lista)))
            return cur.rowcount == 1
    except Exception:
        return False


def db_lista_liberar_autorizada(origem: str, autorizacao: str) -> str:
    """Libera a reserva SEM lista consumindo a autorização do dono, numa
    transação só (BEGIN IMMEDIATE): ou as duas coisas acontecem, ou
    nenhuma.

      "liberada"     reserva apagada e autorização registrada como usada;
      "consumida"    esta autorização já foi usada antes — nada muda;
      "sem_reserva"  não há reserva sem lista — a autorização NÃO é gasta;
      "erro"         banco falhou — nada muda."""
    try:
        with _db() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                row = db.execute(
                    "SELECT 1 FROM ml_lista_propria WHERE origem=? AND lista=''",
                    (str(origem),)).fetchone()
                if row is None:
                    db.execute("ROLLBACK")
                    return "sem_reserva"
                try:
                    db.execute(
                        "INSERT INTO ml_lista_liberacao(origem,autorizacao,ts) VALUES(?,?,?)",
                        (str(origem), str(autorizacao), time.time()))
                except sqlite3.IntegrityError:
                    db.execute("ROLLBACK")
                    return "consumida"
                db.execute("DELETE FROM ml_lista_propria WHERE origem=? AND lista=''",
                           (str(origem),))
                db.execute("COMMIT")
                return "liberada"
            except Exception:
                db.execute("ROLLBACK")
                raise
    except Exception:
        return "erro"


def db_lista_gravar(origem: str, lista: str, link: str, itens) -> bool:
    """Grava o registro inteiro (lista, link, itens), preservando a data
    da reserva e — se a lista é a MESMA — o fato `publica`. True = gravado."""
    agora = time.time()
    try:
        with _db() as db:
            antigo = db.execute(
                "SELECT ts, lista, publica FROM ml_lista_propria WHERE origem=?",
                (str(origem),)).fetchone()
            publica = 1 if (antigo and antigo[1] == str(lista) and antigo[2]) else 0
            db.execute(
                "INSERT OR REPLACE INTO ml_lista_propria(origem,lista,link,itens,ts,ts_sync,publica)"
                " VALUES(?,?,?,?,?,?,?)",
                (str(origem), str(lista), str(link or ""),
                 json.dumps(sorted({str(i) for i in itens})),
                 antigo[0] if antigo else agora, agora, publica))
        return True
    except Exception:
        return False


def db_lista_marcar_publica(origem: str, lista: str) -> bool:
    """Registra que a lista desta origem FICOU PÚBLICA — só depois de o
    servidor aceitar o PUT, e só se o registro aponta para ESSA lista.
    True = registrado."""
    try:
        with _db() as db:
            cur = db.execute(
                "UPDATE ml_lista_propria SET publica=1, ts_sync=?"
                " WHERE origem=? AND lista=? AND lista<>''",
                (time.time(), str(origem), str(lista)))
            return cur.rowcount == 1
    except Exception:
        return False
