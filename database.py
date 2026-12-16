"""Camada 7 — Banco de dados SQLite. Toda persistência passa por aqui."""
#
# Implementação: database_conexao (conexão única, mutex, schema),
# database_links (links_cache + short_links), database_espelho
# (espelho_post — projeção no canal de cupons), database_posts
# (post_estado + oferta_index + origem_post + post_transferencia — o
# diário da mudança de canal), database_cupons
# (cupom_idx), database_completude (completude_canal — continuidade da
# completude da entrada), database_curadoria (curadoria_aval,
# curadoria_retida e curadoria_chave — aval dos canais curadores) e
# database_manutencao (retenção).
#
# Este arquivo é FACHADA: sem lógica, sem SQL, sem estado.
#
# Reexporta as 69 FUNÇÕES PÚBLICAS db_*. _db_conn e _db_lock NÃO são
# reexportados: nenhum consumidor os acessa, e reexportá-los seria bug —
# o import liga por VALOR e capturaria o None anterior a _init_db().
from __future__ import annotations

from database_conexao import _db, _fechar_db, _init_db
from database_completude import db_completude_carregar, db_completude_gravar
from database_curadoria import (db_curadoria_avaliar, db_curadoria_chaves_atuais,
                                db_curadoria_desfecho,
                                db_curadoria_em_liberacao, db_curadoria_estado,
                                db_curadoria_expirar, db_curadoria_liberar_por_sinal,
                                db_curadoria_reavaliar, db_curadoria_registrar_aval,
                                db_curadoria_retomar, db_curadoria_seguiu)
from database_espelho import (db_espelho_apagando,
                              db_espelho_apagando_geracoes,
                              db_espelho_apagando_pendentes,
                              db_espelho_apagou, db_espelho_ausentar,
                              db_espelho_del, db_espelho_geracao,
                              db_espelho_get, db_espelho_mover,
                              db_espelho_nao_apagou, db_espelho_set,
                              db_espelho_sumiu)
from database_cupons import (db_cupom_idx_buscar,
                             db_cupom_idx_registrar,
                             db_cupom_idx_registrar_inedito)
from database_links import (
    db_get_link,
    db_get_short,
    db_remover_link,
    db_set_link,
    db_set_short,
)
from database_manutencao import db_limpar
from database_posts import (
    db_absorver_ofertas,
    db_chaves_ocupadas,
    db_composicoes,
    db_desvincular_origem,
    db_exibida,
    db_fundir_posts,
    db_get_post,
    db_ofertas_de_post,
    db_origem_get,
    db_origem_set,
    db_origens_do_post,
    db_overlap_posts,
    db_post_vivo,
    db_textos_que_exibem,
    db_posts_vivos_com_prefixo,
    db_posts_vivos_recentes,
    db_registrar_conflito,
    db_registrar_post,
    db_remocoes_pendentes,
    db_mover_post,
    db_remover_post,
    db_set_delete_status,
    db_silenciar_post_apagado,
    db_transferencia,
    db_transferencia_abrir,
    db_transferencia_apagada,
    db_transferencia_apagando,
    db_transferencia_congelada,
    db_transferencia_copiada,
    db_transferencia_desfazer,
    db_transferencia_fechar,
    db_transferencia_tentou,
    db_transferencias,
    db_transferir_lideranca,
    db_vizinhos,
)
