# FOGUETÃO — regras de arquitetura e operação

Lido automaticamente por toda sessão do Claude Code neste repositório.
Contém **somente regras**. O repositório é **público** no GitHub: qualquer
pessoa lê o código, os PRs e os logs do CI. Nenhum segredo, token, cookie,
sessão ou valor de variável de ambiente pode aparecer aqui — nem em código,
commit, PR, issue, comentário ou log.

## 1. O sistema

- Userbot do Telegram (Telethon, MTProto — conta de usuário, não Bot API) que
  lê os canais-fonte (`config.GRUPOS_ORIGEM`), converte links em links de
  afiliado e publica, edita, funde e remove posts no canal de destino
  (`config.GRUPO_DESTINO`). Post de cupom sai também no canal de cupons
  (`CANAL_CUPONS`).
- Produção: serviço `worker` na Railway (`python main.py`, uma réplica), com
  volume persistente em `/data` onde vive o SQLite (`DB_PATH`). O mesmo
  processo serve o encurtador público (`web/redirect.py`).
- O código vive no GitHub: `github.com/leandrotpe123-lang/bot-ofertas`. A
  branch `main` é produção: o deploy do worker sai da `main` (§6).

## 2. Papéis — arquitetura aprovada

**Worker** — dono único da sessão do Telegram, do SQLite, dos locks e de toda
execução operacional (publicar, editar, sincronizar, fundir, remover).

**Brain** (futuro; ainda não existe) — serviço separado, de observação e
diagnóstico. Quando existir:

- nunca usa `TELEGRAM_SESSION` nem qualquer sessão MTProto da conta (a mesma
  sessão em dois processos pode ter a chave revogada pelo Telegram e derrubar
  o worker);
- nunca escreve no SQLite do worker, nem abre o arquivo;
- nunca chama o Telegram diretamente para ação operacional;
- qualquer ação é um **pedido ao worker**: o worker revalida o estado e
  adquire os locks normais (ORIGEM → IDENTIDADE → POST) antes de executar,
  pelos mesmos caminhos do pipeline;
- a IA do Brain só recomenda; quem decide é regra determinística, com lista
  fechada de ações e limites.

**Claude Code** — engenheiro. Muda código só por branch + pull request (PR) +
CI verde + aprovação humana. Não faz merge, não faz deploy, não altera
configuração de produção. Exceção única: o serviço `achador`, abaixo.
Investigar faz parte do papel e não pode ser retirado: lê o código inteiro, os
logs do worker e do achador (`railql-query`), métricas, deploys, diagnósticos,
configuração e estado dos serviços. Só não lê valor de senha, token, cookie,
sessão ou credencial.

**ChatGPT** — revisor. O dono leva a ele os PRs do Claude Code. O parecer não
é merge: quem decide é o dono.

**Achador** (em construção; decisão do dono, 24/12/2026) — serviço separado na
Railway que consulta preços pela API oficial de afiliados. O Claude Code cria
e configura este serviço, e nenhum outro. O achador:

- nunca recebe `TELEGRAM_SESSION`, `API_ID`, `API_HASH` nem cookie; recebe só
  `SHOPEE_APP_ID` e `SHOPEE_SECRET`, por referência (`${{worker.NOME}}`), sem
  ninguém ler o valor;
- nunca abre o SQLite nem o volume do worker, e não publica no Telegram;
- só roda código da `main`, que o dono aprovou no merge;
- tem teto de chamadas e para no primeiro aviso de limite, porque a chave é a
  mesma que o worker usa para gerar link;
- tem uma região, uma réplica, 0,5 vCPU, 0,5 GB, volume próprio de no máximo
  1 GB (cresce, não encolhe), no máximo 10 minutos por
  execução, agendamento de até 3 horas por dia com pelo menos 5 minutos entre
  execuções (regra da Railway) e nenhum reinício automático (os números ficam
  na trava). As 3 horas limitam cada agendamento, não o dia: a trava não soma
  trocas de agendamento nem o que o dono rodar à mão.

Ordem para pôr o achador no ar:

1. o Claude Code cria o serviço vazio, com o sim do dono — feito em 24/12/2026.
   Criar outro é recusado pela trava;
2. lê o id e a região com `describe-service` e grava os dois na trava, por PR
   (`ACHADOR_ID`, `ACHADOR_REGIAO`). Só depois do merge desse PR ele configura
   o serviço, mesmo que a cópia local da trava já deixe;
3. aplica comando, limites e variáveis, e confere com `describe-service`. Sem
   comando próprio, a Railway usaria o do `Procfile`, que é o do worker;
4. **prepara** a ligação do código (`staged`), no commit que está na `main`. Ao
   vivo ela valeria em todos os ambientes, e por isso é recusada;
5. confere com `get-staged-changes` que só o achador está pendente. **Quem
   aplica é o dono**, no painel (*Deploy*): o botão aplica tudo o que estiver
   pendente e reinicia cada serviço afetado;
6. o achador fica **preso ao commit ligado**: merge na `main` reinicia o worker,
   mas não atualiza o achador. Versão nova dele repete os passos 4 e 5. Rodar
   fora do agendamento, só o dono, no painel.

**Dono (Léo)** — aprova e faz o merge dos PRs (todo merge dispara o deploy,
§6); faz os cliques de configuração no GitHub e na Railway.

## 3. Invariantes do worker (não quebrar)

- Ordem global de locks: ORIGEM → IDENTIDADE (ordenadas) → POST (msg_id
  crescente). São `asyncio.Lock` em memória do processo (`pipeline/origem.py`,
  `pipeline/exclusao.py`) — só existem dentro do worker.
- Uma conexão SQLite por processo, serializada por mutex
  (`database_conexao.py`); acesso só via `_db()`. Em WAL, o estado é o
  diretório inteiro (`.db`, `-wal`, `-shm`).
- `_SEM_ENVIO` não é reentrante: as funções públicas de `pipeline/saida.py`
  adquirem o semáforo e as `_no_sem` não; nunca chamar uma pública de dentro
  de outra.
- `pipeline/decisao.py` é pura (sem Telegram, banco ou log). A decisão roda
  em `pipeline/publicacao.py` sob o lock do post; a execução fica nos
  aplicadores.
- `post_estado.score` descreve sempre o texto publicado.
- Fato só é registrado depois do I/O e com prova (ex.: mídia aplicada).
- Vida da oferta: `pipeline/vida_oferta.py` é a autoridade única.
- Duplicidade estrutural: `pipeline/convergencia.py` é a autoridade única;
  nunca se apaga conteúdo exclusivo.
- Vínculo de origem: invariantes I1–I7 em `pipeline/origem.py`.
- Plataformas só via `plataformas.registry`; plataforma nova é arquivo novo em
  `plataformas/`, sem tocar o núcleo.
- `config.py` é folha do grafo de imports: sem I/O no import. Handlers e
  tarefas de fundo nascem uma vez por processo (`main._preparar_processo`).
- Correção de estado preferida: reinjetar a mensagem de origem no mesmo ponto
  de entrada (`EventoRecuperado` + `processar`), como fazem
  `pipeline/sucessao.py` e `pipeline/completude.py`. Nunca criar um segundo
  caminho de escrita no canal ou no banco.

## 4. Testes

- A suíte real são os arquivos standalone `tests/test_*.py` (runner próprio
  em `tests/_harness_e5.py`). Critério: código de saída 0 em todos.
- Rodar tudo (o mesmo comando do CI): `bash scripts/testes.sh`.
- Rodar um arquivo: `python tests/test_x.py`.
- **pytest não é critério de sucesso**: o `pytest.ini` existe, mas o pytest
  não representa a suíte (os testes recebem `r` do harness, não fixture).
- Produção e CI rodam Python 3.13.
- A suíte é hermética: não usa rede externa nem variáveis de produção
  (`scripts/testes.sh` remove essas variáveis antes de rodar).
- Nunca apagar, pular, desativar ou afrouxar um teste para ficar verde.
  Teste instável se corrige na causa, com evidência.

## 5. Como mudar código

- Começar do caso real (id de post ou de mensagem, linha de log) e de um teste
  que o reproduza.
- Mudança mínima, no módulo dono da responsabilidade; sem refactor de carona.
- Os módulos do núcleo — identidade, família, decisão, publicação,
  convergência e afiliação — só mudam em frente própria, com teste de
  reprodução; nunca de carona em outra mudança.
- Commit em português explicando causa, mudança e evidência.

## 6. Git, CI e deploy — o que é barreira e o que não é

- Repositório: GitHub, `github.com/leandrotpe123-lang/bot-ofertas`, público.
- A `main` é protegida pelo ruleset `main - protecao`, sem exceção para
  ninguém: sem push direto, sem force-push, sem apagar. Merge só por PR, com o
  check `testes` verde e a branch em dia com a `main` (depois de um merge, o
  próximo PR precisa de *Update branch* e de um CI novo). *Auto-merge* do
  repositório desligado.
- **Não resolvido: o merge pelo agente.** O Claude Code usa a mesma identidade
  do dono, e o ruleset exige 0 aprovações: o GitHub aceitaria um merge pedido
  por ele. O que impede é a regra do §8 e o filtro do `.claude/settings.json`,
  que compara o texto do comando e não é barreira definitiva. A barreira forte
  é uma conta de máquina separada com aprovação obrigatória do dono
  (`docs/governanca/F0.md` §3, opção A), decisão pendente do dono.
- CI: `.github/workflows/ci.yml` — o job `testes` roda `scripts/testes.sh`
  (Python 3.13.18, o mesmo da produção: o Railpack da Railway lê o
  `.python-version`) em todo PR e em todo commit da `main`.
- Deploy: o serviço `worker` da Railway está ligado à `main` com *Wait for
  CI*. Cada merge gera um deploy depois do `testes` verde no commit da `main`.
  **Todo merge reinicia o worker**, mesmo o que só muda testes, documentação
  ou governança: juntar mudanças pequenas quando fizer sentido.
- `tests/test_ci_caminhos_deploy.py` exige que todo arquivo rastreado esteja
  em exatamente uma das listas `.caminhos` do `.gitlab-ci.yml` (produção ou
  fora dela): arquivo novo sem classificação deixa o PR vermelho. No GitHub as
  listas só classificam; não evitam o deploy.
- GitLab (`gitlab.com/Leandro02/bot-ofertas`): foi a casa do código durante a
  suspensão da conta do GitHub, até 16/12/2026. Está **parado e atrás da
  produção**. Nunca fazer merge, commit ou *Retry* lá: o job `deploy` do
  `.gitlab-ci.yml` colocaria código antigo no `worker`.
- O Claude Code age no GitHub pela conta do dono: envia branches e abre PR.
  O `.claude/settings.json` nega, nas formas usuais, merge e auto-merge (pela
  ferramenta ou por `gh api`), push na `main`, escrita no GitLab e as
  ferramentas que alteram a Railway. As poucas da Railway liberadas para o
  `achador` passam antes por `.claude/hooks/trava_railway`, que exige projeto,
  ambiente e serviço explícitos e, ao ligar o código, o commit que está na
  `main` naquele momento (`tests/test_trava_railway.py`). As duas travas são
  defesa em profundidade: valem só dentro do Claude Code, e quem edita
  `.claude/` as remove, **inclusive o próprio Claude Code**. O que está escrito
  neste arquivo é instrução, não bloqueio. Barreira de verdade é a que o
  GitHub aplica: push direto, force-push e CI vermelho.
- Deploy estrutural só depois que o dono aprova o PR.
- Arquivos de governança — `CLAUDE.md`, `.claude/`, `.gitlab-ci.yml`,
  `.github/`, `scripts/testes.sh`, `docs/governanca/` — só mudam em PR
  próprio, pedido pelo dono; nunca junto de outra mudança.

## 7. Operação

- Investigar produção é leitura: logs, deploys, métricas, configuração, estado
  dos serviços e nomes de variáveis. Está sempre liberado (§2).
- Logs: o bot escreve em stderr, então na Railway **toda** linha aparece com
  severidade `error`; o nível real está no texto (`| INFO |`, `| ERROR |`).
  Marcadores estáveis: `🧭 TL`, `🚀 [OK]`, `[EDITADO_OK]`, `[SYNC_FALHOU]`,
  `[FUSAO]`, `[ORIGEM_APAGADA]`, `[SUCESSAO]`.
- Variáveis de ambiente: consultar só os **nomes**; nunca ler, imprimir ou
  copiar valores.
- Deploy de serviço com volume tem uma janela curta sem bot (a Railway não
  sobrepõe deploys com volume); updates e exclusões nesse intervalo podem se
  perder.
- Variável alterada na Railway só vale a partir de um deploy novo, porque o
  processo lê as variáveis ao iniciar. Os *Watch Paths* do serviço ficam
  vazios: com eles, a Railway compara o código, não acha mudança e pula
  (`SKIPPED`) o deploy que só troca variável (caso real: 18/11/2026).
- Ambientes de PR da Railway devem ficar **desligados**: copiariam o worker,
  com a sessão de produção, para um segundo processo. Pelo mesmo motivo,
  nunca fazer deploy "de teste" em outro serviço ou ambiente da Railway. O
  `achador` (§2) não é cópia do worker: nasce sem a sessão do Telegram.
- Antes da primeira escrita na Railway em cada sessão, provar que a trava está
  ativa: chamar `search-docs` com a busca `TESTE-DA-TRAVA`. Tem de vir recusada
  pela trava; se responder, não escrever nada e avisar o dono. Mudança na trava
  só vale com certeza em sessão nova.
- As funções Railway `sonda-sessao-e50` e `sonda-nav-e51` não devem ser
  tocadas (decisão do dono; a limpeza é tarefa separada).

## 8. Nunca

- usar ou copiar `TELEGRAM_SESSION`, nem rodar o bot com a sessão de produção
  fora do worker;
- push na `main`, merge, auto-merge, force-push, apagar branch protegida ou
  alterar a proteção da `main`;
- alterar a Railway de produção (deploy, redeploy, rollback, variáveis,
  serviços, volumes, domínios), fora do serviço `achador` (§2);
- ler, imprimir ou registrar segredo; colocar segredo em código, commit, PR,
  issue ou log;
- postar nos canais do Telegram;
- alterar a própria governança junto de outra mudança;
- desligar, pular ou afrouxar teste;
- fazer migração ou limpeza manual no banco de produção.

## 9. Requisitos arquiteturais registrados (ainda não implementados)

### 9.1 Elegibilidade de campanha e cupom

- Cupom detectado **não é** cupom elegível para o Léo. O Brain, e qualquer
  automação, não pode assumir elegibilidade a partir do texto da fonte.
- Será necessária uma fonte de verdade para: parceria, campanha, afiliado,
  cupom, link elegível e restrições.
- Hoje nenhum código verifica elegibilidade junto aos marketplaces. A
  "elegibilidade" em `plataformas/mercadolivre` trata de o link ser
  afiliável, não de o cupom valer para o Léo.

### 9.2 Contrato de eventos do Brain

- A F1 pode usar um grampo nos logs como **ponte temporária**.
- O contrato definitivo é evento estruturado e versionado, emitido pelo
  worker; nunca parsing permanente de texto ANSI/stderr.
