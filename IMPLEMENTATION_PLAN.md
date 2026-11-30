# Plano executável — Distributed Wagering Processor

`CHALLENGE.md` é a fonte imutável. Uma tarefa só fica concluída quando há evidência executada; limites de validação permanecem explícitos.

## Sequência, dependências e status

| ID | Status | Tarefa e dependências | Critério objetivo de conclusão | Verificações / evidências atuais |
|---|---|---|---|---|
| T00 | Concluída | Consolidar arquitetura e rastreabilidade | Decisões implementáveis, regras e matriz no `ARCHITECTURE.md`; `CHALLENGE.md` intacto | Revisão documental contra o desafio; fonte primária não foi alterada |
| T01 | Concluída | Bootstrap Bun/Nest/strict/MikroORM/Compose | Stack obrigatória, execução local e configuração sem segredos | `bun install --frozen-lockfile`, typecheck, build e `docker compose config -q` passaram |
| T02 | Concluída | Domínio puro: Money, Wallet, WagerTransaction, Ledger e eventos (T01) | Precisão exata, invariantes e transições do desafio | Unitários; centavos `bigint`, strings decimais na fronteira, regras/códigos de referência |
| T03 | Concluída | Schema e migrations reversíveis (T02) | Constraints, FKs, índices, triggers e up/down/up real | PostgreSQL real reverteu/reaplicou 02000 com histórico; backfill e constraints verificados |
| T04 | Concluída | Transações e concorrência por Wallet (T03) | Wallet `FOR UPDATE`; wager, saldo, ledger, Inbox/Outbox e resposta atômicos | PG real: 2×80 contra100, lock mantido numa carteira enquanto outra conclui, três clientes ORM, três processos Bun, falha injetada sem efeito financeiro |
| T05 | Concluída | Idempotência e replay original (T03–T04) | SHA-256 canônico persistente; replay original; conflito por payload | PG real: 50 chamadas simultâneas, snapshot replay, payload divergente 409 |
| T06 | Concluída | API REST e validação (T04–T05) | Endpoints obrigatórios, OPENING atômico, paginação e reconciliação | E2E Nest+PG: abertura, wager/replay, consultas, cursor de duas páginas, reconciliation, health e metrics |
| T07 | Concluída | Outbox e publisher multi-instância (T03–T04) | `SKIP LOCKED`, publish pós-commit, lease/recovery at-least-once | PostgreSQL/MiniStack: claimers sem sobreposição, publish real, lease expirado/reclaim e dedup FIFO |
| T08 | Concluída | Inbox, consumidor SQS, retry, DLQ e shutdown (T03–T05, T07) | Commit antes do ACK, retry transitório, DLQ após limite, shutdown seguro | MiniStack real: ACK, redelivery deduplicada, falha transitória e retry, FAILED auditável, redrive DLQ; teste OS SIGTERM em subprocesso drena operação em curso e deixa mensagem seguinte na fila |
| T09 | Concluída | PENDING_REFERENCE e worker (T04, T07–T08) | Backoff/TTL, resolução ou rejeição terminal, claims multi-instância | PG real resolveu Refund após BET; workers concorrentes não duplicam claim; TTL termina REJECTED/REFERENCE_NOT_FOUND |
| T10 | Concluída | Observabilidade, health e autenticação opcional (T06–T09) | Logs sem payload/segredo, métricas, health e decisão Auth | E2E health/metrics 200 com dependências reais; auth opcional omitida e `ProviderIdentityPort` disponível |
| T11 | Concluída | Matriz de testes e recuperação (T04–T10) | Operações, contextos, concorrência, falhas e recuperação com infraestrutura real | 19 testes de integração / 119 assertions; carteiras distintas em paralelo, três processos, constraints, redrive, retry, referências, Outbox lease, SIGTERM e cursor |
| T12 | Concluída | Documentação operacional e avaliação (T01–T11) | README executável, arquitetura, rastreabilidade e revisão §14 | Documentos e comandos exercitados no ambiente de trabalho; não foi criado checkout descartável para preservar o DB local |

## Evidência de execução

- Ambiente: Bun 1.4.5; Docker Compose PostgreSQL 17 e MiniStack, ambos observados `healthy`. MiniStack é alternativa permitida em `CHALLENGE.md`; LocalStack não foi usado e nenhum token fictício foi criado.
- Instalação: `bun install --frozen-lockfile` passou (173 pacotes, lockfile sem alteração).
- `bun run test:integration`: 19 testes, 0 falhas, 119 assertions, PostgreSQL e MiniStack reais. Cobriu idempotência concorrente, overflow, saldo, reversões, contextos, referência pendente/TTL, execução independente entre wallets, três ORM, três processos Bun, constraints, Inbox/ACK/redelivery/retry/DLQ, Outbox/recovery, SIGTERM real e API HTTP.
- Migrations MikroORM: `down` e `up` reais reverteram/reaplicaram 02000 em banco com histórico. O backfill atual percorre trilha Euleriana entre saldos antes/depois e falhou sem gravar versão durante a iteração greedy que detectou ambiguidade; a implementação corrigida foi então aplicada com sucesso ao mesmo histórico.
- Na revisão final: `bun install --frozen-lockfile`, `bun run typecheck`, `bun run build`, `bun run test:unit`, `bun test`, `bun test src/observability` e `docker compose config -q` passaram. Unitários de `test:unit`: 32 pass / 62 assertions; suíte padrão: 33 pass / 21 testes de integração pulados intencionalmente sem `RUN_INTEGRATION=1` / 0 fail / 69 assertions.
- Health e API foram exercitados por Nest E2E com PostgreSQL/SQS disponíveis. Testes de integração nunca substituem PostgreSQL ou SQS por mocks.
- O primeiro teste Outbox falhou porque seu lote não alcançava backlog persistido; o lote do cenário foi aumentado e execuções subsequentes passaram. Houve uma tentativa sem acesso ao socket Docker, antes de iniciar testes; containers foram confirmados saudáveis e as execuções seguintes ocorreram com autorização de integração.

## Cobertura da avaliação §14

| Área | Pontos | Evidência observada | Limite conhecido |
|---|---:|---|---|
| Correção financeira | 20 | Money exato, invariantes, reversões, reconciliação, overflow e constraints no PG real | Nenhum defeito financeiro conhecido nesta revisão |
| Concorrência | 20 | 50 duplicatas, hot wallet, bloqueio independente de wallets e três processos Bun reais | Sem teste prolongado de carga |
| Idempotência | 15 | Hash persistente, replay original, conflito de payload e Inbox dedup | Dados de auditoria de integração ficam no DB local |
| Mensageria e falhas | 15 | Inbox/Outbox, retry, DLQ real, lease recovery e SIGTERM OS literal com transação em andamento | Não foi aguardada a janela FIFO de 5 minutos |
| Modelagem e arquitetura | 10 | Wallet root, domínio, boundaries, ports e constraints | SQL parametrizado via MikroORM em vez de entidades ORM completas |
| Testes | 10 | Unitários e integração real, concorrência e recuperação | Sem carga opcional |
| Observabilidade | 5 | Logs estruturados, métricas, health e reconciliação | Métricas in-process, sem backend de scraping configurado |
| Documentação | 5 | README de setup, arquitetura, plano, rastreabilidade e limitações | Nota oficial pertence ao avaliador |

Esta matriz demonstra evidência por critério, não garante nota oficial. Os únicos limites conhecidos são cenários literais de teste acima e a escolha MiniStack em vez de executar LocalStack.

## Limitações operacionais registradas

- PostgreSQL e MiniStack foram validados; LocalStack não foi executado. `LOCALSTACK_AUTH_TOKEN` permaneceu vazio.
- O encerramento foi testado com SIGTERM do sistema operacional em subprocesso; o processamento em andamento concluiu e a mensagem seguinte permaneceu visível na fila. A recuperação Outbox foi testada por lease expirada e instância ORM nova; não se esperaram cinco minutos para atravessar a janela SQS FIFO.
- README e comandos foram exercitados no workspace existente; não houve checkout/DB descartável porque o banco local contém dados de validação.
