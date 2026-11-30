# Distributed Wagering Processor — arquitetura

`CHALLENGE.md` é a fonte normativa e imutável dos requisitos. Este documento escolhe mecanismos técnicos concretos para cumpri-los. Se houver divergência, prevalece o desafio.

## Stack e limites

- Bun 1.x, TypeScript strict, NestJS, PostgreSQL e MikroORM; Docker Compose para execução local.
- AWS SQS via LocalStack ou MiniStack. A implementação do projeto usa MikroORM; não usar Prisma, TypeORM ou outro ORM.
- Camadas: domínio TypeScript puro; casos de uso/aplicação; adaptadores HTTP e SQS; persistência MikroORM/PostgreSQL; workers de Outbox e referências pendentes. O domínio não importa NestJS, MikroORM ou tipos monetários de persistência.
- Dinheiro é `MoneyProps { amount: string; currency: string }`, string decimal em escala fixa 2 e moeda ISO-4217. Não converter para `number`. Representação interna decimal exata (biblioteca decimal ou centavos em `bigint`); fronteira e banco sempre preservam texto/decimal exato. Todas as operações retornam novo `Money`; moeda incompatível é erro de domínio. Entradas externas negativas, notação exponencial, escala inválida, NaN/Infinity e strings vazias são rejeitadas.
- Migrations MikroORM versionadas e reversíveis; migrations são aplicadas explicitamente, nunca por schema auto-update em runtime.

## Modelo e invariantes

### Entidades e relações

- **Wallet** é Aggregate Root, identificada por UUID, `playerId`, `currency`, saldo exato, `version`, timestamps. `UNIQUE(player_id, currency)`. Version inicia em 1 e incrementa apenas com mudança de saldo.
- **WagerTransaction** registra identidade do provedor, referência externa, chave e hash de idempotência, wallet/player/round/game, tipo, valor/moeda, referência interna e externa, status, failure code, datas e resposta HTTP original. `UNIQUE(provider_id, external_transaction_id)` e `UNIQUE(idempotency_key)`; `wallet_id` referencia Wallet.
- **WalletLedgerEntry** é imutável, ligado a Wallet e WagerTransaction, direção CREDIT/DEBIT, valor positivo exato, balanceBefore/After e data. `UNIQUE(wallet_id, transaction_id)`. Não há UPDATE/DELETE: permissões do papel de aplicação e trigger de proteção no banco. Toda mudança de saldo e seu lançamento são atômicos; LOSS e rejeições não criam lançamento. Não é exigido double-entry.
- **InboxMessage** tem chave única `(consumer_name, message_id)`, payload hash, received/processed timestamps.
- **OutboxMessage** tem event id, aggregate id, tipo/versão, envelope JSON estável, tentativas, datas de disponibilidade/publicação e lease de claim.
- Chaves externas de referência são resolvidas por `(provider_id, external_transaction_id)`; FK interna é gravada após resolver referência. Transação e ledger preservam o contexto necessário para consulta e auditoria.

### Regras de domínio e estados

- Factories estáticas com construtores privados/protegidos. `rehydrate` reconstrói estado persistido sem revalidar transições históricas. `Money`, Wallet, WagerTransaction, LedgerEntry, Inbox e Outbox mantêm estado encapsulado.
- Estados: `PENDING`, `PENDING_REFERENCE`, `PROCESSED`, `REJECTED`, `FAILED`. `PROCESSED`, `REJECTED` e `FAILED` são terminais. Transições permitidas: criação→PENDING; PENDING→PROCESSED/REJECTED/FAILED/PENDING_REFERENCE; PENDING_REFERENCE→PENDING (reprocessamento) ou REJECTED/FAILED. Tentativa de sair de estado terminal é erro de programação. OPENING é interno e nunca aceito pela API ou fila.
- BET debita; saldo insuficiente gera REJECTED e nenhum ledger. WIN credita e pode referenciar BET da mesma rodada; toda referência resolvida respeita provider, player, wallet, moeda e round. LOSS registra resultado sem alterar saldo. REFUND credita e exige BET PROCESSED. ROLLBACK aplica o efeito inverso da transação referenciada, que deve ser BET, WIN ou REFUND PROCESSED. Cada referência admite no máximo um REFUND e, separadamente, um ROLLBACK; constraint parcial única `(reference_transaction_id, kind)` para essas operações.
- Refund/Rollback têm valor exatamente igual ao da referência e correspondência de provider, player, wallet, moeda e round. Uma reversão que causaria saldo negativo é REJECTED com failure code próprio. Operações sem referência exigida são rejeitadas pelo contrato/domínio; se referência externa obrigatória ainda não existe, registrar PENDING_REFERENCE.
- Tabela estável de códigos: `INSUFFICIENT_FUNDS`, `REVERSAL_INSUFFICIENT_FUNDS`, `BALANCE_LIMIT_EXCEEDED`, `REFERENCE_NOT_FOUND`, `REFERENCE_KIND_INVALID`, `REFERENCE_CONTEXT_MISMATCH`, `REFERENCE_AMOUNT_MISMATCH`, `REVERSAL_ALREADY_EXISTS`, `INVALID_OPERATION`, `WALLET_NOT_FOUND`, `PLAYER_WALLET_MISMATCH`, `CURRENCY_MISMATCH`. Payload inválido é erro HTTP e não transação financeira; códigos persistidos identificam rejeições de negócio. Um crédito que ultrapassaria `numeric(38,2)`/limite de Money é rejeitado antes da mutação, sem retry transitório e sem ledger.
- OPENING de valor zero não requer movimento; saldo inicial positivo cria OPENING PROCESSED e ledger CREDIT na mesma transação da Wallet.

## Persistência, atomicidade e concorrência

- Banco usa `numeric(38,2)` para montantes; o domínio limita o total a 38 dígitos de centavos, compatível com o banco, e MikroORM/PostgreSQL preserva decimal como string (nunca `number`). Aplicar `CHECK (balance >= 0)`, escala/moeda válida, status/tipo/direção válidos, FKs e unicidades indicadas acima. O desafio não proíbe valor zero; não aplicar uma constraint de valor de aposta estritamente positivo sem requisito adicional. Ledger valida a aritmética em valor decimal exato e overflow é rejeitado antes da persistência.
- Constraints/índices adicionais: índice para paginação do ledger `(wallet_id, entry_sequence)`, busca de transação `(provider_id, external_transaction_id)`, referências pendentes `(status, next_retry_at)`, outbox pendente `(published_at, next_attempt_at)` e Inbox PK. Idempotency key e hash são persistentes; registro por chave nunca depende de cache.
- Cada operação financeira roda numa transação SQL PostgreSQL `READ COMMITTED`, via `EntityManager.transactional()`. Trava a linha Wallet com `SELECT ... FOR UPDATE`; o lock é exclusivo daquela wallet e mantido até commit/rollback. Carrega e revalida referências e transação/idempotência sob a mesma transação. Uma única wallet por operação (exigido pelo contexto da reversão); workers e instâncias usam o mesmo mecanismo, sem lock global. O lock evita lost update e serializa o cenário 2×80 sobre 100. `CHECK balance >= 0`, unicidades e FKs são última defesa contra violações e races.
- A migration que adiciona `entry_sequence` reconstrói a ordem por continuidade de `balance_before → balance_after`, priorizando movimentos neutros na mesma posição. Ela valida saldo final contra Wallet e falha com `23514` se o histórico não admitir uma cadeia consistente ou se houver mais de um movimento não neutro possível a partir do mesmo saldo; não usa `created_at` como proxy de ordem concorrente. Históricos ambíguos requerem investigação manual, sem escolher uma ordem silenciosamente.
- Ordem: validar/canonizar entrada; iniciar SQL tx; reservar chave/idempotência sob índice único; bloquear Wallet; resolver e validar referência/reversão; decidir estado; alterar Wallet quando aplicável; inserir transação/ledger; inserir Inbox quando a entrada é SQS; inserir eventos Outbox; persistir resposta original; commit. Qualquer erro antes do commit desfaz todos os efeitos. Não chamar SQS dentro da transação.
- Corrida por mesma idempotency key é arbitrada pelo índice único: vencedor executa; concorrente lê o registro confirmado e compara hash. Hash diferente => conflito sem alteração financeira; hash igual => retorna a resposta original persistida com `idempotentReplay: true`, inclusive saldo histórico. Canonicalização JSON determinística com chaves ordenadas recursivamente e arrays em ordem; SHA-256 sobre somente campos de negócio (`providerId`, `externalTransactionId`, `playerId`, `walletId`, `roundId`, `gameId`, `kind`, `money`, `referenceExternalTransactionId` quando aplicável). Excluir header, `messageId`, timestamps e metadados de transporte. A mesma chave com mesmo hash retorna resposta previamente guardada.
- Wallet, transação, ledger, inbox e outbox são alterados conjuntamente. Reconciliation compara saldo persistido com abertura + soma assinada das entradas do ledger em aritmética decimal exata; divergência é reportada, nunca corrigida automaticamente. Também verifica cada `balanceBefore ± amount = balanceAfter` e consistência de sequência/versionamento.

## Idempotência, API e fluxos

- `POST /wagering/transactions` e consumidor SQS compartilham o mesmo caso de uso e contrato de transação. HTTP usa `Idempotency-Key` obrigatório; chave igual/hash igual reexecuta resposta original, chave igual/hash diferente responde conflito. Restrição de unicidade externa protege duplicatas de provedor mesmo com chave diferente; identidade externa repetida com conteúdo divergente também é conflito.
- Endpoints mandatórios: `POST /wallets`; `GET /wallets/:walletId`; `GET /wallets/:walletId/ledger?cursor=&limit=50`; `GET /wagering/transactions/:transactionId`; `GET /providers/:providerId/wagering/transactions/:externalTransactionId`; `POST /wagering/transactions`; `POST /wallets/:walletId/reconciliation`; `GET /health/live`; `GET /health/ready`.
- Ledger pagina por cursor opaco estável baseado em `entry_sequence` monotônico por wallet, alocado no banco e protegido por trigger; sem offset instável nem dependência da ordem de timestamp. Resposta de submissão guarda status, transactionId, balance snapshot quando definido e replay flag; replay troca somente `idempotentReplay` para true conforme contrato.
- Mapeamento HTTP: 400 payload/contrato inválido; 404 recurso inexistente em consultas; 409 wallet duplicada ou conflito idempotente/identidade externa; 422 rejeição de negócio com `failureCode`; 202 PENDING/PENDING_REFERENCE; 200 operação concluída (inclui replay); 503 falha transitória sem confirmar processamento. Aplicar consistentemente. Health público; demais endpoints sem autenticação nesta entrega.
- Carteira inicial: `POST /wallets` cria wallet e, se saldo > 0, OPENING + ledger CREDIT na mesma transação; duplicate `(playerId,currency)` => 409.

## Referência fora de ordem

- REFUND/ROLLBACK sem transação referenciada ainda persistida é gravada `PENDING_REFERENCE`, sem movimento/ledger, com próximo retry e evento `WagerTransactionPendingReference`; mensagem SQS original pode ser ACK após commit porque o estado durável e worker assumem reprocessamento.
- Worker agenda buscas em PostgreSQL por `(status,next_retry_at)`, aplica backoff exponencial com jitter: base 1s, fator 2, teto 5min; limite 12 tentativas ou TTL 1h (o primeiro atingido); números são política operacional e podem ser configurados por ambiente. Ao encontrar referência, tenta novamente o caso de uso sob lock da mesma wallet; respeita idempotência e unicidade de reversão. Esgotado o prazo/limite, transição terminal REJECTED/`REFERENCE_NOT_FOUND`, evento de rejeição. Erros de banco não contam como tentativa de negócio e são retry transitório.

## Inbox, Outbox e SQS

- SQS FIFO `wager-transactions.fifo` e DLQ `wager-transactions-dlq.fifo`; content-based deduplication é otimização, não garantia. Grupo FIFO por `walletId`; dedup id é estável por evento/request quando disponível.
- Consumidor valida envelope, calcula hash canônico e insere Inbox `(consumerName,messageId)` na mesma SQL tx do caso de uso. Duplicata já processada não repete efeitos e pode ser ACK. Se `messageId` repetido com payload hash diferente, tratar como mensagem inválida permanente e enviar para DLQ/alarme, sem mutação financeira. Inbox é marcado processed no mesmo commit.
- Após commit, ACK/delete SQS. Rejeições de negócio e PENDING_REFERENCE são resultados duráveis terminais/assíncronos e recebem ACK; falha transitória de banco/processo não confirma/delete, ajusta visibility timeout com backoff. Erro permanente deve chegar à DLQ após limite de recebimentos (5, configurável), sem repetir efeitos: gravar FAILED auditável de modo idempotente, não ACKar a mensagem e, nas redeliveries, reconhecer FAILED sem reexecutar; deixar a política redrive do SQS encaminhar à DLQ. Envelope inválido que não possa ser associado a transação segue a DLQ pelo redrive. SIGTERM para de receber, aguarda processamento até timeout; mensagens sem commit não são ACKadas e voltam por visibility timeout.
- Eventos de integração são classes tipadas com tipo/versão no tipo e `MoneyProps` no JSON. Gravar envelope serializado na Outbox na transação financeira. Eventos mínimos: Processed para qualquer transação aplicada, incluindo OPENING e LOSS; Rejected; WalletBalanceChanged somente se saldo mudou; PendingReference quando não encontrou referência. OPENING usa provider/externalTransactionId ausentes no payload.
- Publishers concorrentes reclamam lotes com `FOR UPDATE SKIP LOCKED`, persistem lease/attempt em transação curta, publicam fora de SQL tx, depois marcam published. Falha agenda backoff exponencial com jitter de até 20%; leases expiradas permitem recuperação. Morte após publish antes de marcar pode duplicar, conforme at-least-once; `eventId` estável habilita dedup do consumidor downstream. Não há publish antes do commit. Alertar/medir lag e idade da mensagem mais antiga.
- LocalStack ou MiniStack é integração real requerida nos testes; configuração local deve aceitar token via variável secreta sem guardar/expor token. Health readiness verifica PostgreSQL e SQS separadamente.

## Observabilidade e autenticação

- Logs JSON estruturados com correlationId, messageId, transactionId, walletId, providerId; não registrar payload financeiro completo, credenciais ou dados sensíveis. Failure codes e status podem ser logados.
- Métricas mínimas: transações por status; duplicatas; retries; DLQ; conflitos/esperas de lock; atraso/idade da Outbox; latência real de processamento HTTP/SQS; falhas/divergências de reconciliação. Divergência de reconciliação permanece na resposta, não corrige saldo silenciosamente e gera log estruturado e contador dedicado. Liveness mede processo; readiness consulta dependências PostgreSQL e SQS.
- Autenticação opcional não será implementada nesta entrega: não pontua e consome tempo de requisitos financeiros. Deixar extensão explícita no código (`AuthGuard` no-op ou `ProviderIdentityPort`); health aberto e fila interna confiável, mantendo validações de identidade do provedor no domínio. Se implementada futuramente, integrar IdP externo OIDC; nunca senha artesanal local.

## Matriz de rastreabilidade e evidência

| Requisito (CHALLENGE) | Decisão arquitetural | Teste/evidência exigida |
|---|---|---|
| §4 stack, migrations | Bun/Nest/strict/PG/MikroORM; migrations reversíveis; Compose LocalStack/MiniStack | instalação, typecheck/build, migration down/up e ambiente Compose |
| §5 money, schema, múltiplas instâncias | Money exato; constraints DB; sem cache, lock ou publicação prematura | typecheck/auditoria tipos; constraints; três processos Bun independentes contra PostgreSQL real |
| §6 modelagem e invariantes | factories/rehydrate; Wallet root; ledger imutável; estados terminais; unicidades | unitários de factories/transições/imutabilidade; integração constraints |
| §7 operações e referências | regras BET/WIN/LOSS/REFUND/ROLLBACK; contexto/valor; códigos estáveis; pending worker | testes unitários por operação, duplicidade de reversão, ordem inversa e TTL |
| §8 concorrência | lock PostgreSQL por wallet com `FOR UPDATE`; sem lock global | 2×80 em 100; 50 duplicatas; lock retido em wallet A enquanto wallet B conclui; três clientes MikroORM e três processos Bun concorrentes |
| §9 API/idempotência | endpoints definidos; SHA-256 canonical; replay original; conflito payload | E2E HTTP cobre endpoints, replay e cursor de ledger em duas páginas |
| §10 Inbox/SQS | Inbox único por consumidor/mensagem; ack pós commit; retry/DLQ/shutdown | MiniStack real: ACK pós commit, redelivery, falha transitória sem commit, falha permanente auditada e redrive ao DLQ após limite; subprocesso real recebe SIGTERM, drena transação em andamento e deixa a próxima mensagem na fila |
| §11 Outbox | inserção atômica, claim SKIP LOCKED, publicação pós-commit e recuperação por lease | claimers concorrentes e publicação SQS real; expiração de lease/republicação simulando crash e deduplicação FIFO exercitadas |
| §12 observabilidade | JSON logs/ids, métricas mínimas, liveness/readiness separados; divergência de reconciliação registrada | teste unitário de exportação das métricas mínimas, E2E HTTP de health/reconciliation e inspeção do fluxo de log de divergência |
| §13 testes | unit + integração real PG/SQS + concorrência/recuperação | unitários; 19 cenários de integração real, constraints, carteiras paralelas, três processos e saldo == ledger nos fluxos principais; recovery Outbox com lease expirada, sem espera pela janela FIFO de 5 minutos |
| §14 avaliação | prioridades focadas em correção, concorrência, idempotência, mensageria, testes e docs | matriz verde; registrar falhas eliminatórias e evidências/restrições no README |

## Limitações e escolhas operacionais

- Prazos e tentativas de retry, paginação máxima e tamanhos de lote são parâmetros configuráveis e precisam de ajuste conforme evidência; não mudam o contrato financeiro.
- Auth não será implementada; requisito opcional documentado e ponto de extensão explicitado.
- Integração SQS via MiniStack foi executada em container real (create/send/receive/delete, fluxo Inbox/Outbox e redrive até DLQ); LocalStack especificamente não foi executado. O teste de encerramento cria uma instância Nest em subprocesso e envia SIGTERM do sistema operacional; mensagens recebidas por long poll após o início do shutdown têm sua visibilidade devolvida sem processamento. A recuperação de Outbox usa lease expirada e uma nova instância ORM; não se aguarda cinco minutos para exceder a janela FIFO de deduplicação.
