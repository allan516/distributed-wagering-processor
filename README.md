# Distributed Wagering Processor

Serviço de processamento financeiro distribuído desenvolvido com **NestJS, TypeScript e Bun**, utilizando PostgreSQL para persistência e SQS para processamento assíncrono.

O projeto implementa operações de carteira, apostas, liquidações e reversões, com foco em consistência financeira, idempotência e tolerância a falhas.

- [CHALLENGE.md](./CHALLENGE.md): especificação completa do desafio.
- [ARCHITECTURE.md](./ARCHITECTURE.md): decisões técnicas, modelo de domínio e rastreabilidade dos requisitos.

## Requisitos

- Bun 1.x
- Docker com Docker Compose v2

O ambiente local utiliza PostgreSQL e MiniStack para simular a integração com AWS SQS. O MiniStack é uma alternativa permitida pelo desafio e disponibiliza um endpoint compatível com AWS SDK em `http://localhost:4566`.

Não são necessárias credenciais reais da AWS para executar o ambiente local.

## Configuração e execução

Clone o repositório e execute os comandos na raiz do projeto:

```bash
cp .env.example .env
bun install --frozen-lockfile
docker compose up -d --wait
bun run migration:up
bun run start:dev
```

A API utiliza a variável `APP_PORT`, com valor padrão `3000`.

O consumer SQS, o publisher da Outbox e o worker de referências pendentes são iniciados junto com a aplicação. Caso o serviço SQS esteja temporariamente indisponível, os workers tentam restabelecer a conexão.

### Gerenciamento do ambiente

```bash
# Consultar os serviços
docker compose ps

# Acompanhar os logs
docker compose logs -f postgres minstack

# Parar os serviços
docker compose down
```

O comando `docker compose down` preserva os dados do PostgreSQL. Para remover também os volumes e os dados locais:

```bash
docker compose down -v
```

## Health checks

| Endpoint | Descrição |
|---|---|
| `GET /health/live` | Verifica se o processo está ativo. |
| `GET /health/ready` | Verifica a disponibilidade do PostgreSQL e do SQS. |

O readiness executa `SELECT 1` no PostgreSQL e consulta as filas via AWS SDK. Retorna HTTP 503 quando alguma dependência necessária está indisponível.

Os endpoints de health são públicos. A autenticação opcional prevista no desafio não foi implementada nesta versão.

## API

| Método | Endpoint | Descrição |
|---|---|---|
| POST | `/wallets` | Cria uma carteira. |
| GET | `/wallets/:walletId` | Consulta uma carteira. |
| GET | `/wallets/:walletId/ledger?cursor=&limit=50` | Consulta o histórico financeiro. |
| GET | `/wagering/transactions/:transactionId` | Consulta uma transação. |
| GET | `/providers/:providerId/wagering/transactions/:externalTransactionId` | Consulta uma transação pela referência externa. |
| POST | `/wagering/transactions` | Processa uma operação financeira. |
| POST | `/wallets/:walletId/reconciliation` | Reconcilia o saldo com o Ledger. |

O endpoint de processamento exige o header `Idempotency-Key`.

Os valores monetários são representados por strings decimais com duas casas, acompanhadas de uma moeda ISO-4217. A idempotência utiliza payloads canonizados e persistidos no PostgreSQL. Reutilizar uma chave com conteúdo diferente resulta em HTTP 409.

## Build e testes

Para executar as verificações:

```bash
bun run typecheck
bun run build
bun test
bun run test:unit
```

Os testes de integração utilizam PostgreSQL e MiniStack reais, executados em containers:

```bash
docker compose up -d --wait
bun run test:integration
```

A suíte verifica, entre outros cenários:

- Concorrência e integridade dos saldos.
- Idempotência e operações duplicadas.
- BET, WIN, LOSS, REFUND e ROLLBACK.
- Referências pendentes e reprocessamento.
- Inbox, Outbox e processamento de mensagens SQS.
- Redelivery, retries e encaminhamento para DLQ.
- Recuperação de workers e múltiplas instâncias.

Os testes de integração deixam registros de auditoria no banco utilizado. Recomenda-se executá-los em uma base local dedicada.

## Migrations

As migrations do MikroORM estão em:

`src/infrastructure/database/migrations/`

Para aplicar ou reverter migrations:

```bash
bun run migration:up
bun run migration:down
```

As alterações de schema são controladas por migrations versionadas. A aplicação não executa atualização automática do schema em runtime.

O banco utiliza constraints para proteger as invariantes financeiras, incluindo saldo não negativo, unicidade das operações, integridade das referências e imutabilidade do Ledger.

## Mensageria

O ambiente utiliza as seguintes filas:

- `wager-transactions.fifo`: entrada de operações.
- `wager-transactions-dlq.fifo`: mensagens encaminhadas após falhas e tentativas excedidas.
- `wager-events.fifo`: publicação dos eventos de integração pela Outbox.

As filas de entrada e DLQ utilizam redrive após cinco recebimentos.

O processamento combina Inbox e Outbox persistentes no PostgreSQL:

- A mensagem SQS só é removida após o commit da transação SQL.
- Os eventos são publicados somente após o commit.
- A recuperação de mensagens e publicações utiliza persistência e mecanismos de retry.

A configuração local permite ajustar endpoint SQS, região e credenciais de desenvolvimento por meio de variáveis de ambiente. Os valores de teste não representam credenciais reais da AWS.
