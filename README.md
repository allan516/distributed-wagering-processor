# Distributed Wagering Processor

Serviço NestJS/TypeScript executado com Bun para processamento financeiro distribuído. Os requisitos completos e imutáveis estão em [CHALLENGE.md](./CHALLENGE.md); decisões técnicas e rastreabilidade ficam em [ARCHITECTURE.md](./ARCHITECTURE.md).

## Requisitos locais

- Bun 1.x
- Docker Desktop com Docker Compose v2

O Compose sobe PostgreSQL e MiniStack. O desafio permite MiniStack como alternativa ao LocalStack; o endpoint SQS compatível com AWS SDK é `http://localhost:4566`. MiniStack não requer token. `LOCALSTACK_AUTH_TOKEN` fica disponível para operadores que alterem a imagem e usem LocalStack; nunca invente nem versione tokens.

## Preparar e iniciar

```bash
cp .env.example .env
bun install --frozen-lockfile
docker compose up -d --wait
bun run migration:up
bun run start:dev
```

A API usa `APP_PORT` (padrão `3000`). O consumer SQS, publisher Outbox e worker de referências pendentes iniciam junto com o serviço; se SQS estiver temporariamente indisponível, a API sobe e os workers tentam reconectar.

Para observar e parar o ambiente:

```bash
docker compose ps
docker compose logs -f postgres localstack
docker compose down
```

`docker compose down` preserva o volume PostgreSQL. `docker compose down -v` também apaga os dados locais.

## Health checks

- `GET /health/live`: processo responde.
- `GET /health/ready`: testa PostgreSQL com `SELECT 1` e SQS com AWS SDK `ListQueues`; responde 503 se alguma dependência estiver indisponível.

Health endpoints são públicos, conforme o desafio. Autenticação opcional não foi implementada; a decisão e o ponto de extensão estão em `ARCHITECTURE.md` e `src/security/`.

## API obrigatória

- `POST /wallets`
- `GET /wallets/:walletId`
- `GET /wallets/:walletId/ledger?cursor=...&limit=50`
- `GET /wagering/transactions/:transactionId`
- `GET /providers/:providerId/wagering/transactions/:externalTransactionId`
- `POST /wagering/transactions` com header `Idempotency-Key`
- `POST /wallets/:walletId/reconciliation`

Montantes usam strings decimais exatas com duas casas e moeda ISO-4217. Respostas são snapshots persistidos para idempotência; conflitos da mesma chave com payload diferente respondem 409. Consulte o desafio para contratos completos e regras.

## Build e testes

```bash
bun run typecheck
bun run build
bun test
bun run test:unit
```

Os testes de integração exigem PostgreSQL e MiniStack reais em containers. Não substituem essas dependências por mocks:

```bash
docker compose up -d --wait
bun run test:integration
```

O conjunto de integração aplica migrations e valida concorrência, idempotência, reversões, Inbox/Outbox e entrega SQS. Execute-o contra uma base local descartável ou preserve o identificador único de dados de teste; a suíte deixa seus registros de auditoria no banco.

## Migrations

As migrations MikroORM versionadas e reversíveis ficam em `src/infrastructure/database/migrations`.

```bash
bun run migration:up
bun run migration:down
```

Aplicações não usam `schema:update` em runtime. O schema aplica constraints de não negatividade, unicidade, referências, aritmética do ledger e imutabilidade.

## Mensageria local

Filas de entrada e DLQ são `wager-transactions.fifo` e `wager-transactions-dlq.fifo`. O processo cria/verifica essas filas e configura redrive após cinco recebimentos. Eventos Outbox são publicados em `wager-events.fifo`. `SQS_ENDPOINT`, região e credenciais locais podem ser definidos no `.env`; os valores `test` não são credenciais AWS.

O processamento usa Inbox e Outbox no PostgreSQL. Mensagens SQS são removidas apenas após commit; eventos são enviados somente depois do commit. Consulte `ARCHITECTURE.md` para políticas de retry, recuperação e limitações conhecidas.
# distributed-wagering-processor
