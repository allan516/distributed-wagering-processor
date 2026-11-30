# Instruções permanentes

- Siga o desafio e os requisitos confirmados; registre ambiguidades em `ARCHITECTURE.md` antes de decidir.
- Não implemente funcionalidades, instale dependências ou altere arquivos fora do projeto sem autorização explícita.
- Stack obrigatória: Bun 1.x, TypeScript strict, NestJS, PostgreSQL, MikroORM, AWS SQS via LocalStack e Docker Compose. Não use Prisma, TypeORM ou outro ORM.
- Nunca represente dinheiro com `number`, `float` ou `double`. Preserve as invariantes financeiras e use migrations versionadas e reversíveis.
- Wallet é Aggregate Root; saldo não pode ser negativo; cada alteração de saldo deve ter lançamento imutável correspondente no ledger.
- Persistência de idempotência deve detectar payload conflitante. Inbox, movimento, ledger e Outbox devem ser gravados na mesma transação SQL.
- Serialização concorrente é por carteira; publicar eventos somente após commit. Considere múltiplas instâncias e entrega at-least-once.
- Refund e Rollback devem seguir as referências e regras confirmadas no desafio. A consistência saldo-ledger deve poder ser verificada.
- Mantenha mudanças focadas, documente decisões e não crie arquivos além dos necessários. Execute verificações relevantes à tarefa e informe o que foi verificado.

