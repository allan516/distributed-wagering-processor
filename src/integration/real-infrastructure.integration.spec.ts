import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:net';
import { MikroORM } from '@mikro-orm/postgresql';
import { NestFactory } from '@nestjs/core';
import {
  ChangeMessageVisibilityCommand, DeleteMessageCommand, DeleteQueueCommand, GetQueueAttributesCommand, GetQueueUrlCommand,
  ReceiveMessageCommand, SendMessageCommand, SQSClient,
} from '@aws-sdk/client-sqs';
import { createMikroOrmConfig } from '../../mikro-orm.config';
import { WagerTransactionKind, WagerTransactionStatus } from '../domain/wagering/wager-transaction';
import { MikroOrmInboxProcessingAdapter } from '../infrastructure/inbox/mikro-orm-inbox-processing.adapter';
import { SqsInboxConsumer, ensureEventsQueue, ensureWagerTransactionQueues } from '../infrastructure/messaging/sqs-consumer';
import { MikroOrmOutboxRepository } from '../infrastructure/outbox/mikro-orm-outbox-repository';
import { SqsOutboxPublisher } from '../infrastructure/outbox/sqs-outbox-publisher';
import { WageringService } from '../application/wagering/wagering.service';
import { AppModule } from '../app.module';

const realInfrastructure = process.env.RUN_INTEGRATION === '1' ? describe : describe.skip;

realInfrastructure('PostgreSQL and MiniStack integration (real containers)', () => {
  let orm: MikroORM;
  let service: WageringService;
  let inbox: MikroOrmInboxProcessingAdapter;
  let outbox: MikroOrmOutboxRepository;
  let sqs: SQSClient;

  beforeAll(async () => {
    process.env.SQS_ENDPOINT ??= 'http://127.0.0.1:4566';
    process.env.AWS_REGION ??= 'us-east-1';
    process.env.AWS_ACCESS_KEY_ID ??= 'test';
    process.env.AWS_SECRET_ACCESS_KEY ??= 'test';
    orm = await MikroORM.init(createMikroOrmConfig());
    await orm.migrator.up();
    service = new WageringService(orm);
    inbox = new MikroOrmInboxProcessingAdapter(orm, service);
    outbox = new MikroOrmOutboxRepository(orm);
    sqs = new SQSClient({
      region: process.env.AWS_REGION, endpoint: process.env.SQS_ENDPOINT,
      credentials: { accessKeyId: process.env.AWS_ACCESS_KEY_ID, secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY },
    });
    await Promise.all([ensureWagerTransactionQueues(sqs), ensureEventsQueue(sqs)]);
  });

  afterAll(async () => {
    sqs?.destroy();
    await orm?.close(true);
  });

  test('50 duplicate submissions produce one debit and replay the original response', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '100.00', currency: 'BRL' });
    const payload = wager(wallet.id, wallet.playerId, 'same-message', '5.00');
    const responses = await Promise.all(Array.from({ length: 50 }, () => service.submit(payload, integrationKey(wallet.id, 'same-message'))));
    expect(responses.filter((item) => !item.body.idempotentReplay)).toHaveLength(1);
    expect(responses.filter((item) => item.body.status === WagerTransactionStatus.Processed)).toHaveLength(50);
    expect((await service.getWallet(wallet.id)).balance.amount).toBe('95.00');
    const processedEvents = await sql<Array<{ count: string }>>(orm,
      `select count(*)::text as count from outbox_messages where aggregate_id = ? and event_type = 'WagerTransactionProcessed'`,
      [wallet.id]);
    expect(processedEvents[0]?.count).toBe('2');
    const ledger = await sql<Array<{ count: string }>>(orm, 'select count(*)::text as count from wallet_ledger_entries where transaction_id = ?', [responses[0]?.body.transactionId]);
    expect(ledger[0]?.count).toBe('1');
    const replay = await service.submit(payload, integrationKey(wallet.id, 'same-message'));
    expect(replay.body.idempotentReplay).toBe(true);
    expect(replay.body.balance.amount).toBe('95.00');
    await expect(service.submit({ ...payload, money: { amount: '6.00', currency: 'BRL' } }, integrationKey(wallet.id, 'same-message')))
      .rejects.toMatchObject({ status: 409 });
  }, 30_000);

  test('two 80.00 bets competing for 100.00 serialize at the Wallet row', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '100.00', currency: 'BRL' });
    const first = service.submit(wager(wallet.id, wallet.playerId, 'race-a', '80.00'), integrationKey(wallet.id, 'race-a'));
    const second = service.submit(wager(wallet.id, wallet.playerId, 'race-b', '80.00'), integrationKey(wallet.id, 'race-b'));
    const results = await Promise.all([first, second]);
    expect(results.map((item) => item.body.status).sort()).toEqual([
      WagerTransactionStatus.Processed, WagerTransactionStatus.Rejected,
    ].sort());
    expect((await service.getWallet(wallet.id)).balance.amount).toBe('20.00');
    const ledger = await sql<Array<{ count: string }>>(orm,
      `select count(*)::text as count from wallet_ledger_entries l
       join wager_transactions t on t.id = l.transaction_id where t.wallet_id = ? and t.kind = 'BET'`, [wallet.id]);
    expect(ledger[0]?.count).toBe('1');
    expect((await service.reconcile(wallet.id)).consistent).toBe(true);
  }, 30_000);

  test('distinct wallets proceed independently while another wallet row is locked', async () => {
    const first = await service.createWallet(`integration-${randomUUID()}`, { amount: '10.00', currency: 'BRL' });
    const second = await service.createWallet(`integration-${randomUUID()}`, { amount: '10.00', currency: 'BRL' });
    const independentOrm = await MikroORM.init(createMikroOrmConfig());
    let releaseLock!: () => void;
    let announceLock!: () => void;
    const lockReady = new Promise<void>((resolve) => { announceLock = resolve; });
    const holdLock = new Promise<void>((resolve) => { releaseLock = resolve; });
    const lockTask = orm.em.transactional(async (em) => {
      await em.getConnection().execute(
        'select id from wallets where id = ? for update', [first.id], 'all', em.getTransactionContext(),
      );
      announceLock();
      await holdLock;
    });
    try {
      await lockReady;
      const independentService = new WageringService(independentOrm);
      const unrelatedWalletWork = independentService.submit(
        wager(second.id, second.playerId, 'parallel-wallet', '3.00'),
        integrationKey(second.id, 'parallel-wallet'),
      );
      const result = await Promise.race([
        unrelatedWalletWork,
        delay(3_000).then(() => { throw new Error('Work on another wallet waited on a global lock'); }),
      ]);
      expect(result.body.status).toBe(WagerTransactionStatus.Processed);
      expect((await independentService.getWallet(second.id)).balance.amount).toBe('7.00');
      expect((await service.getWallet(first.id)).balance.amount).toBe('10.00');
      expect((await independentService.reconcile(second.id)).consistent).toBe(true);
    } finally {
      releaseLock();
      await lockTask;
      await independentOrm.close(true);
    }
  }, 30_000);

  test('a credit beyond supported precision is a durable business rejection', async () => {
    const maximum = `${'9'.repeat(36)}.99`;
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: maximum, currency: 'BRL' });
    const result = await service.submit(
      { ...wager(wallet.id, wallet.playerId, 'overflow-win', '0.01'), kind: WagerTransactionKind.Win },
      integrationKey(wallet.id, 'overflow-win'),
    );
    expect(result.body.status).toBe(WagerTransactionStatus.Rejected);
    expect(result.body.failureCode).toBe('BALANCE_LIMIT_EXCEEDED');
    expect(result.body.balance.amount).toBe(maximum);
    expect((await service.getWallet(wallet.id)).balance.amount).toBe(maximum);
    expect((await service.reconcile(wallet.id)).consistent).toBe(true);
    const entries = await sql<Array<{ count: string }>>(orm,
      `select count(*)::text as count from wallet_ledger_entries where transaction_id = ?`, [result.body.transactionId]);
    expect(entries[0]?.count).toBe('0');
  }, 30_000);

  test('PostgreSQL constraints reject negative balances and ledger mutation', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '1.00', currency: 'BRL' });
    await expect(sql(orm,
      'update wallets set balance = ?, version = version + 1 where id = ?', ['-1.00', wallet.id],
    )).rejects.toThrow();
    await expect(sql(orm,
      `update wallet_ledger_entries set amount = '0.50' where wallet_id = ?`, [wallet.id],
    )).rejects.toThrow();
    expect((await service.getWallet(wallet.id)).balance.amount).toBe('1.00');
    expect((await service.reconcile(wallet.id)).consistent).toBe(true);
  }, 30_000);

  test('Refund and Rollback require processed references and each reversal kind is unique', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '100.00', currency: 'BRL' });
    const context = { roundId: 'reversal-round', gameId: 'integration-game' };
    const bet = await service.submit(wager(wallet.id, wallet.playerId, 'reversal-bet', '20.00', context), integrationKey(wallet.id, 'reversal-bet'));
    expect(bet.body.status).toBe(WagerTransactionStatus.Processed);
    const refundPayload = {
      ...wager(wallet.id, wallet.playerId, 'refund-one', '20.00', context),
      kind: WagerTransactionKind.Refund,
      referenceExternalTransactionId: 'reversal-bet',
    };
    const refund = await service.submit(refundPayload, integrationKey(wallet.id, 'refund-one'));
    expect(refund.body.status).toBe(WagerTransactionStatus.Processed);
    expect(refund.body.balance.amount).toBe('100.00');
    const duplicateRefund = await service.submit({ ...refundPayload, externalTransactionId: 'refund-two' }, integrationKey(wallet.id, 'refund-two'));
    expect(duplicateRefund.body.failureCode).toBe('REVERSAL_ALREADY_EXISTS');

    const rollbackPayload = {
      ...wager(wallet.id, wallet.playerId, 'rollback-refund-one', '20.00', context),
      kind: WagerTransactionKind.Rollback,
      referenceExternalTransactionId: 'refund-one',
    };
    const rollback = await service.submit(rollbackPayload, integrationKey(wallet.id, 'rollback-refund-one'));
    expect(rollback.body.status).toBe(WagerTransactionStatus.Processed);
    expect(rollback.body.balance.amount).toBe('80.00');
    const duplicateRollback = await service.submit({ ...rollbackPayload, externalTransactionId: 'rollback-refund-two' }, integrationKey(wallet.id, 'rollback-refund-two'));
    expect(duplicateRollback.body.failureCode).toBe('REVERSAL_ALREADY_EXISTS');
    expect((await service.reconcile(wallet.id)).consistent).toBe(true);
  }, 30_000);

  test('PENDING_REFERENCE resolves through the durable worker after its BET commits', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '5.00', currency: 'BRL' });
    const context = { roundId: 'late-reference-round', gameId: 'integration-game' };
    const refundPayload = {
      ...wager(wallet.id, wallet.playerId, 'late-refund', '5.00', context),
      kind: WagerTransactionKind.Refund,
      referenceExternalTransactionId: 'late-bet',
    };
    const pending = await service.submit(refundPayload, integrationKey(wallet.id, 'late-refund'));
    expect(pending.body.status).toBe(WagerTransactionStatus.PendingReference);
    expect((await service.getWallet(wallet.id)).balance.amount).toBe('5.00');
    const bet = await service.submit(wager(wallet.id, wallet.playerId, 'late-bet', '5.00', context), integrationKey(wallet.id, 'late-bet'));
    expect(bet.body.status).toBe(WagerTransactionStatus.Processed);
    const handled = await service.retryDuePendingReferences(50, new Date(Date.now() + 10_000));
    expect(handled).toBeGreaterThan(0);
    const resolved = await service.getProviderTransaction(`integration-${wallet.id}`, 'late-refund');
    expect(resolved.status).toBe(WagerTransactionStatus.Processed);
    expect((await service.getWallet(wallet.id)).balance.amount).toBe('5.00');
    expect((await service.reconcile(wallet.id)).consistent).toBe(true);
  }, 30_000);

  test('pending references expire to REJECTED and concurrent workers claim each row once', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '10.00', currency: 'BRL' });
    const payload = {
      ...wager(wallet.id, wallet.playerId, 'expired-refund', '2.00'),
      kind: WagerTransactionKind.Refund,
      referenceExternalTransactionId: 'never-arrives',
    };
    const pending = await service.submit(payload, integrationKey(wallet.id, 'expired-refund'));
    expect(pending.body.status).toBe(WagerTransactionStatus.PendingReference);
    const anotherOrm = await MikroORM.init(createMikroOrmConfig());
    try {
      const anotherInstance = new WageringService(anotherOrm);
      const retryAt = new Date(Date.now() + 10_000);
      const claims = await Promise.all([
        service.retryDuePendingReferences(10, retryAt), anotherInstance.retryDuePendingReferences(10, retryAt),
      ]);
      expect(claims.reduce((total, item) => total + item, 0)).toBe(1);
      const retried = await service.getProviderTransaction(payload.providerId, payload.externalTransactionId);
      expect(retried.status).toBe(WagerTransactionStatus.PendingReference);
      const expiredAt = new Date(retryAt.getTime() + 60 * 60 * 1_000 + 5_000);
      expect(await service.retryDuePendingReferences(10, expiredAt)).toBe(1);
      const expired = await service.getProviderTransaction(payload.providerId, payload.externalTransactionId);
      expect(expired.status).toBe(WagerTransactionStatus.Rejected);
      expect(expired.failureCode).toBe('REFERENCE_NOT_FOUND');
      expect((await service.getWallet(wallet.id)).balance.amount).toBe('10.00');
      expect((await service.reconcile(wallet.id)).consistent).toBe(true);
    } finally {
      await anotherOrm.close(true);
    }
  }, 30_000);

  test('ROLLBACK reverses a BET and WIN with their original direction and amount', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '20.00', currency: 'BRL' });
    const context = { roundId: 'rollback-kinds-round', gameId: 'integration-game' };
    const bet = await service.submit(wager(wallet.id, wallet.playerId, 'rollback-bet', '10.00', context), integrationKey(wallet.id, 'rollback-bet'));
    expect(bet.body.balance.amount).toBe('10.00');
    const winPayload = {
      ...wager(wallet.id, wallet.playerId, 'rollback-win', '5.00', context),
      kind: WagerTransactionKind.Win,
      referenceExternalTransactionId: 'rollback-bet',
    };
    const win = await service.submit(winPayload, integrationKey(wallet.id, 'rollback-win'));
    expect(win.body.status).toBe(WagerTransactionStatus.Processed);
    expect(win.body.balance.amount).toBe('15.00');
    const rollbackBet = await service.submit({
      ...wager(wallet.id, wallet.playerId, 'rollback-bet-reversal', '10.00', context),
      kind: WagerTransactionKind.Rollback,
      referenceExternalTransactionId: 'rollback-bet',
    }, integrationKey(wallet.id, 'rollback-bet-reversal'));
    expect(rollbackBet.body.balance.amount).toBe('25.00');
    const rollbackWin = await service.submit({
      ...wager(wallet.id, wallet.playerId, 'rollback-win-reversal', '5.00', context),
      kind: WagerTransactionKind.Rollback,
      referenceExternalTransactionId: 'rollback-win',
    }, integrationKey(wallet.id, 'rollback-win-reversal'));
    expect(rollbackWin.body.balance.amount).toBe('20.00');
    expect((await service.reconcile(wallet.id)).consistent).toBe(true);
  }, 30_000);

  test('three independent MikroORM instances serialize simultaneous work for one wallet', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '100.00', currency: 'BRL' });
    const instances = await Promise.all([
      MikroORM.init(createMikroOrmConfig()), MikroORM.init(createMikroOrmConfig()), MikroORM.init(createMikroOrmConfig()),
    ]);
    try {
      const results = await Promise.all(instances.map((instance, index) =>
        new WageringService(instance).submit(
          wager(wallet.id, wallet.playerId, `multi-instance-${index}`, '40.00'), integrationKey(wallet.id, `multi-instance-${index}`),
        )));
      expect(results.filter((item) => item.body.status === WagerTransactionStatus.Processed)).toHaveLength(2);
      expect(results.filter((item) => item.body.status === WagerTransactionStatus.Rejected)).toHaveLength(1);
      expect((await service.getWallet(wallet.id)).balance.amount).toBe('20.00');
      expect((await service.reconcile(wallet.id)).consistent).toBe(true);
    } finally {
      await Promise.all(instances.map((instance) => instance.close(true)));
    }
  }, 30_000);

  test('real SQS delivery commits Inbox, transaction, ledger and Outbox before ACK', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '10.00', currency: 'BRL' });
    const messageId = randomUUID();
    const payload = wager(wallet.id, wallet.playerId, messageId, '3.00');
    const body = JSON.stringify({
      messageId, type: 'WagerTransactionRequested', occurredAt: new Date().toISOString(),
      data: { ...payload, idempotencyKey: integrationKey(wallet.id, messageId) },
    });
    const queueUrl = await ensureWagerTransactionQueues(sqs);
    const consumer = new SqsInboxConsumer(sqs, inbox, {
      queueUrl, waitTimeSeconds: 1, visibilityTimeoutSeconds: 3, retryBaseSeconds: 1, retryMaxSeconds: 2,
    });
    void consumer.start();
    const sent = await sqs.send(new SendMessageCommand({
      QueueUrl: queueUrl, MessageBody: body, MessageGroupId: wallet.id, MessageDeduplicationId: randomUUID(),
    }));
    expect(sent.MessageId).toBeDefined();
    await waitUntil(async () => {
      const rows = await sql<Array<{ processed_at: Date | null }>>(orm,
        'select processed_at from inbox_messages where consumer_name = ? and message_id = ?',
        ['wager-transaction-consumer', messageId]);
      return Boolean(rows[0]?.processed_at);
    });
    await consumer.stop();
    expect((await service.getWallet(wallet.id)).balance.amount).toBe('7.00');
    const inboxRows = await sql<Array<{ count: string }>>(orm,
      'select count(*)::text as count from inbox_messages where message_id = ?', [messageId]);
    expect(inboxRows[0]?.count).toBe('1');
    const duplicate = await inbox.process({ consumerName: 'wager-transaction-consumer', messageId, body, receivedCount: 2, receiptHandle: 'not-used-by-adapter' });
    expect(duplicate.disposition).toBe('ack');
    expect((await service.reconcile(wallet.id)).consistent).toBe(true);
  }, 30_000);

  test('three independent Bun processes serialize on PostgreSQL for one wallet', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '100.00', currency: 'BRL' });
    const script = `
      import { MikroORM } from '@mikro-orm/postgresql';
      import { createMikroOrmConfig } from './mikro-orm.config.ts';
      import { WageringService } from './src/application/wagering/wagering.service.ts';
      const work = JSON.parse(process.env.DWP_PROCESS_WORK ?? '{}');
      const orm = await MikroORM.init(createMikroOrmConfig());
      try {
        const result = await new WageringService(orm).submit(work.payload, work.key);
        process.stdout.write(JSON.stringify(result.body));
      } finally { await orm.close(true); }
    `;
    const workers = ['process-a', 'process-b', 'process-c'].map((suffix) => {
      const payload = wager(wallet.id, wallet.playerId, suffix, '45.00');
      return Bun.spawn(['bun', '-e', script], {
        cwd: process.cwd(),
        env: { ...process.env, DWP_PROCESS_WORK: JSON.stringify({ payload, key: integrationKey(wallet.id, suffix) }) },
        stdout: 'pipe', stderr: 'pipe',
      });
    });
    const results = await Promise.all(workers.map(async (worker) => {
      const [status, stdout, stderr] = await Promise.all([worker.exited, new Response(worker.stdout).text(), new Response(worker.stderr).text()]);
      if (status !== 0) throw new Error(`Worker process failed (${status}): ${stderr}`);
      try {
        const resultLine = stdout.trim().split('\n').at(-1);
        if (!resultLine) throw new Error('Missing result line');
        return JSON.parse(resultLine) as { status: WagerTransactionStatus };
      } catch {
        throw new Error(`Worker process did not return JSON. stdout=${stdout}; stderr=${stderr}`);
      }
    }));
    expect(results.filter((item) => item.status === WagerTransactionStatus.Processed)).toHaveLength(2);
    expect(results.filter((item) => item.status === WagerTransactionStatus.Rejected)).toHaveLength(1);
    expect((await service.getWallet(wallet.id)).balance.amount).toBe('10.00');
    expect((await service.reconcile(wallet.id)).consistent).toBe(true);
  }, 30_000);

  test('redelivery after commit but before ACK is deduplicated by the persistent Inbox', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '12.00', currency: 'BRL' });
    const messageId = randomUUID();
    const payload = wager(wallet.id, wallet.playerId, messageId, '4.00');
    const body = JSON.stringify({
      messageId, type: 'WagerTransactionRequested', occurredAt: new Date().toISOString(),
      data: { ...payload, idempotencyKey: integrationKey(wallet.id, messageId) },
    });
    const queueUrl = await ensureWagerTransactionQueues(sqs);
    await sqs.send(new SendMessageCommand({
      QueueUrl: queueUrl, MessageBody: body, MessageGroupId: wallet.id, MessageDeduplicationId: randomUUID(),
    }));
    const firstDelivery = (await sqs.send(new ReceiveMessageCommand({
      QueueUrl: queueUrl, WaitTimeSeconds: 2, VisibilityTimeout: 30,
    }))).Messages?.[0];
    expect(firstDelivery?.ReceiptHandle).toBeDefined();
    if (!firstDelivery?.ReceiptHandle) throw new Error('First delivery missing receipt handle');
    const firstResult = await inbox.process({
      consumerName: 'crash-window-test', messageId, body, receivedCount: 1, receiptHandle: firstDelivery.ReceiptHandle,
    });
    expect(firstResult.disposition).toBe('ack');
    // Simulate worker death after SQL commit and before DeleteMessage.
    await sqs.send(new ChangeMessageVisibilityCommand({
      QueueUrl: queueUrl, ReceiptHandle: firstDelivery.ReceiptHandle, VisibilityTimeout: 0,
    }));
    const redelivery = (await sqs.send(new ReceiveMessageCommand({ QueueUrl: queueUrl, WaitTimeSeconds: 2 }))).Messages?.[0];
    expect(redelivery?.Body).toBe(body);
    expect(redelivery?.ReceiptHandle).toBeDefined();
    if (!redelivery?.ReceiptHandle) throw new Error('Redelivery missing receipt handle');
    const duplicateResult = await inbox.process({
      consumerName: 'crash-window-test', messageId, body, receivedCount: 2, receiptHandle: redelivery.ReceiptHandle,
    });
    expect(duplicateResult.disposition).toBe('ack');
    await sqs.send(new DeleteMessageCommand({ QueueUrl: queueUrl, ReceiptHandle: redelivery.ReceiptHandle }));
    expect((await service.getWallet(wallet.id)).balance.amount).toBe('8.00');
    const ledger = await sql<Array<{ count: string }>>(orm,
      `select count(*)::text as count from wallet_ledger_entries l join wager_transactions t on t.id=l.transaction_id
       where t.provider_id = ? and t.external_transaction_id = ?`, [payload.providerId, messageId]);
    expect(ledger[0]?.count).toBe('1');
  }, 30_000);

  test('permanent database failure rolls back money and records an audit-only FAILED Inbox item', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '0.00', currency: 'BRL' });
    const messageId = randomUUID();
    const payload = wager(wallet.id, wallet.playerId, messageId, '1.00');
    const body = JSON.stringify({
      messageId, type: 'WagerTransactionRequested', occurredAt: new Date().toISOString(),
      data: { ...payload, idempotencyKey: integrationKey(wallet.id, messageId) },
    });
    await sql(orm, `create function test_reject_outbox_insert() returns trigger language plpgsql as $$
      begin raise exception 'injected permanent database fault' using errcode = '23514'; end; $$`);
    await sql(orm, 'create trigger test_reject_outbox_insert before insert on outbox_messages for each row execute function test_reject_outbox_insert()');
    try {
      const delivery = { consumerName: 'failed-audit-test', messageId, body, receivedCount: 1, receiptHandle: 'not-used-by-adapter' };
      const first = await inbox.process(delivery);
      expect(first.disposition).toBe('dead-letter');
      const failedRows = await sql<Array<{ status: string; failure_code: string }>>(orm,
        `select status, failure_code from wager_transactions where provider_id = ? and external_transaction_id = ?`,
        [payload.providerId, messageId]);
      expect(failedRows[0]).toEqual({ status: 'FAILED', failure_code: 'PERMANENT_PROCESSING_FAILURE' });
      const inboxRows = await sql<Array<{ processed_at: Date | null; transaction_id: string | null }>>(orm,
        `select processed_at, transaction_id from inbox_messages where consumer_name = ? and message_id = ?`,
        ['failed-audit-test', messageId]);
      expect(inboxRows[0]?.processed_at).toBeNull();
      expect(inboxRows[0]?.transaction_id).toBeDefined();
      expect((await service.getWallet(wallet.id)).balance.amount).toBe('0.00');
      expect((await service.reconcile(wallet.id)).checkedEntries).toBe(0);
      expect((await inbox.process({ ...delivery, receivedCount: 2 })).disposition).toBe('dead-letter');
    } finally {
      await sql(orm, 'drop trigger test_reject_outbox_insert on outbox_messages');
      await sql(orm, 'drop function test_reject_outbox_insert()');
    }
  }, 30_000);

  test('transient database failure leaves Inbox uncommitted and succeeds on redelivery', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '4.00', currency: 'BRL' });
    const messageId = randomUUID();
    const payload = wager(wallet.id, wallet.playerId, messageId, '1.00');
    const delivery = {
      consumerName: 'transient-retry-test', messageId,
      body: JSON.stringify({ messageId, type: 'WagerTransactionRequested', occurredAt: new Date().toISOString(),
        data: { ...payload, idempotencyKey: integrationKey(wallet.id, messageId) } }),
      receivedCount: 1, receiptHandle: 'not-used-by-adapter',
    };
    await sql(orm, `create function test_transient_outbox_insert() returns trigger language plpgsql as $$
      begin raise exception 'injected transient serialization fault' using errcode = '40001'; end; $$`);
    await sql(orm, 'create trigger test_transient_outbox_insert before insert on outbox_messages for each row execute function test_transient_outbox_insert()');
    try {
      expect((await inbox.process(delivery)).disposition).toBe('retry');
      expect(await sql<Array<{ count: string }>>(orm,
        'select count(*)::text as count from inbox_messages where consumer_name = ? and message_id = ?',
        [delivery.consumerName, messageId])).toEqual([{ count: '0' }]);
      expect((await service.getWallet(wallet.id)).balance.amount).toBe('4.00');
    } finally {
      await sql(orm, 'drop trigger test_transient_outbox_insert on outbox_messages');
      await sql(orm, 'drop function test_transient_outbox_insert()');
    }
    expect((await inbox.process({ ...delivery, receivedCount: 2 })).disposition).toBe('ack');
    expect((await service.getWallet(wallet.id)).balance.amount).toBe('3.00');
    expect((await service.reconcile(wallet.id)).consistent).toBe(true);
  }, 30_000);

  test('permanent SQS delivery is moved to the real DLQ after the configured receive limit', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '0.00', currency: 'BRL' });
    const messageId = randomUUID();
    const payload = wager(wallet.id, wallet.playerId, messageId, '1.00');
    const queueName = `wager-dlq-test-${randomUUID()}.fifo`;
    const deadLetterQueueName = `wager-dlq-test-${randomUUID()}.fifo`;
    const sourceUrl = await ensureWagerTransactionQueues(sqs, { queueName, deadLetterQueueName, maxReceiveCount: 2 });
    const deadLetterUrl = (await sqs.send(new GetQueueUrlCommand({ QueueName: deadLetterQueueName }))).QueueUrl;
    if (!deadLetterUrl) throw new Error('DLQ URL was not created');
    await sql(orm, `create function test_reject_dlq_outbox() returns trigger language plpgsql as $$
      begin raise exception 'injected permanent database fault' using errcode = '23514'; end; $$`);
    await sql(orm, 'create trigger test_reject_dlq_outbox before insert on outbox_messages for each row execute function test_reject_dlq_outbox()');
    const consumer = new SqsInboxConsumer(sqs, inbox, {
      queueName, deadLetterQueueName, maxReceiveCount: 2,
      waitTimeSeconds: 1, visibilityTimeoutSeconds: 1, retryBaseSeconds: 0, retryMaxSeconds: 0,
    });
    try {
      await sqs.send(new SendMessageCommand({
        QueueUrl: sourceUrl,
        MessageBody: JSON.stringify({ messageId, type: 'WagerTransactionRequested', occurredAt: new Date().toISOString(),
          data: { ...payload, idempotencyKey: integrationKey(wallet.id, messageId) } }),
        MessageGroupId: wallet.id, MessageDeduplicationId: messageId,
      }));
      void consumer.start();
      let deadLetter: { ReceiptHandle?: string | undefined } | undefined;
      await waitUntil(async () => {
        const response = await sqs.send(new ReceiveMessageCommand({
          QueueUrl: deadLetterUrl, WaitTimeSeconds: 1, MaxNumberOfMessages: 1,
        }));
        deadLetter = response.Messages?.[0];
        return deadLetter !== undefined;
      }, 15_000);
      expect(deadLetter).toBeDefined();
      expect(await sql<Array<{ status: string; failure_code: string }>>(orm,
        `select status, failure_code from wager_transactions where provider_id = ? and external_transaction_id = ?`,
        [payload.providerId, messageId])).toEqual([{ status: 'FAILED', failure_code: 'PERMANENT_PROCESSING_FAILURE' }]);
      expect((await service.getWallet(wallet.id)).balance.amount).toBe('0.00');
      if (deadLetter?.ReceiptHandle) await sqs.send(new DeleteMessageCommand({ QueueUrl: deadLetterUrl, ReceiptHandle: deadLetter.ReceiptHandle }));
    } finally {
      await consumer.stop();
      await sql(orm, 'drop trigger test_reject_dlq_outbox on outbox_messages');
      await sql(orm, 'drop function test_reject_dlq_outbox()');
    }
  }, 30_000);

  test('two outbox claimers never claim the same row; publisher sends a real SQS event', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '2.00', currency: 'BRL' });
    const [left, right] = await Promise.all([
      // The suite leaves legitimate unpublished rows behind when a prior run
      // is interrupted. Claim the whole small test backlog so this test's
      // newly-created wallet event is included deterministically.
      outbox.claimBatch({ ownerId: 'integration-left', limit: 10_000, leaseSeconds: 30, now: new Date() }),
      outbox.claimBatch({ ownerId: 'integration-right', limit: 10_000, leaseSeconds: 30, now: new Date() }),
    ]);
    const claimed = [...left, ...right];
    expect(claimed.length).toBeGreaterThan(0);
    expect(new Set(claimed.map((item) => item.id)).size).toBe(claimed.length);
    const event = claimed.find((item) => item.aggregateId === wallet.id);
    expect(event).toBeDefined();
    if (!event) return;
    const eventQueueUrl = await ensureEventsQueue(sqs, `outbox-recovery-${randomUUID()}.fifo`);
    await new SqsOutboxPublisher(sqs, eventQueueUrl).publish(event);
    // Simulate process death after SQS accepted the event but before Outbox was marked published.
    const recoveredOrm = await MikroORM.init(createMikroOrmConfig());
    try {
      const recovered = new MikroOrmOutboxRepository(recoveredOrm);
      await sql(orm,
        `update outbox_messages set lease_until = now() - interval '1 second' where id = ?`, [event.id]);
      const reclaimed = await recovered.claimBatch({
        ownerId: 'restarted-publisher', limit: 100, leaseSeconds: 30, now: new Date(),
      });
      const recoveredEvent = reclaimed.find((item) => item.id === event.id);
      expect(recoveredEvent).toBeDefined();
      if (!recoveredEvent) return;
      await new SqsOutboxPublisher(sqs, eventQueueUrl).publish(recoveredEvent);
      await recovered.markPublished({ id: recoveredEvent.id, leaseToken: recoveredEvent.leaseToken, publishedAt: new Date() });
    } finally {
      await recoveredOrm.close(true);
    }
    const received = await sqs.send(new ReceiveMessageCommand({ QueueUrl: eventQueueUrl, WaitTimeSeconds: 2, MaxNumberOfMessages: 10 }));
    const matching = received.Messages?.filter((item) => item.Body?.includes(event.eventId)) ?? [];
    const message = matching[0];
    expect(message).toBeDefined();
    expect(matching).toHaveLength(1);
    if (message?.ReceiptHandle) await sqs.send(new DeleteMessageCommand({ QueueUrl: eventQueueUrl, ReceiptHandle: message.ReceiptHandle }));
    await sqs.send(new DeleteQueueCommand({ QueueUrl: eventQueueUrl }));
  }, 30_000);

  test('SIGTERM stops new SQS receives and drains an in-flight transaction before exit', async () => {
    const wallet = await service.createWallet(`integration-${randomUUID()}`, { amount: '3.00', currency: 'BRL' });
    const firstId = randomUUID();
    const secondId = randomUUID();
    const queueName = `wager-sigterm-${randomUUID()}.fifo`;
    const deadLetterQueueName = `wager-sigterm-dlq-${randomUUID()}.fifo`;
    const eventQueueName = `wager-sigterm-events-${randomUUID()}.fifo`;
    const queueUrl = await ensureWagerTransactionQueues(sqs, { queueName, deadLetterQueueName });
    const eventQueueUrl = await ensureEventsQueue(sqs, eventQueueName);
    const port = await reservePort();
    const child = Bun.spawn(['bun', 'run', 'src/main.ts'], {
      cwd: process.cwd(),
      env: {
        ...process.env,
        APP_PORT: String(port),
        SQS_ENDPOINT: 'http://127.0.0.1:4566',
        SQS_WAGER_QUEUE_NAME: queueName,
        SQS_WAGER_DLQ_NAME: deadLetterQueueName,
        SQS_WAGER_QUEUE_URL: queueUrl,
        SQS_EVENTS_QUEUE_URL: eventQueueUrl,
        SQS_EVENTS_QUEUE_NAME: eventQueueName,
        SQS_WAIT_TIME_SECONDS: '20',
        PGAPPNAME: 'dwp-sigterm-integration',
      },
      stdout: 'pipe', stderr: 'pipe',
    });
    let stdout = '';
    let stderr = '';
    const stdoutTask = collectStream(child.stdout, (chunk) => { stdout += chunk; });
    const stderrTask = collectStream(child.stderr, (chunk) => { stderr += chunk; });
    let triggerInstalled = false;
    try {
      await waitUntil(async () => {
        if (child.exitCode !== null) throw new Error(`Application exited before startup: ${stderr}`);
        return stdout.includes('SQS consumer and Outbox publisher started');
      }, 20_000);
      await sql(orm, `create function test_delay_sigterm_outbox() returns trigger language plpgsql as $$
        begin
          if new.payload->'data'->>'externalTransactionId' = 'sigterm-first' then perform pg_sleep(5); end if;
          return new;
        end; $$`);
      await sql(orm, 'create trigger test_delay_sigterm_outbox before insert on outbox_messages for each row execute function test_delay_sigterm_outbox()');
      triggerInstalled = true;
      const firstPayload = wager(wallet.id, wallet.playerId, 'sigterm-first', '1.00');
      await sqs.send(new SendMessageCommand({
        QueueUrl: queueUrl,
        MessageBody: JSON.stringify({ messageId: firstId, type: 'WagerTransactionRequested', occurredAt: new Date().toISOString(),
          data: { ...firstPayload, idempotencyKey: integrationKey(wallet.id, firstId) } }),
        MessageGroupId: wallet.id, MessageDeduplicationId: firstId,
      }));
      await waitUntil(async () => {
        const active = await sql<Array<{ count: string }>>(orm,
          `select count(*)::text as count from pg_stat_activity
           where application_name = 'dwp-sigterm-integration' and state = 'active'
             and query ilike '%outbox_messages%'`);
        if (active[0]?.count === '1') return true;
        if (stdout.includes('wager_sqs_committed')) throw new Error(`Message completed before shutdown synchronization: ${stdout}`);
        return false;
      }, 10_000).catch(async (error: unknown) => {
        const activity = await sql<Array<{ application_name: string; state: string; query: string; wait_event: string | null }>>(orm,
          `select application_name, state, query, wait_event from pg_stat_activity
           where datname = current_database() and pid <> pg_backend_pid()`);
        const attrs = await sqs.send(new GetQueueAttributesCommand({
          QueueUrl: queueUrl,
          AttributeNames: ['ApproximateNumberOfMessages', 'ApproximateNumberOfMessagesNotVisible'],
        }));
        throw new Error(`The consumer did not enter the delayed SQL operation. stdout=${stdout}; stderr=${stderr}; `
          + `activity=${JSON.stringify(activity)}; queue=${JSON.stringify(attrs.Attributes)}; cause=${String(error)}`);
      });

      child.kill('SIGTERM');
      const secondPayload = wager(wallet.id, wallet.playerId, 'sigterm-second', '1.00');
      await sqs.send(new SendMessageCommand({
        QueueUrl: queueUrl,
        MessageBody: JSON.stringify({ messageId: secondId, type: 'WagerTransactionRequested', occurredAt: new Date().toISOString(),
          data: { ...secondPayload, idempotencyKey: integrationKey(wallet.id, secondId) } }),
        MessageGroupId: wallet.id, MessageDeduplicationId: secondId,
      }));
      const exitCode = await Promise.race([
        child.exited,
        delay(15_000).then(() => { throw new Error(`SIGTERM shutdown timed out; stdout=${stdout}; stderr=${stderr}`); }),
      ]);
      await Promise.all([stdoutTask, stderrTask]);
      // Nest runs all shutdown hooks, then re-sends the original signal so the
      // operating system preserves SIGTERM semantics (128 + 15 = 143).
      expect(exitCode).toBe(143);

      const firstRows = await sql<Array<{ processed_at: Date | null }>>(orm,
        'select processed_at from inbox_messages where consumer_name = ? and message_id = ?',
        ['wager-transaction-consumer', firstId]);
      expect(firstRows[0]?.processed_at).toBeTruthy();
      expect(await sql<Array<{ count: string }>>(orm,
        'select count(*)::text as count from inbox_messages where consumer_name = ? and message_id = ?',
        ['wager-transaction-consumer', secondId])).toEqual([{ count: '0' }]);
      expect((await service.getWallet(wallet.id)).balance.amount).toBe('2.00');
      expect((await service.reconcile(wallet.id)).consistent).toBe(true);

      const stillQueued = await sqs.send(new ReceiveMessageCommand({ QueueUrl: queueUrl, WaitTimeSeconds: 1, MaxNumberOfMessages: 1 }));
      const queuedMessage = stillQueued.Messages?.[0];
      expect(queuedMessage?.Body).toContain(secondId);
      if (queuedMessage?.ReceiptHandle) await sqs.send(new DeleteMessageCommand({ QueueUrl: queueUrl, ReceiptHandle: queuedMessage.ReceiptHandle }));
    } finally {
      if (child.exitCode === null) {
        child.kill('SIGTERM');
        await Promise.race([child.exited, delay(5_000)]);
        if (child.exitCode === null) child.kill('SIGKILL');
      }
      await Promise.all([stdoutTask, stderrTask]);
      if (triggerInstalled) {
        await sql(orm, 'drop trigger test_delay_sigterm_outbox on outbox_messages');
        await sql(orm, 'drop function test_delay_sigterm_outbox()');
      }
      for (const name of [queueName, deadLetterQueueName, eventQueueName]) {
        const url = (await sqs.send(new GetQueueUrlCommand({ QueueName: name })).catch(() => undefined))?.QueueUrl;
        if (url) await sqs.send(new DeleteQueueCommand({ QueueUrl: url })).catch(() => undefined);
      }
    }
  }, 45_000);

  test('Nest HTTP endpoints expose the required wallet, transaction, ledger, reconciliation, health, and metrics flows', async () => {
    process.env.SQS_WAIT_TIME_SECONDS = '1';
    const app = await NestFactory.create(AppModule, { logger: false });
    await app.listen(0, '127.0.0.1');
    const port = (app.getHttpServer().address() as { port: number }).port;
    const baseUrl = `http://127.0.0.1:${port}`;
    try {
      const walletResponse = await fetch(`${baseUrl}/wallets`, {
        method: 'POST', headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ playerId: randomUUID(), initialBalance: { amount: '30.00', currency: 'BRL' } }),
      });
      expect(walletResponse.status).toBe(201);
      const wallet = await walletResponse.json() as { id: string; playerId: string; balance: { amount: string } };
      const betPayload = {
        providerId: `api-${wallet.id}`, externalTransactionId: 'http-bet', playerId: wallet.playerId,
        walletId: wallet.id, roundId: 'http-round', gameId: 'api-game', kind: 'BET',
        money: { amount: '7.00', currency: 'BRL' },
      };
      const betResponse = await fetch(`${baseUrl}/wagering/transactions`, {
        method: 'POST', headers: { 'content-type': 'application/json', 'idempotency-key': `http:${wallet.id}:bet` },
        body: JSON.stringify(betPayload),
      });
      expect(betResponse.status).toBe(200);
      const bet = await betResponse.json() as { transactionId: string; balance: { amount: string } };
      expect(bet.balance.amount).toBe('23.00');
      const replay = await fetch(`${baseUrl}/wagering/transactions`, {
        method: 'POST', headers: { 'content-type': 'application/json', 'idempotency-key': `http:${wallet.id}:bet` },
        body: JSON.stringify(betPayload),
      });
      expect((await replay.json() as { idempotentReplay: boolean }).idempotentReplay).toBe(true);
      const walletRead = await fetch(`${baseUrl}/wallets/${wallet.id}`);
      expect((await walletRead.json() as { balance: { amount: string } }).balance.amount).toBe('23.00');
      const ledgerRead = await fetch(`${baseUrl}/wallets/${wallet.id}/ledger?limit=1`);
      const firstPage = await ledgerRead.json() as { items: Array<{ id: string }>; nextCursor: string | null };
      expect(firstPage.items).toHaveLength(1);
      expect(firstPage.nextCursor).toBeTruthy();
      const nextPage = await fetch(`${baseUrl}/wallets/${wallet.id}/ledger?limit=1&cursor=${encodeURIComponent(firstPage.nextCursor ?? '')}`);
      const secondPage = await nextPage.json() as { items: Array<{ id: string }>; nextCursor: string | null };
      expect(secondPage.items).toHaveLength(1);
      expect(secondPage.items[0]?.id).not.toBe(firstPage.items[0]?.id);
      expect(secondPage.nextCursor).toBeNull();
      const txRead = await fetch(`${baseUrl}/wagering/transactions/${bet.transactionId}`);
      expect((await txRead.json() as { status: string }).status).toBe('PROCESSED');
      const providerRead = await fetch(`${baseUrl}/providers/${betPayload.providerId}/wagering/transactions/http-bet`);
      expect(providerRead.status).toBe(200);
      const reconciliation = await fetch(`${baseUrl}/wallets/${wallet.id}/reconciliation`, { method: 'POST' });
      expect((await reconciliation.json() as { consistent: boolean }).consistent).toBe(true);
      expect((await fetch(`${baseUrl}/health/live`)).status).toBe(200);
      expect((await fetch(`${baseUrl}/health/ready`)).status).toBe(200);
      expect((await fetch(`${baseUrl}/metrics`)).status).toBe(200);
    } finally {
      await app.close();
    }
  }, 30_000);
});

function wager(
  walletId: string,
  playerId: string,
  externalId: string,
  amount: string,
  context: { readonly roundId?: string; readonly gameId?: string } = {},
) {
  return {
    providerId: `integration-${walletId}`, externalTransactionId: externalId,
    playerId, walletId, roundId: context.roundId ?? `round-${externalId}`, gameId: context.gameId ?? 'integration-game',
    kind: WagerTransactionKind.Bet,
    money: { amount, currency: 'BRL' },
  };
}

function integrationKey(walletId: string, suffix: string): string {
  return `integration:${walletId}:${suffix}`;
}

async function sql<T>(database: MikroORM, statement: string, params: unknown[] = []): Promise<T> {
  return database.em.getConnection().execute(statement, params, 'all') as Promise<T>;
}

async function waitUntil(predicate: () => Promise<boolean>, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(`Integration condition not reached within ${timeoutMs}ms`);
}

async function reservePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('Unable to reserve an application port');
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

async function collectStream(stream: ReadableStream<Uint8Array> | undefined, onChunk: (chunk: string) => void): Promise<void> {
  if (!stream) return;
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  while (true) {
    const { done, value } = await reader.read();
    if (done) return;
    onChunk(decoder.decode(value, { stream: true }));
  }
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
