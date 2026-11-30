import { randomUUID } from 'node:crypto';
import { ConflictException, Inject, Injectable, NotFoundException, Optional, UnprocessableEntityException } from '@nestjs/common';
import { EntityManager, MikroORM } from '@mikro-orm/postgresql';
import { DomainError, InsufficientFundsError, InvalidMoneyError } from '../../domain/errors/domain-error';
import { WalletBalanceChanged, WagerTransactionPendingReference, WagerTransactionProcessed, WagerTransactionRejected } from '../../domain/events/wager-events';
import { WalletLedgerEntry, LedgerDirection } from '../../domain/ledger/ledger-entry';
import { Money, MoneyProps } from '../../domain/money/money';
import { Wallet } from '../../domain/wallet/wallet';
import { FailureCode, WagerTransaction, WagerTransactionKind, WagerTransactionStatus } from '../../domain/wagering/wager-transaction';
import { hashWagerPayload, WagerBusinessPayload } from './canonical-payload';
import { MetricsService } from '../../observability/metrics.service';

type SqlRow = Record<string, unknown>;
type TransactionResponse = {
  transactionId: string;
  status: WagerTransactionStatus;
  balance: MoneyProps;
  idempotentReplay: boolean;
  failureCode?: FailureCode;
};
export type SubmissionResult = { readonly statusCode: number; readonly body: TransactionResponse };

interface WalletRow extends SqlRow {
  id: string; player_id: string; currency: string; balance: string; version: string | number;
  created_at: Date | string; updated_at: Date | string;
}
interface TransactionRow extends SqlRow {
  id: string; provider_id: string; external_transaction_id: string; idempotency_key: string;
  payload_hash: string; wallet_id: string; player_id: string; round_id: string; game_id: string;
  kind: WagerTransactionKind; amount: string; currency: string; reference_external_transaction_id: string | null;
  reference_transaction_id: string | null; status: WagerTransactionStatus; failure_code: FailureCode | null;
  created_at: Date | string; processed_at: Date | string | null;
}

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const KINDS = new Set<WagerTransactionKind>(Object.values(WagerTransactionKind).filter((kind) => kind !== WagerTransactionKind.Opening));

@Injectable()
export class WageringService {
  constructor(private readonly orm: MikroORM, @Optional() @Inject(MetricsService) private readonly metrics?: MetricsService) {}

  async createWallet(playerId: string, initialBalanceProps: MoneyProps): Promise<{
    id: string; playerId: string; balance: MoneyProps; version: number;
  }> {
    if (typeof playerId !== 'string' || playerId.trim().length === 0) throw new UnprocessableEntityException({ failureCode: 'INVALID_PAYLOAD' });
    const initialBalance = this.moneyFromInput(initialBalanceProps);
    const walletId = randomUUID();
    const now = new Date();
    try {
      return await this.orm.em.transactional(async (em) => {
        const wallet = Wallet.open({ id: walletId, playerId, initialBalance, at: now });
        await query(em,
          `insert into wallets (id, player_id, currency, balance, version, created_at, updated_at)
           values (?, ?, ?, ?, ?, ?, ?)`,
          [wallet.id, wallet.playerId, wallet.currency, wallet.balance.toJSON().amount, wallet.version, now, now],
        );
        if (initialBalance.isPositive()) {
          const openingId = randomUUID();
          await query(em,
            `insert into wager_transactions
             (id, wallet_id, player_id, kind, amount, currency, status, created_at, processed_at)
             values (?, ?, ?, 'OPENING', ?, ?, 'PROCESSED', ?, ?)`,
            [openingId, wallet.id, wallet.playerId, initialBalance.toJSON().amount, wallet.currency, now, now],
          );
          const ledger = WalletLedgerEntry.create({
            id: randomUUID(), walletId: wallet.id, transactionId: openingId, direction: LedgerDirection.Credit,
            money: initialBalance, balanceBefore: Money.zero(wallet.currency), balanceAfter: initialBalance, createdAt: now,
          });
          await this.insertLedger(em, ledger);
          await this.enqueueEvent(em, new WagerTransactionProcessed({
            aggregateId: wallet.id,
            context: { eventId: randomUUID(), correlationId: openingId, causationId: openingId, occurredAt: now },
            data: {
              transactionId: openingId, status: WagerTransactionStatus.Processed,
              money: initialBalance.toJSON(), balance: initialBalance.toJSON(),
            },
          }));
          await this.enqueueEvent(em, new WalletBalanceChanged({
            aggregateId: wallet.id,
            context: { eventId: randomUUID(), correlationId: wallet.id, occurredAt: now },
            data: {
              walletId: wallet.id, transactionId: openingId, direction: LedgerDirection.Credit,
              money: initialBalance.toJSON(), balanceBefore: Money.zero(wallet.currency).toJSON(),
              balanceAfter: initialBalance.toJSON(), walletVersion: wallet.version,
            },
          }));
        }
        return { id: wallet.id, playerId: wallet.playerId, balance: wallet.balance.toJSON(), version: wallet.version };
      });
    } catch (error) {
      if (isUniqueViolation(error)) throw new ConflictException({ failureCode: 'WALLET_ALREADY_EXISTS' });
      throw error;
    }
  }

  async submit(payload: WagerBusinessPayload, idempotencyKey: string, correlationId: string = randomUUID(), transactionManager?: EntityManager): Promise<SubmissionResult> {
    const startedAt = Date.now();
    if (!idempotencyKey || idempotencyKey.trim().length === 0 || idempotencyKey.length > 255) {
      throw new UnprocessableEntityException({ failureCode: 'INVALID_IDEMPOTENCY_KEY' });
    }
    const normalized = validatePayload(payload);
    const money = this.moneyFromInput(normalized.money);
    const payloadHash = hashWagerPayload(normalized);
    const transactionId = randomUUID();
    const now = new Date();

    if (!transactionManager) {
      const previouslyCommitted = await this.replayExisting(normalized, idempotencyKey, payloadHash);
      if (previouslyCommitted) {
        this.recordSubmissionMetrics(previouslyCommitted, startedAt, true);
        this.logSubmission(normalized, previouslyCommitted, correlationId);
        return previouslyCommitted;
      }
    }

    try {
      const execute = async (em: EntityManager): Promise<SubmissionResult> => {
        const identityLocks = [
          `external:${normalized.providerId}:${normalized.externalTransactionId}`,
          `idempotency:${idempotencyKey}`,
        ].sort();
        for (const identity of identityLocks) await query(em, 'select pg_advisory_xact_lock(hashtextextended(?, 0))', [identity]);
        const committed = await this.findExisting(em, normalized, idempotencyKey);
        if (committed) return this.replayRow(committed, payloadHash);

        const lockStartedAt = Date.now();
        const walletRows = await query<WalletRow[]>(em,
          'select * from wallets where id = ? for update', [normalized.walletId],
        );
        if (Date.now() - lockStartedAt >= 50) this.metrics?.increment('wallet_lock_conflicts_total');
        const walletRow = walletRows[0];
        if (!walletRow) throw new NotFoundException({ failureCode: 'WALLET_NOT_FOUND' });
        if (walletRow.player_id !== normalized.playerId) throw new UnprocessableEntityException({ failureCode: 'PLAYER_WALLET_MISMATCH' });
        if (walletRow.currency !== money.currency) throw new UnprocessableEntityException({ failureCode: 'CURRENCY_MISMATCH' });

        const wallet = Wallet.rehydrate({
          id: walletRow.id, playerId: walletRow.player_id, currency: walletRow.currency,
          balance: Money.from({ amount: walletRow.balance, currency: walletRow.currency }),
          version: Number(walletRow.version), createdAt: asDate(walletRow.created_at), updatedAt: asDate(walletRow.updated_at),
        });
        const transaction = WagerTransaction.create({
          id: transactionId, providerId: normalized.providerId, externalTransactionId: normalized.externalTransactionId,
          idempotencyKey, payloadHash, walletId: normalized.walletId, playerId: normalized.playerId,
          roundId: normalized.roundId, gameId: normalized.gameId, kind: normalized.kind, money,
          ...(normalized.referenceExternalTransactionId === undefined ? {} : { referenceExternalTransactionId: normalized.referenceExternalTransactionId }),
          createdAt: now,
        });

        // Claim the globally unique idempotency key inside the SQL transaction. A competing insert waits
        // on the unique index and then resolves as replay/conflict after its transaction aborts.
        await query(em,
          `insert into wager_transactions
           (id, provider_id, external_transaction_id, idempotency_key, payload_hash, wallet_id, player_id,
            round_id, game_id, kind, amount, currency, reference_external_transaction_id, status, created_at)
           values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)`,
          [transaction.id, transaction.providerId, transaction.externalTransactionId, transaction.idempotencyKey,
            transaction.payloadHash, transaction.walletId, transaction.playerId, transaction.roundId,
            transaction.gameId, transaction.kind, money.toJSON().amount, money.currency,
            transaction.referenceExternalTransactionId ?? null, now],
        );

        const reference = await this.resolveReference(em, transaction);
        let ledger: WalletLedgerEntry | undefined;
        let balanceBefore = wallet.balance;
        let balanceAfter = wallet.balance;
        if (transaction.requiresReference() && reference === undefined) {
          transaction.markPendingReference();
        } else {
          const referenceError = reference ? transaction.validateReference(reference.transaction) : undefined;
          if (referenceError) {
            transaction.reject(referenceError);
          } else if (reference && isReversal(transaction.kind)) {
            const reversals = await query<SqlRow[]>(em,
              `select id from wager_transactions where reference_transaction_id = ? and kind = ? limit 1`,
              [reference.transaction.id, transaction.kind],
            );
            if (reversals.length > 0) transaction.reject('REVERSAL_ALREADY_EXISTS');
          }
          if (!transaction.isTerminal() && transaction.status === WagerTransactionStatus.Pending) {
            const direction = transaction.ledgerDirectionFor(reference?.transaction);
            if (direction !== undefined) {
              try {
                const snapshot = direction === LedgerDirection.Debit ? wallet.debit(money, now) : wallet.credit(money, now);
                balanceBefore = snapshot.balanceBefore;
                balanceAfter = snapshot.balanceAfter;
                ledger = WalletLedgerEntry.create({
                  id: randomUUID(), walletId: wallet.id, transactionId: transaction.id, direction, money,
                  balanceBefore, balanceAfter, createdAt: now,
                });
              } catch (error) {
                if (error instanceof InsufficientFundsError) {
                  transaction.reject(transaction.kind === WagerTransactionKind.Rollback
                    ? 'REVERSAL_INSUFFICIENT_FUNDS' : 'INSUFFICIENT_FUNDS');
                } else if (error instanceof InvalidMoneyError && error.code === 'MONEY_OVERFLOW') {
                  transaction.reject('BALANCE_LIMIT_EXCEEDED');
                } else {
                  throw error;
                }
              }
            }
            if (!transaction.isTerminal()) transaction.markProcessed(reference?.transaction.id, now);
          }
        }

        if (ledger) await this.insertLedger(em, ledger);
        if (wallet.balance.toJSON().amount !== walletRow.balance) {
          await query(em,
            'update wallets set balance = ?, version = ?, updated_at = ? where id = ?',
            [wallet.balance.toJSON().amount, wallet.version, now, wallet.id],
          );
        }

        const statusCode = statusCodeFor(transaction.status);
        const response: TransactionResponse = {
          transactionId: transaction.id, status: transaction.status, balance: wallet.balance.toJSON(), idempotentReplay: false,
          ...(transaction.failureCode === undefined ? {} : { failureCode: transaction.failureCode }),
        };
        await query(em,
          `update wager_transactions set status = ?, reference_transaction_id = ?, failure_code = ?,
             processed_at = ?, response_snapshot = ?, retry_attempts = case when ? = 'PENDING_REFERENCE' then 0 else retry_attempts end,
             next_retry_at = case when ? = 'PENDING_REFERENCE' then cast(? as timestamptz) else null end
           where id = ?`,
          [transaction.status, transaction.referenceTransactionId ?? null, transaction.failureCode ?? null,
            transaction.processedAt ?? null, JSON.stringify(response), transaction.status, transaction.status,
            new Date(now.getTime() + 1_000), transaction.id],
        );

        const eventContext = { eventId: randomUUID(), correlationId, causationId: transaction.id, occurredAt: now };
        const eventData = {
          transactionId: transaction.id, providerId: transaction.providerId,
          externalTransactionId: transaction.externalTransactionId, status: transaction.status,
          money: money.toJSON(), ...(transaction.failureCode === undefined ? {} : { failureCode: transaction.failureCode }),
          ...(transaction.status === WagerTransactionStatus.Processed ? { balance: balanceAfter.toJSON() } : {}),
        };
        if (transaction.status === WagerTransactionStatus.PendingReference) {
          await this.enqueueEvent(em, new WagerTransactionPendingReference({ aggregateId: wallet.id, context: eventContext, data: eventData }));
        } else if (transaction.status === WagerTransactionStatus.Rejected) {
          await this.enqueueEvent(em, new WagerTransactionRejected({ aggregateId: wallet.id, context: eventContext, data: eventData }));
        } else {
          await this.enqueueEvent(em, new WagerTransactionProcessed({ aggregateId: wallet.id, context: eventContext, data: eventData }));
        }
        if (ledger && !balanceBefore.equals(balanceAfter)) {
          await this.enqueueEvent(em, new WalletBalanceChanged({
            aggregateId: wallet.id, context: { ...eventContext, eventId: randomUUID() },
            data: {
              walletId: wallet.id, transactionId: transaction.id, direction: ledger.direction,
              money: money.toJSON(), balanceBefore: balanceBefore.toJSON(), balanceAfter: balanceAfter.toJSON(),
              walletVersion: wallet.version,
            },
          }));
        }
        return { statusCode, body: response };
      };
      const result = transactionManager
        ? await execute(transactionManager)
        : await this.orm.em.transactional(execute);
      if (!transactionManager) {
        this.recordSubmissionMetrics(result, startedAt, result.body.idempotentReplay);
        this.logSubmission(normalized, result, correlationId);
      }
      return result;
    } catch (error) {
      if (transactionManager) throw error;
      if (!isUniqueViolation(error)) throw error;
      const committedByConcurrentRequest = await this.replayExisting(normalized, idempotencyKey, payloadHash);
      if (committedByConcurrentRequest) {
        this.recordSubmissionMetrics(committedByConcurrentRequest, startedAt, true);
        this.logSubmission(normalized, committedByConcurrentRequest, correlationId);
        return committedByConcurrentRequest;
      }
      throw new ConflictException({ failureCode: 'IDEMPOTENCY_CONFLICT' });
    }
  }

  recordCommittedSqsSubmission(payload: WagerBusinessPayload, result: SubmissionResult, messageId: string, durationSeconds: number): void {
    this.metrics?.increment('wager_transactions_total', { status: result.body.status });
    if (result.body.idempotentReplay) this.metrics?.increment('wager_idempotency_duplicates_total');
    this.metrics?.observeDuration(durationSeconds);
    writeStructuredLog('wager_sqs_committed', {
      correlationId: messageId, messageId, transactionId: result.body.transactionId,
      walletId: payload.walletId, providerId: payload.providerId, status: result.body.status,
    });
  }

  /** Persist an audit-only FAILED operation after a permanent infrastructure fault rolled back processing. */
  async recordPermanentSqsFailure(input: {
    payload: WagerBusinessPayload;
    idempotencyKey: string;
    consumerName: string;
    messageId: string;
    inboxPayloadHash: string;
  }): Promise<void> {
    const payload = validatePayload(input.payload);
    const money = this.moneyFromInput(payload.money);
    const requestHash = hashWagerPayload(payload);
    const now = new Date();
    await this.orm.em.transactional(async (em) => {
      const lockKeys = [
        `external:${payload.providerId}:${payload.externalTransactionId}`,
        `idempotency:${input.idempotencyKey}`,
      ].sort();
      for (const key of lockKeys) await query(em, 'select pg_advisory_xact_lock(hashtextextended(?, 0))', [key]);
      const existing = await this.findExisting(em, payload, input.idempotencyKey);
      if (existing) return;
      const walletRows = await query<WalletRow[]>(em, 'select * from wallets where id = ? for update', [payload.walletId]);
      const walletRow = walletRows[0];
      if (!walletRow || walletRow.player_id !== payload.playerId || walletRow.currency !== money.currency) return;
      const inboxInsert = await query<Array<{ message_id: string }>>(em,
        `insert into inbox_messages (consumer_name, message_id, payload_hash, received_at)
         values (?, ?, ?, ?) on conflict (consumer_name, message_id) do nothing returning message_id`,
        [input.consumerName, input.messageId, input.inboxPayloadHash, now]);
      if (inboxInsert.length === 0) {
        const prior = await query<Array<{ payload_hash: string; processed_at: Date | null }>>(em,
          'select payload_hash, processed_at from inbox_messages where consumer_name = ? and message_id = ?',
          [input.consumerName, input.messageId]);
        if (!prior[0] || prior[0].payload_hash !== input.inboxPayloadHash || prior[0].processed_at) return;
      }
      const transaction = WagerTransaction.create({
        id: randomUUID(), providerId: payload.providerId, externalTransactionId: payload.externalTransactionId,
        idempotencyKey: input.idempotencyKey, payloadHash: requestHash, walletId: payload.walletId,
        playerId: payload.playerId, roundId: payload.roundId, gameId: payload.gameId,
        kind: payload.kind, money,
        ...(payload.referenceExternalTransactionId === undefined ? {} : { referenceExternalTransactionId: payload.referenceExternalTransactionId }),
        createdAt: now,
      });
      transaction.fail('PERMANENT_PROCESSING_FAILURE');
      const walletBalance = Money.from({ amount: walletRow.balance, currency: walletRow.currency }).toJSON();
      const response: TransactionResponse = {
        transactionId: transaction.id, status: transaction.status, balance: walletBalance,
        idempotentReplay: false, failureCode: 'PERMANENT_PROCESSING_FAILURE',
      };
      await query(em,
        `insert into wager_transactions
         (id, provider_id, external_transaction_id, idempotency_key, payload_hash, wallet_id, player_id,
          round_id, game_id, kind, amount, currency, reference_external_transaction_id, status,
          failure_code, created_at, processed_at, response_snapshot)
         values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'FAILED', ?, ?, ?, ?::jsonb)`,
        [transaction.id, transaction.providerId, transaction.externalTransactionId, transaction.idempotencyKey,
          transaction.payloadHash, transaction.walletId, transaction.playerId, transaction.roundId,
          transaction.gameId, transaction.kind, money.toJSON().amount, money.currency,
          transaction.referenceExternalTransactionId ?? null, transaction.failureCode, now, now, JSON.stringify(response)],
      );
      await query(em,
        `update inbox_messages set transaction_id = ? where consumer_name = ? and message_id = ?`,
        [transaction.id, input.consumerName, input.messageId]);
    });
  }

  private recordSubmissionMetrics(result: SubmissionResult, startedAt: number, replay: boolean): void {
    this.metrics?.increment('wager_transactions_total', { status: result.body.status });
    if (replay) this.metrics?.increment('wager_idempotency_duplicates_total');
    this.metrics?.observeDuration((Date.now() - startedAt) / 1_000);
  }

  private logSubmission(payload: WagerBusinessPayload, result: SubmissionResult, correlationId: string): void {
    writeStructuredLog('wager_http_committed', {
      correlationId, transactionId: result.body.transactionId, walletId: payload.walletId,
      providerId: payload.providerId, status: result.body.status,
    });
  }

  async getWallet(walletId: string): Promise<{ id: string; playerId: string; balance: MoneyProps; version: number }> {
    const rows = await query<WalletRow[]>(this.orm.em,
      'select * from wallets where id = ?', [walletId],
    );
    const row = rows[0];
    if (!row) throw new NotFoundException({ failureCode: 'WALLET_NOT_FOUND' });
    return {
      id: row.id, playerId: row.player_id,
      balance: Money.from({ amount: row.balance, currency: row.currency }).toJSON(), version: Number(row.version),
    };
  }

  async getTransaction(transactionId: string): Promise<Record<string, unknown>> {
    const rows = await query<TransactionRow[]>(this.orm.em,
      'select * from wager_transactions where id = ?', [transactionId],
    );
    const row = rows[0];
    if (!row) throw new NotFoundException({ failureCode: 'TRANSACTION_NOT_FOUND' });
    return transactionView(row);
  }

  async getProviderTransaction(providerId: string, externalTransactionId: string): Promise<Record<string, unknown>> {
    const rows = await query<TransactionRow[]>(this.orm.em,
      'select * from wager_transactions where provider_id = ? and external_transaction_id = ?',
      [providerId, externalTransactionId],
    );
    const row = rows[0];
    if (!row) throw new NotFoundException({ failureCode: 'TRANSACTION_NOT_FOUND' });
    return transactionView(row);
  }

  async listLedger(walletId: string, cursor: string | undefined, requestedLimit: string | undefined): Promise<{
    items: Array<Record<string, unknown>>; nextCursor: string | null;
  }> {
    await this.getWallet(walletId);
    const limit = requestedLimit === undefined ? 50 : Number.parseInt(requestedLimit, 10);
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 100) {
      throw new UnprocessableEntityException({ failureCode: 'INVALID_LIMIT' });
    }
    let rows: Array<SqlRow & { id: string; transaction_id: string; direction: LedgerDirection; amount: string;
      currency: string; balance_before: string; balance_after: string; created_at: Date | string; entry_sequence: string }>;
    if (cursor === undefined) {
      rows = await query(this.orm.em,
        `select * from wallet_ledger_entries where wallet_id = ? order by entry_sequence desc limit ?`,
        [walletId, limit + 1],
      );
    } else {
      const entrySequence = decodeCursor(cursor);
      if (!/^\d+$/.test(entrySequence)) {
        throw new UnprocessableEntityException({ failureCode: 'INVALID_CURSOR' });
      }
      rows = await query(this.orm.em,
        `select * from wallet_ledger_entries where wallet_id = ? and entry_sequence < cast(? as bigint)
         order by entry_sequence desc limit ?`, [walletId, entrySequence, limit + 1],
      );
    }
    const hasMore = rows.length > limit;
    const selected = rows.slice(0, limit);
    const last = selected[selected.length - 1];
    return {
      items: selected.map((row) => ({
        id: row.id, transactionId: row.transaction_id, direction: row.direction,
        money: { amount: row.amount, currency: row.currency },
        balanceBefore: { amount: row.balance_before, currency: row.currency },
        balanceAfter: { amount: row.balance_after, currency: row.currency },
        createdAt: asDate(row.created_at).toISOString(),
      })),
      nextCursor: hasMore && last ? encodeCursor(last.entry_sequence) : null,
    };
  }

  async reconcile(walletId: string, em: EntityManager = this.orm.em): Promise<{
    walletId: string; storedBalance: MoneyProps; calculatedBalance: MoneyProps; difference: MoneyProps;
    consistent: boolean; checkedEntries: number;
  }> {
    const walletRows = await query<WalletRow[]>(em, 'select * from wallets where id = ?', [walletId]);
    const walletRow = walletRows[0];
    if (!walletRow) throw new NotFoundException({ failureCode: 'WALLET_NOT_FOUND' });
    const wallet = Money.from({ amount: walletRow.balance, currency: walletRow.currency });
    const rows = await query<Array<{ direction: LedgerDirection; amount: string; currency: string }>>(this.orm.em,
      'select direction, amount, currency from wallet_ledger_entries where wallet_id = ?', [walletId],
    );
    const storedBalance = wallet;
    let calculated = Money.zero(storedBalance.currency);
    for (const row of rows) {
      const amount = Money.from({ amount: row.amount, currency: row.currency });
      calculated = row.direction === LedgerDirection.Credit ? calculated.add(amount) : calculated.subtract(amount);
    }
    const difference = storedBalance.subtract(calculated);
    const result = {
      walletId, storedBalance: storedBalance.toJSON(), calculatedBalance: calculated.toJSON(),
      difference: difference.toJSON(), consistent: difference.isZero(), checkedEntries: rows.length,
    };
    if (!result.consistent) {
      this.metrics?.increment('wallet_reconciliation_mismatches_total');
      writeStructuredLog('wallet_reconciliation_mismatch', {
        walletId, consistent: 'false', checkedEntries: String(rows.length),
      });
    }
    return result;
  }

  /** Reprocess due out-of-order operations. Multiple instances coordinate via row locks, not a process mutex. */
  async retryDuePendingReferences(batchSize = 50, now = new Date()): Promise<number> {
    return this.orm.em.transactional(async (em) => {
      const due = await query<Array<{ id: string }>>(em,
        `select id from wager_transactions
         where status = 'PENDING_REFERENCE' and next_retry_at <= ?
         order by wallet_id asc, id asc limit ? for update skip locked`, [now, batchSize]);
      let handled = 0;
      for (const item of due) {
        await this.retryOnePendingReference(em, item.id, now);
        handled += 1;
      }
      return handled;
    });
  }

  private async retryOnePendingReference(em: EntityManager, transactionId: string, now: Date): Promise<void> {
    const transactionRows = await query<TransactionRow[]>(em,
      'select * from wager_transactions where id = ? for update', [transactionId]);
    const row = transactionRows[0];
    if (!row || row.status !== WagerTransactionStatus.PendingReference) return;
    const walletRows = await query<WalletRow[]>(em, 'select * from wallets where id = ? for update', [row.wallet_id]);
    const walletRow = walletRows[0];
    if (!walletRow) return;
    const wallet = Wallet.rehydrate({
      id: walletRow.id, playerId: walletRow.player_id, currency: walletRow.currency,
      balance: Money.from({ amount: walletRow.balance, currency: walletRow.currency }),
      version: Number(walletRow.version), createdAt: asDate(walletRow.created_at), updatedAt: asDate(walletRow.updated_at),
    });
    const transaction = this.rehydrateTransaction(row);
    transaction.markPending();
    const reference = await this.resolveReference(em, transaction);
    if (!reference) {
      const attempts = Number(row.retry_attempts) + 1;
      const expired = now.getTime() - asDate(row.created_at).getTime() >= 60 * 60 * 1_000;
      if (attempts >= 12 || expired) {
        transaction.reject('REFERENCE_NOT_FOUND');
        await query(em,
          `update wager_transactions set status = 'REJECTED', failure_code = 'REFERENCE_NOT_FOUND',
             processed_at = ?, retry_attempts = ?, next_retry_at = null where id = ?`, [now, attempts, row.id]);
        const event = new WagerTransactionRejected({
          aggregateId: wallet.id,
          context: { eventId: randomUUID(), correlationId: transaction.id, causationId: transaction.id, occurredAt: now },
          data: {
            transactionId: transaction.id, providerId: transaction.providerId,
            externalTransactionId: transaction.externalTransactionId, status: transaction.status,
            money: transaction.money.toJSON(), failureCode: 'REFERENCE_NOT_FOUND',
          },
        });
        await this.enqueueEvent(em, event);
      } else {
        const exponentialMs = Math.min(300_000, 1_000 * 2 ** Math.min(attempts, 20));
        const jitteredMs = Math.floor(exponentialMs * (1 + Math.random() * 0.2));
        await query(em,
          'update wager_transactions set retry_attempts = ?, next_retry_at = ? where id = ?',
          [attempts, new Date(now.getTime() + jitteredMs), row.id]);
      }
      return;
    }

    const invalidReference = transaction.validateReference(reference.transaction);
    let failureCode: FailureCode | undefined = invalidReference;
    if (!failureCode && isReversal(transaction.kind)) {
      const reversals = await query<SqlRow[]>(em,
        `select id from wager_transactions where reference_transaction_id = ? and kind = ? limit 1`,
        [reference.transaction.id, transaction.kind]);
      if (reversals.length > 0) failureCode = 'REVERSAL_ALREADY_EXISTS';
    }

    let ledger: WalletLedgerEntry | undefined;
    let balanceBefore = wallet.balance;
    let balanceAfter = wallet.balance;
    if (failureCode) {
      transaction.reject(failureCode);
    } else {
      const direction = transaction.ledgerDirectionFor(reference.transaction);
      try {
        if (direction !== undefined) {
          const snapshot = direction === LedgerDirection.Debit
            ? wallet.debit(transaction.money, now) : wallet.credit(transaction.money, now);
          balanceBefore = snapshot.balanceBefore;
          balanceAfter = snapshot.balanceAfter;
          ledger = WalletLedgerEntry.create({
            id: randomUUID(), walletId: wallet.id, transactionId: transaction.id, direction,
            money: transaction.money, balanceBefore, balanceAfter, createdAt: now,
          });
        }
        transaction.markProcessed(reference.transaction.id, now);
      } catch (error) {
        if (error instanceof InsufficientFundsError) {
          failureCode = transaction.kind === WagerTransactionKind.Rollback
            ? 'REVERSAL_INSUFFICIENT_FUNDS' : 'INSUFFICIENT_FUNDS';
        } else if (error instanceof InvalidMoneyError && error.code === 'MONEY_OVERFLOW') {
          failureCode = 'BALANCE_LIMIT_EXCEEDED';
        } else {
          throw error;
        }
        transaction.reject(failureCode);
        ledger = undefined;
      }
    }

    if (ledger) await this.insertLedger(em, ledger);
    if (wallet.balance.toJSON().amount !== walletRow.balance) {
      await query(em, 'update wallets set balance = ?, version = ?, updated_at = ? where id = ?',
        [wallet.balance.toJSON().amount, wallet.version, now, wallet.id]);
    }
    await query(em,
      `update wager_transactions set status = ?, reference_transaction_id = ?, failure_code = ?,
       processed_at = ?, retry_attempts = retry_attempts + 1, next_retry_at = null where id = ?`,
      [transaction.status, transaction.referenceTransactionId ?? null, transaction.failureCode ?? null,
        transaction.processedAt ?? now, transaction.id]);

    const eventContext = { eventId: randomUUID(), correlationId: transaction.id, causationId: transaction.id, occurredAt: now };
    if (transaction.status === WagerTransactionStatus.Rejected) {
      await this.enqueueEvent(em, new WagerTransactionRejected({
        aggregateId: wallet.id, context: eventContext,
        data: {
          transactionId: transaction.id, providerId: transaction.providerId,
          externalTransactionId: transaction.externalTransactionId, status: transaction.status,
          money: transaction.money.toJSON(), ...(transaction.failureCode === undefined ? {} : { failureCode: transaction.failureCode }),
        },
      }));
    } else {
      await this.enqueueEvent(em, new WagerTransactionProcessed({
        aggregateId: wallet.id, context: eventContext,
        data: {
          transactionId: transaction.id, providerId: transaction.providerId,
          externalTransactionId: transaction.externalTransactionId, status: transaction.status,
          money: transaction.money.toJSON(), balance: balanceAfter.toJSON(),
        },
      }));
    }
    if (ledger && !balanceBefore.equals(balanceAfter)) {
      await this.enqueueEvent(em, new WalletBalanceChanged({
        aggregateId: wallet.id, context: { ...eventContext, eventId: randomUUID() },
        data: {
          walletId: wallet.id, transactionId: transaction.id, direction: ledger.direction,
          money: transaction.money.toJSON(), balanceBefore: balanceBefore.toJSON(), balanceAfter: balanceAfter.toJSON(),
          walletVersion: wallet.version,
        },
      }));
    }
  }

  private async resolveReference(em: EntityManager, transaction: WagerTransaction): Promise<{ transaction: WagerTransaction; row: TransactionRow } | undefined> {
    if (!transaction.referenceExternalTransactionId) return undefined;
    const rows = await query<TransactionRow[]>(em,
      `select * from wager_transactions where provider_id = ? and external_transaction_id = ? limit 1`,
      [transaction.providerId, transaction.referenceExternalTransactionId],
    );
    const row = rows[0];
    if (!row) return undefined;
    return { row, transaction: this.rehydrateTransaction(row) };
  }

  private async replayExisting(payload: WagerBusinessPayload, key: string, hash: string): Promise<SubmissionResult | undefined> {
    const row = await this.findExisting(this.orm.em, payload, key);
    if (!row) return undefined;
    return this.replayRow(row, hash);
  }

  private async findExisting(
    em: EntityManager,
    payload: WagerBusinessPayload,
    key: string,
  ): Promise<(TransactionRow & { response_snapshot: TransactionResponse | string | null }) | undefined> {
    const byKey = await query<Array<TransactionRow & { response_snapshot: TransactionResponse | string | null }>>(em,
      'select * from wager_transactions where idempotency_key = ? limit 1', [key]);
    const byExternalId = await query<Array<TransactionRow & { response_snapshot: TransactionResponse | string | null }>>(em,
      'select * from wager_transactions where provider_id = ? and external_transaction_id = ? limit 1',
      [payload.providerId, payload.externalTransactionId]);
    const keyRow = byKey[0];
    const externalRow = byExternalId[0];
    if (keyRow && externalRow && keyRow.id !== externalRow.id) {
      throw new ConflictException({ failureCode: 'IDEMPOTENCY_CONFLICT' });
    }
    return keyRow ?? externalRow;
  }

  private replayRow(row: TransactionRow & { response_snapshot: TransactionResponse | string | null }, hash: string): SubmissionResult {
    if (row.payload_hash !== hash) throw new ConflictException({ failureCode: 'IDEMPOTENCY_CONFLICT' });
    const snapshot = typeof row.response_snapshot === 'string' ? JSON.parse(row.response_snapshot) as TransactionResponse : row.response_snapshot;
    if (!snapshot) throw new ConflictException({ failureCode: 'TRANSACTION_IN_PROGRESS' });
    return { statusCode: statusCodeFor(snapshot.status), body: { ...snapshot, idempotentReplay: true } };
  }

  private rehydrateTransaction(row: TransactionRow): WagerTransaction {
    return WagerTransaction.rehydrate({
      id: row.id, providerId: row.provider_id, externalTransactionId: row.external_transaction_id,
      idempotencyKey: row.idempotency_key, payloadHash: row.payload_hash, walletId: row.wallet_id,
      playerId: row.player_id, roundId: row.round_id, gameId: row.game_id, kind: row.kind,
      money: Money.from({ amount: row.amount, currency: row.currency }),
      ...(row.reference_external_transaction_id === null ? {} : { referenceExternalTransactionId: row.reference_external_transaction_id }),
      createdAt: asDate(row.created_at), status: row.status,
      ...(row.reference_transaction_id === null ? {} : { referenceTransactionId: row.reference_transaction_id }),
      ...(row.failure_code === null ? {} : { failureCode: row.failure_code }),
      ...(row.processed_at === null ? {} : { processedAt: asDate(row.processed_at) }),
    });
  }

  private async insertLedger(em: EntityManager, ledger: WalletLedgerEntry): Promise<void> {
    await query(em,
      `insert into wallet_ledger_entries
       (id, wallet_id, transaction_id, direction, amount, currency, balance_before, balance_after, created_at)
       values (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [ledger.id, ledger.walletId, ledger.transactionId, ledger.direction, ledger.money.toJSON().amount,
        ledger.money.currency, ledger.balanceBefore.toJSON().amount, ledger.balanceAfter.toJSON().amount, ledger.createdAt],
    );
  }

  private async enqueueEvent(em: EntityManager, event: WagerTransactionProcessed | WagerTransactionRejected | WagerTransactionPendingReference | WalletBalanceChanged): Promise<void> {
    const envelope = event.toJSON();
    await query(em,
      `insert into outbox_messages (id, aggregate_id, event_type, event_version, payload, occurred_at)
       values (?, ?, ?, ?, ?::jsonb, ?)`,
      [event.eventId, event.aggregateId, event.eventType, event.version, JSON.stringify(envelope), event.occurredAt],
    );
  }

  private moneyFromInput(props: MoneyProps): Money {
    try { return Money.from(props); }
    catch (error) { throw new UnprocessableEntityException({ failureCode: error instanceof DomainError ? error.code : 'INVALID_MONEY' }); }
  }
}

function validatePayload(payload: WagerBusinessPayload): WagerBusinessPayload {
  const required: Array<keyof WagerBusinessPayload> = ['providerId', 'externalTransactionId', 'playerId', 'walletId', 'roundId', 'gameId', 'kind', 'money'];
  if (!payload || typeof payload !== 'object' || required.some((field) => payload[field] === undefined)) {
    throw new UnprocessableEntityException({ failureCode: 'INVALID_PAYLOAD' });
  }
  if (!KINDS.has(payload.kind) || !UUID_PATTERN.test(payload.walletId)
    || typeof payload.playerId !== 'string' || payload.playerId.trim().length === 0) {
    throw new UnprocessableEntityException({ failureCode: 'INVALID_PAYLOAD' });
  }
  for (const field of ['providerId', 'externalTransactionId', 'roundId', 'gameId'] as const) {
    if (typeof payload[field] !== 'string' || payload[field].trim().length === 0 || payload[field].length > 255) {
      throw new UnprocessableEntityException({ failureCode: 'INVALID_PAYLOAD' });
    }
  }
  if (payload.referenceExternalTransactionId !== undefined
    && (typeof payload.referenceExternalTransactionId !== 'string' || payload.referenceExternalTransactionId.length === 0)) {
    throw new UnprocessableEntityException({ failureCode: 'INVALID_PAYLOAD' });
  }
  if (!payload.money || typeof payload.money.amount !== 'string' || typeof payload.money.currency !== 'string') {
    throw new UnprocessableEntityException({ failureCode: 'INVALID_MONEY' });
  }
  if ((payload.kind === WagerTransactionKind.Refund || payload.kind === WagerTransactionKind.Rollback)
    && !payload.referenceExternalTransactionId) throw new UnprocessableEntityException({ failureCode: 'INVALID_PAYLOAD' });
  return payload;
}

function statusCodeFor(status: WagerTransactionStatus): number {
  switch (status) {
    case WagerTransactionStatus.Processed: return 200;
    case WagerTransactionStatus.Rejected: return 422;
    case WagerTransactionStatus.Pending:
    case WagerTransactionStatus.PendingReference: return 202;
    case WagerTransactionStatus.Failed: return 503;
  }
}

function isReversal(kind: WagerTransactionKind): boolean {
  return kind === WagerTransactionKind.Refund || kind === WagerTransactionKind.Rollback;
}

function isUniqueViolation(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false;
  const candidate = error as { code?: unknown; cause?: { code?: unknown } };
  return candidate.code === '23505' || candidate.cause?.code === '23505';
}

function asDate(value: Date | string): Date {
  return value instanceof Date ? value : new Date(value);
}

function writeStructuredLog(event: string, fields: Record<string, string>): void {
  process.stdout.write(`${JSON.stringify({ timestamp: new Date().toISOString(), level: 'info', event, ...fields })}\n`);
}

function transactionView(row: TransactionRow): Record<string, unknown> {
  return {
    transactionId: row.id, providerId: row.provider_id, externalTransactionId: row.external_transaction_id,
    playerId: row.player_id, walletId: row.wallet_id, roundId: row.round_id, gameId: row.game_id,
    kind: row.kind, money: { amount: row.amount, currency: row.currency }, status: row.status,
    ...(row.reference_external_transaction_id === null ? {} : { referenceExternalTransactionId: row.reference_external_transaction_id }),
    ...(row.reference_transaction_id === null ? {} : { referenceTransactionId: row.reference_transaction_id }),
    ...(row.failure_code === null ? {} : { failureCode: row.failure_code }),
    createdAt: asDate(row.created_at).toISOString(),
    ...(row.processed_at === null ? {} : { processedAt: asDate(row.processed_at).toISOString() }),
  };
}

function encodeCursor(entrySequence: string): string {
  return Buffer.from(entrySequence, 'utf8').toString('base64url');
}

function decodeCursor(cursor: string): string {
  try {
    const decoded = Buffer.from(cursor, 'base64url').toString('utf8');
    if (!/^\d+$/.test(decoded)) throw new Error('Invalid cursor');
    return decoded;
  } catch {
    throw new UnprocessableEntityException({ failureCode: 'INVALID_CURSOR' });
  }
}

function query<T>(em: EntityManager, sql: string, params: unknown[] = []): Promise<T> {
  return em.getConnection().execute(sql, params, 'all', em.getTransactionContext()) as Promise<T>;
}
