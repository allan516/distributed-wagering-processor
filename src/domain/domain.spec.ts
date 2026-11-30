import { describe, expect, it } from 'bun:test';
import { CurrencyMismatchError, InsufficientFundsError, InvalidLedgerEntryError, InvalidTransactionStateError } from './errors/domain-error';
import { LedgerDirection, WalletLedgerEntry } from './ledger/ledger-entry';
import { Money } from './money/money';
import { Wallet } from './wallet/wallet';
import { WagerTransaction, WagerTransactionKind, WagerTransactionStatus } from './wagering/wager-transaction';
import { WagerTransactionProcessed } from './events/wager-events';

const money = (amount: string, currency = 'BRL'): Money => Money.from({ amount, currency });

function transaction(
  kind: WagerTransactionKind,
  overrides: Partial<Parameters<typeof WagerTransaction.create>[0]> = {},
): WagerTransaction {
  return WagerTransaction.create({
    id: `tx-${kind}`, providerId: 'provider-a', externalTransactionId: `ext-${kind}`,
    idempotencyKey: `key-${kind}`, payloadHash: 'hash', walletId: 'wallet-a', playerId: 'player-a',
    roundId: 'round-a', gameId: 'game-a', kind, money: money('10.00'), createdAt: new Date('2026-01-01T00:00:00Z'),
    ...overrides,
  });
}

describe('Money', () => {
  it('uses exact minor units and serializes fixed scale', () => {
    expect(money('9999999999999999.99').add(money('0.01')).toJSON()).toEqual({ amount: '10000000000000000.00', currency: 'BRL' });
    expect(money('1.01').subtract(money('2.00')).toJSON()).toEqual({ amount: '-0.99', currency: 'BRL' });
    expect(money('3.50').negate().toString()).toBe('-3.50');
  });

  it.each(['', '-1.00', '1', '1.0', '1.000', '1e2', 'NaN', 'Infinity', '01.00'])('rejects malformed input %s', (amount) => {
    expect(() => money(amount)).toThrow();
  });

  it('rejects currency mismatch and invalid currency code shape', () => {
    expect(() => money('1.00').add(money('1.00', 'USD'))).toThrow(CurrencyMismatchError);
    expect(() => money('1.00', 'brl')).toThrow();
    expect(() => money('1.00', 'ZZZ')).toThrow();
  });

  it('rejects values beyond PostgreSQL numeric(38,2) precision and is frozen at runtime', () => {
    expect(() => money(`${'9'.repeat(37)}.00`)).toThrow();
    const value = money('1.00');
    expect(Object.isFrozen(value)).toBe(true);
    expect(() => { (value as unknown as { currency: string }).currency = 'USD'; }).toThrow();
  });
});

describe('Wallet', () => {
  it('debits and credits exactly, increments version only when balance changes', () => {
    const wallet = Wallet.open({ id: 'w', playerId: 'p', initialBalance: money('20.00'), at: new Date('2026-01-01T00:00:00Z') });
    const debit = wallet.debit(money('5.00'), new Date('2026-01-02T00:00:00Z'));
    expect(debit.balanceBefore.toString()).toBe('20.00');
    expect(debit.balanceAfter.toString()).toBe('15.00');
    expect(wallet.version).toBe(2);
    wallet.credit(money('0.00'));
    expect(wallet.version).toBe(2);
    wallet.credit(money('2.50'));
    expect(wallet.balance.toString()).toBe('17.50');
    expect(wallet.version).toBe(3);
  });

  it('keeps balance non-negative and enforces wallet currency', () => {
    const wallet = Wallet.open({ id: 'w', playerId: 'p', initialBalance: money('10.00') });
    expect(() => wallet.debit(money('10.01'))).toThrow(InsufficientFundsError);
    expect(() => wallet.credit(money('1.00', 'USD'))).toThrow(CurrencyMismatchError);
    expect(wallet.balance.toString()).toBe('10.00');
  });
});

describe('WalletLedgerEntry', () => {
  const props = {
    id: 'l', walletId: 'w', transactionId: 't', direction: LedgerDirection.Debit,
    money: money('5.00'), balanceBefore: money('10.00'), balanceAfter: money('5.00'), createdAt: new Date(),
  };
  it('creates a balanced immutable movement', () => {
    const entry = WalletLedgerEntry.create(props);
    expect(entry.isBalanced()).toBe(true);
    expect(Object.isFrozen(entry)).toBe(true);
    expect(() => { (entry as unknown as { direction: LedgerDirection }).direction = LedgerDirection.Credit; }).toThrow();
    const exposedDate = entry.createdAt;
    exposedDate.setTime(0);
    expect(entry.createdAt.getTime()).not.toBe(0);
  });
  it('rejects invalid arithmetic and negative amounts while allowing zero movements', () => {
    expect(() => WalletLedgerEntry.create({ ...props, balanceAfter: money('6.00') })).toThrow(InvalidLedgerEntryError);
    const zero = WalletLedgerEntry.create({ ...props, money: money('0.00'), balanceAfter: money('10.00') });
    expect(zero.isBalanced()).toBe(true);
    expect(() => WalletLedgerEntry.create({ ...props, money: money('1.00').negate() })).toThrow(InvalidLedgerEntryError);
  });
});

describe('WagerTransaction', () => {
  it('transitions pending to processed and keeps terminal states immutable', () => {
    const tx = transaction(WagerTransactionKind.Bet);
    tx.markProcessed(undefined, new Date());
    expect(tx.status).toBe(WagerTransactionStatus.Processed);
    expect(tx.isTerminal()).toBe(true);
    expect(() => tx.reject('INVALID_OPERATION')).toThrow(InvalidTransactionStateError);
  });

  it('moves missing reference operations to pending-reference and permits reprocessing', () => {
    const tx = transaction(WagerTransactionKind.Refund, { referenceExternalTransactionId: 'bet-1' });
    tx.markPendingReference();
    expect(tx.status).toBe(WagerTransactionStatus.PendingReference);
    tx.markPending();
    expect(tx.status).toBe(WagerTransactionStatus.Pending);
  });

  it('allows pending-reference work to reach a terminal rejected state', () => {
    const tx = transaction(WagerTransactionKind.Rollback, { referenceExternalTransactionId: 'bet-1' });
    tx.markPendingReference();
    tx.reject('REFERENCE_NOT_FOUND');
    expect(tx.status).toBe(WagerTransactionStatus.Rejected);
    expect(tx.failureCode).toBe('REFERENCE_NOT_FOUND');
  });

  it('validates reversal type, context, amount, and one reversal per kind', () => {
    const bet = transaction(WagerTransactionKind.Bet);
    bet.markProcessed(undefined, new Date());
    const refund = transaction(WagerTransactionKind.Refund, { referenceExternalTransactionId: 'ext-BET' });
    expect(refund.validateReference(bet)).toBeUndefined();
    expect(refund.validateReference(bet, [WagerTransactionKind.Refund])).toBe('REVERSAL_ALREADY_EXISTS');
    const mismatch = transaction(WagerTransactionKind.Refund, {
      referenceExternalTransactionId: 'ext-BET', money: money('9.00'),
    });
    expect(mismatch.validateReference(bet)).toBe('REFERENCE_AMOUNT_MISMATCH');
    const crossRound = transaction(WagerTransactionKind.Refund, {
      referenceExternalTransactionId: 'ext-BET', roundId: 'round-b',
    });
    expect(crossRound.validateReference(bet)).toBe('REFERENCE_CONTEXT_MISMATCH');
  });

  it('rejects a WIN reference whose business context does not match even when the round matches', () => {
    const bet = transaction(WagerTransactionKind.Bet, { playerId: 'other-player' });
    bet.markProcessed(undefined, new Date());
    const win = transaction(WagerTransactionKind.Win);
    expect(win.validateReference(bet)).toBe('REFERENCE_CONTEXT_MISMATCH');
  });

  it.each([
    ['providerId', 'other-provider'], ['playerId', 'other-player'], ['walletId', 'other-wallet'],
    ['roundId', 'other-round'], ['money', money('10.00', 'USD')],
  ] as const)('rejects a reference with mismatched %s', (field, value) => {
    const bet = transaction(WagerTransactionKind.Bet);
    bet.markProcessed(undefined, new Date());
    const refund = transaction(WagerTransactionKind.Refund, {
      referenceExternalTransactionId: bet.externalTransactionId, [field]: value,
    });
    expect(refund.validateReference(bet)).toBe('REFERENCE_CONTEXT_MISMATCH');
  });

  it('computes reverse ledger direction and handles LOSS without movement', () => {
    expect(transaction(WagerTransactionKind.Bet).ledgerDirectionFor()).toBe(LedgerDirection.Debit);
    expect(transaction(WagerTransactionKind.Loss).ledgerDirectionFor()).toBeUndefined();
    expect(transaction(WagerTransactionKind.Rollback, { referenceExternalTransactionId: 'bet-1' })
      .ledgerDirectionFor(transaction(WagerTransactionKind.Bet)))
      .toBe(LedgerDirection.Credit);
    expect(transaction(WagerTransactionKind.Rollback, { referenceExternalTransactionId: 'win-1' })
      .ledgerDirectionFor(transaction(WagerTransactionKind.Win)))
      .toBe(LedgerDirection.Debit);
  });

  it('compares payload hashes for idempotency replay', () => {
    const tx = transaction(WagerTransactionKind.Bet);
    expect(tx.matchesPayload('hash')).toBe(true);
    expect(tx.matchesPayload('different')).toBe(false);
  });
});

describe('integration event envelope', () => {
  it('serializes stable event metadata and ISO timestamp', () => {
    const occurredAt = new Date('2026-01-01T00:00:00Z');
    const event = new WagerTransactionProcessed({
      aggregateId: 'wallet-a', context: { eventId: 'event-1', correlationId: 'corr-1', occurredAt },
      data: { transactionId: 'tx-1', providerId: 'provider-a', externalTransactionId: 'ext-1',
        status: WagerTransactionStatus.Processed, money: money('1.00').toJSON() },
    });
    expect(event.toJSON()).toMatchObject({ eventType: 'WagerTransactionProcessed', version: 1,
      occurredAt: '2026-01-01T00:00:00.000Z', aggregateId: 'wallet-a' });
  });
});
