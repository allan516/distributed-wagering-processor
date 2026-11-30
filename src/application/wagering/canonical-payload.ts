import { createHash } from 'node:crypto';
import type { MoneyProps } from '../../domain/money/money';
import type { WagerTransactionKind } from '../../domain/wagering/wager-transaction';

export interface WagerBusinessPayload {
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly playerId: string;
  readonly walletId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerTransactionKind;
  readonly money: MoneyProps;
  readonly referenceExternalTransactionId?: string;
}

function canonical(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  const record = value as Record<string, unknown>;
  const members = Object.keys(record).sort().map((key) => `${JSON.stringify(key)}:${canonical(record[key])}`);
  return `{${members.join(',')}}`;
}

/** SHA-256 over business fields only; transport headers and message metadata are excluded. */
export function hashWagerPayload(payload: WagerBusinessPayload): string {
  const normalized = {
    providerId: payload.providerId,
    externalTransactionId: payload.externalTransactionId,
    playerId: payload.playerId,
    walletId: payload.walletId,
    roundId: payload.roundId,
    gameId: payload.gameId,
    kind: payload.kind,
    money: { amount: payload.money.amount, currency: payload.money.currency },
    ...(payload.referenceExternalTransactionId === undefined
      ? {} : { referenceExternalTransactionId: payload.referenceExternalTransactionId }),
  };
  return createHash('sha256').update(canonical(normalized)).digest('hex');
}
