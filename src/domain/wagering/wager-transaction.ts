import { InvalidTransactionStateError } from '../errors/domain-error';
import { LedgerDirection } from '../ledger/ledger-entry';
import { Money } from '../money/money';

export enum WagerTransactionKind {
  Opening = 'OPENING', Bet = 'BET', Win = 'WIN', Loss = 'LOSS', Refund = 'REFUND', Rollback = 'ROLLBACK',
}

export enum WagerTransactionStatus {
  Pending = 'PENDING', PendingReference = 'PENDING_REFERENCE', Processed = 'PROCESSED',
  Rejected = 'REJECTED', Failed = 'FAILED',
}

export type FailureCode =
  | 'INSUFFICIENT_FUNDS' | 'REVERSAL_INSUFFICIENT_FUNDS' | 'REFERENCE_NOT_FOUND'
  | 'REFERENCE_KIND_INVALID' | 'REFERENCE_CONTEXT_MISMATCH' | 'REFERENCE_AMOUNT_MISMATCH'
  | 'REVERSAL_ALREADY_EXISTS' | 'INVALID_OPERATION' | 'WALLET_NOT_FOUND'
  | 'PLAYER_WALLET_MISMATCH' | 'CURRENCY_MISMATCH' | 'BALANCE_LIMIT_EXCEEDED'
  | 'PERMANENT_PROCESSING_FAILURE';

export interface CreateWagerTransactionProps {
  readonly id: string;
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly idempotencyKey: string;
  readonly payloadHash: string;
  readonly walletId: string;
  readonly playerId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: WagerTransactionKind;
  readonly money: Money;
  readonly referenceExternalTransactionId?: string;
  readonly createdAt: Date;
}

export interface WagerTransactionState extends CreateWagerTransactionProps {
  readonly status: WagerTransactionStatus;
  readonly referenceTransactionId?: string;
  readonly failureCode?: FailureCode;
  readonly processedAt?: Date;
}

export class WagerTransaction {
  private constructor(
    public readonly id: string,
    public readonly providerId: string,
    public readonly externalTransactionId: string,
    public readonly idempotencyKey: string,
    public readonly payloadHash: string,
    public readonly walletId: string,
    public readonly playerId: string,
    public readonly roundId: string,
    public readonly gameId: string,
    public readonly kind: WagerTransactionKind,
    public readonly money: Money,
    public readonly referenceExternalTransactionId: string | undefined,
    public readonly createdAt: Date,
    private _status: WagerTransactionStatus,
    private _referenceTransactionId?: string,
    private _failureCode?: FailureCode,
    private _processedAt?: Date,
  ) {}

  static create(props: CreateWagerTransactionProps): WagerTransaction {
    if (!Object.values(WagerTransactionKind).includes(props.kind)) throw new TypeError('Unknown transaction kind');
    if (!props.id || !props.providerId || !props.externalTransactionId || !props.idempotencyKey || !props.payloadHash) {
      throw new TypeError('Transaction identity fields are required');
    }
    if (props.money.isNegative()) throw new RangeError('Transaction amount cannot be negative');
    const requiresReference = props.kind === WagerTransactionKind.Refund || props.kind === WagerTransactionKind.Rollback;
    if (requiresReference && !props.referenceExternalTransactionId) {
      throw new TypeError(`${props.kind} requires referenceExternalTransactionId`);
    }
    const validInitialKinds = [WagerTransactionKind.Opening, WagerTransactionKind.Bet, WagerTransactionKind.Win,
      WagerTransactionKind.Loss, WagerTransactionKind.Refund, WagerTransactionKind.Rollback];
    if (!validInitialKinds.includes(props.kind)) throw new TypeError('Unsupported transaction kind');
    return new WagerTransaction(props.id, props.providerId, props.externalTransactionId, props.idempotencyKey,
      props.payloadHash, props.walletId, props.playerId, props.roundId, props.gameId, props.kind, props.money,
      props.referenceExternalTransactionId, new Date(props.createdAt), WagerTransactionStatus.Pending);
  }

  static rehydrate(state: WagerTransactionState): WagerTransaction {
    return new WagerTransaction(state.id, state.providerId, state.externalTransactionId, state.idempotencyKey,
      state.payloadHash, state.walletId, state.playerId, state.roundId, state.gameId, state.kind, state.money,
      state.referenceExternalTransactionId, new Date(state.createdAt), state.status,
      state.referenceTransactionId, state.failureCode, state.processedAt ? new Date(state.processedAt) : undefined);
  }

  get status(): WagerTransactionStatus { return this._status; }
  get referenceTransactionId(): string | undefined { return this._referenceTransactionId; }
  get failureCode(): FailureCode | undefined { return this._failureCode; }
  get processedAt(): Date | undefined { return this._processedAt ? new Date(this._processedAt) : undefined; }

  markProcessed(referenceTransactionId: string | undefined, at: Date): void {
    this.assertPending('markProcessed');
    this._status = WagerTransactionStatus.Processed;
    this._referenceTransactionId = referenceTransactionId;
    this._processedAt = new Date(at);
  }

  markPendingReference(): void {
    this.assertPending('markPendingReference');
    if (!this.requiresReference()) throw new TypeError('Only reference-dependent operations can wait for a reference');
    this._status = WagerTransactionStatus.PendingReference;
  }

  markPending(): void {
    if (this._status !== WagerTransactionStatus.PendingReference) {
      throw new InvalidTransactionStateError(this._status, 'markPending');
    }
    this._status = WagerTransactionStatus.Pending;
  }

  reject(code: FailureCode): void {
    this.assertNonTerminal('reject');
    this._status = WagerTransactionStatus.Rejected;
    this._failureCode = code;
  }

  fail(code: FailureCode): void {
    this.assertNonTerminal('fail');
    this._status = WagerTransactionStatus.Failed;
    this._failureCode = code;
  }

  isTerminal(): boolean {
    return this._status === WagerTransactionStatus.Processed || this._status === WagerTransactionStatus.Rejected
      || this._status === WagerTransactionStatus.Failed;
  }

  affectsBalance(): boolean { return this.kind !== WagerTransactionKind.Loss; }
  requiresReference(): boolean { return this.kind === WagerTransactionKind.Refund || this.kind === WagerTransactionKind.Rollback; }
  matchesPayload(payloadHash: string): boolean { return this.payloadHash === payloadHash; }

  /** Returns a stable rejection reason, or undefined when the reference is valid. */
  validateReference(reference: WagerTransaction, alreadyReversedKinds: readonly WagerTransactionKind[] = []): FailureCode | undefined {
    if (reference.providerId !== this.providerId || reference.playerId !== this.playerId
      || reference.walletId !== this.walletId || reference.money.currency !== this.money.currency
      || reference.roundId !== this.roundId) return 'REFERENCE_CONTEXT_MISMATCH';
    if (this.kind === WagerTransactionKind.Win) {
      if (reference.kind !== WagerTransactionKind.Bet) return 'REFERENCE_KIND_INVALID';
      return undefined;
    }
    if (!this.requiresReference()) return undefined;
    if (reference.status !== WagerTransactionStatus.Processed) return 'REFERENCE_KIND_INVALID';

    const allowed = this.kind === WagerTransactionKind.Refund
      ? [WagerTransactionKind.Bet]
      : [WagerTransactionKind.Bet, WagerTransactionKind.Win, WagerTransactionKind.Refund];
    if (!allowed.includes(reference.kind)) return 'REFERENCE_KIND_INVALID';
    if (!reference.money.equals(this.money)) return 'REFERENCE_AMOUNT_MISMATCH';
    if (alreadyReversedKinds.includes(this.kind)) return 'REVERSAL_ALREADY_EXISTS';
    return undefined;
  }

  ledgerDirectionFor(reference?: WagerTransaction): LedgerDirection | undefined {
    switch (this.kind) {
      case WagerTransactionKind.Opening:
      case WagerTransactionKind.Win:
      case WagerTransactionKind.Refund:
        return LedgerDirection.Credit;
      case WagerTransactionKind.Bet:
        return LedgerDirection.Debit;
      case WagerTransactionKind.Loss:
        return undefined;
      case WagerTransactionKind.Rollback:
        if (!reference) throw new TypeError('ROLLBACK requires a resolved reference to determine ledger direction');
        if (reference.kind === WagerTransactionKind.Bet) return LedgerDirection.Credit;
        if (reference.kind === WagerTransactionKind.Win || reference.kind === WagerTransactionKind.Refund) return LedgerDirection.Debit;
        throw new TypeError('ROLLBACK reference kind is invalid');
    }
  }

  private assertPending(transition: string): void {
    if (this._status !== WagerTransactionStatus.Pending) throw new InvalidTransactionStateError(this._status, transition);
  }

  private assertNonTerminal(transition: string): void {
    if (this.isTerminal()) throw new InvalidTransactionStateError(this._status, transition);
  }
}
