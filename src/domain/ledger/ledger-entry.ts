import { InvalidLedgerEntryError } from '../errors/domain-error';
import { Money } from '../money/money';

export enum LedgerDirection { Debit = 'DEBIT', Credit = 'CREDIT' }

export interface CreateLedgerEntryProps {
  readonly id: string;
  readonly walletId: string;
  readonly transactionId: string;
  readonly direction: LedgerDirection;
  readonly money: Money;
  readonly balanceBefore: Money;
  readonly balanceAfter: Money;
  readonly createdAt: Date;
}

export interface LedgerEntryState extends CreateLedgerEntryProps {}

export class WalletLedgerEntry {
  private readonly createdAtValue: Date;

  private constructor(
    public readonly id: string,
    public readonly walletId: string,
    public readonly transactionId: string,
    public readonly direction: LedgerDirection,
    public readonly money: Money,
    public readonly balanceBefore: Money,
    public readonly balanceAfter: Money,
    createdAt: Date,
  ) {
    this.createdAtValue = new Date(createdAt);
    Object.freeze(this);
  }

  get createdAt(): Date { return new Date(this.createdAtValue); }

  static create(props: CreateLedgerEntryProps): WalletLedgerEntry {
    if (props.money.isNegative()) throw new InvalidLedgerEntryError('Ledger amount cannot be negative');
    const expected = props.direction === LedgerDirection.Credit
      ? props.balanceBefore.add(props.money)
      : props.balanceBefore.subtract(props.money);
    if (!expected.equals(props.balanceAfter)) throw new InvalidLedgerEntryError('Ledger balance arithmetic is invalid');
    if (props.balanceAfter.isNegative()) throw new InvalidLedgerEntryError('Ledger cannot produce a negative balance');
    return new WalletLedgerEntry(props.id, props.walletId, props.transactionId, props.direction, props.money,
      props.balanceBefore, props.balanceAfter, new Date(props.createdAt));
  }

  static rehydrate(state: LedgerEntryState): WalletLedgerEntry {
    return new WalletLedgerEntry(state.id, state.walletId, state.transactionId, state.direction, state.money,
      state.balanceBefore, state.balanceAfter, new Date(state.createdAt));
  }

  isBalanced(): boolean {
    const expected = this.direction === LedgerDirection.Credit
      ? this.balanceBefore.add(this.money)
      : this.balanceBefore.subtract(this.money);
    return expected.equals(this.balanceAfter);
  }
}
