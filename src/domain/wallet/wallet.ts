import { InsufficientFundsError, CurrencyMismatchError } from '../errors/domain-error';
import { Money } from '../money/money';

export interface WalletState {
  readonly id: string;
  readonly playerId: string;
  readonly currency: string;
  readonly balance: Money;
  readonly version: number;
  readonly createdAt: Date;
  readonly updatedAt: Date;
}

export class Wallet {
  private constructor(
    public readonly id: string,
    public readonly playerId: string,
    public readonly currency: string,
    private _balance: Money,
    private _version: number,
    public readonly createdAt: Date,
    private _updatedAt: Date,
  ) {}

  static open(props: { id: string; playerId: string; initialBalance: Money; at?: Date }): Wallet {
    if (!props.id || !props.playerId) throw new TypeError('Wallet id and playerId are required');
    if (props.initialBalance.isNegative()) throw new RangeError('Initial balance cannot be negative');
    const at = props.at ? new Date(props.at) : new Date();
    return new Wallet(props.id, props.playerId, props.initialBalance.currency, props.initialBalance, 1, at, at);
  }

  static rehydrate(state: WalletState): Wallet {
    return new Wallet(state.id, state.playerId, state.currency, state.balance, state.version,
      new Date(state.createdAt), new Date(state.updatedAt));
  }

  get balance(): Money { return this._balance; }
  get version(): number { return this._version; }
  get updatedAt(): Date { return new Date(this._updatedAt); }

  debit(money: Money, at = new Date()): { balanceBefore: Money; balanceAfter: Money } {
    this.assertSameCurrency(money);
    if (money.isNegative()) throw new RangeError('Debit amount cannot be negative');
    if (money.isZero()) return { balanceBefore: this._balance, balanceAfter: this._balance };
    if (money.isLessThan(this._balance) === false && !money.equals(this._balance)) throw new InsufficientFundsError();
    const next = this._balance.subtract(money);
    if (next.isNegative()) throw new InsufficientFundsError();
    const before = this._balance;
    this.applyBalance(next, at);
    return { balanceBefore: before, balanceAfter: next };
  }

  credit(money: Money, at = new Date()): { balanceBefore: Money; balanceAfter: Money } {
    this.assertSameCurrency(money);
    if (money.isNegative()) throw new RangeError('Credit amount cannot be negative');
    const before = this._balance;
    const next = before.add(money);
    if (!money.isZero()) this.applyBalance(next, at);
    return { balanceBefore: before, balanceAfter: next };
  }

  private applyBalance(balance: Money, at: Date): void {
    this._balance = balance;
    this._version += 1;
    this._updatedAt = new Date(at);
  }

  private assertSameCurrency(money: Money): void {
    if (money.currency !== this.currency) throw new CurrencyMismatchError(this.currency, money.currency);
  }
}
