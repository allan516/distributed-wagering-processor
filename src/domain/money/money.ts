import { CurrencyMismatchError, InvalidMoneyError } from '../errors/domain-error';

export interface MoneyProps {
  readonly amount: string;
  readonly currency: string;
}

const AMOUNT_PATTERN = /^(0|[1-9]\d*)\.\d{2}$/;
const CURRENCY_PATTERN = /^[A-Z]{3}$/;
const MAX_CENTS = 10n ** 38n - 1n;
const supportedValuesOf = (Intl as typeof Intl & { supportedValuesOf?: (key: 'currency') => string[] }).supportedValuesOf;
const ISO_4217_CODES = supportedValuesOf ? new Set(supportedValuesOf('currency')) : undefined;

/** Exact immutable money represented internally as integer minor units. */
export class Money {
  private constructor(
    private readonly cents: bigint,
    public readonly currency: string,
  ) {
    Object.freeze(this);
  }

  static from(props: MoneyProps): Money {
    if (!CURRENCY_PATTERN.test(props.currency) || (ISO_4217_CODES && !ISO_4217_CODES.has(props.currency))) {
      throw new InvalidMoneyError('Currency must be a supported ISO-4217 code');
    }
    if (!AMOUNT_PATTERN.test(props.amount)) {
      throw new InvalidMoneyError('Amount must be a non-negative decimal string with exactly two places');
    }
    const [whole = '', fraction = ''] = props.amount.split('.');
    const cents = BigInt(whole) * 100n + BigInt(fraction);
    if (cents > MAX_CENTS) throw new InvalidMoneyError('Amount exceeds supported precision', 'MONEY_OVERFLOW');
    return new Money(cents, props.currency);
  }

  static zero(currency: string): Money {
    return Money.from({ amount: '0.00', currency });
  }

  add(other: Money): Money {
    this.assertSameCurrency(other);
    return Money.fromCents(this.cents + other.cents, this.currency);
  }

  subtract(other: Money): Money {
    this.assertSameCurrency(other);
    return Money.fromCents(this.cents - other.cents, this.currency);
  }

  negate(): Money {
    return Money.fromCents(-this.cents, this.currency);
  }

  isZero(): boolean { return this.cents === 0n; }
  isPositive(): boolean { return this.cents > 0n; }
  isNegative(): boolean { return this.cents < 0n; }

  isLessThan(other: Money): boolean {
    this.assertSameCurrency(other);
    return this.cents < other.cents;
  }

  equals(other: Money): boolean {
    this.assertSameCurrency(other);
    return this.cents === other.cents;
  }

  toJSON(): MoneyProps {
    const absolute = this.cents < 0n ? -this.cents : this.cents;
    const whole = absolute / 100n;
    const fraction = (absolute % 100n).toString().padStart(2, '0');
    return { amount: `${this.cents < 0n ? '-' : ''}${whole}.${fraction}`, currency: this.currency };
  }

  toString(): string { return this.toJSON().amount; }

  /** Domain helper used for comparisons and checked persistence boundaries. */
  toMinorUnits(): bigint { return this.cents; }

  private static fromCents(cents: bigint, currency: string): Money {
    const absolute = cents < 0n ? -cents : cents;
    if (absolute > MAX_CENTS) throw new InvalidMoneyError('Amount exceeds supported precision', 'MONEY_OVERFLOW');
    return new Money(cents, currency);
  }

  private assertSameCurrency(other: Money): void {
    if (this.currency !== other.currency) throw new CurrencyMismatchError(this.currency, other.currency);
  }
}
