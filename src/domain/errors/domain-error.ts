export class DomainError extends Error {
  constructor(
    message: string,
    public readonly code: string,
  ) {
    super(message);
    this.name = new.target.name;
  }
}

export class InvalidMoneyError extends DomainError {
  constructor(message: string, code = 'INVALID_MONEY') {
    super(message, code);
  }
}

export class CurrencyMismatchError extends DomainError {
  constructor(expected: string, received: string) {
    super(`Currency mismatch: expected ${expected}, received ${received}`, 'CURRENCY_MISMATCH');
  }
}

export class InvalidTransactionStateError extends DomainError {
  constructor(status: string, transition: string) {
    super(`Cannot transition transaction from ${status} using ${transition}`, 'INVALID_TRANSACTION_STATE');
  }
}

export class InsufficientFundsError extends DomainError {
  constructor() {
    super('Wallet balance is insufficient', 'INSUFFICIENT_FUNDS');
  }
}

export class InvalidLedgerEntryError extends DomainError {
  constructor(message: string) {
    super(message, 'INVALID_LEDGER_ENTRY');
  }
}
