import { IntegrationEvent, IntegrationEventProps } from './integration-event';
import { LedgerDirection } from '../ledger/ledger-entry';
import { MoneyProps } from '../money/money';
import { FailureCode, WagerTransactionStatus } from '../wagering/wager-transaction';

export interface EventContext { readonly eventId: string; readonly correlationId: string; readonly causationId?: string; readonly occurredAt: Date }
interface EventProps<T> extends Omit<IntegrationEventProps<T>, 'eventId' | 'correlationId' | 'causationId' | 'occurredAt'> { readonly context: EventContext }

export interface WagerTransactionResultData {
  readonly transactionId: string;
  readonly providerId?: string;
  readonly externalTransactionId?: string;
  readonly status: WagerTransactionStatus;
  readonly money: MoneyProps;
  readonly balance?: MoneyProps;
  readonly failureCode?: FailureCode;
}

export class WagerTransactionProcessed extends IntegrationEvent<WagerTransactionResultData> {
  readonly eventType = 'WagerTransactionProcessed';
  readonly version = 1;
  constructor(props: EventProps<WagerTransactionResultData>) {
    super({ ...props.context, aggregateId: props.aggregateId, data: props.data });
  }
}

export class WagerTransactionRejected extends IntegrationEvent<WagerTransactionResultData> {
  readonly eventType = 'WagerTransactionRejected';
  readonly version = 1;
  constructor(props: EventProps<WagerTransactionResultData>) {
    super({ ...props.context, aggregateId: props.aggregateId, data: props.data });
  }
}

export class WagerTransactionPendingReference extends IntegrationEvent<WagerTransactionResultData> {
  readonly eventType = 'WagerTransactionPendingReference';
  readonly version = 1;
  constructor(props: EventProps<WagerTransactionResultData>) {
    super({ ...props.context, aggregateId: props.aggregateId, data: props.data });
  }
}

export interface WalletBalanceChangedData {
  readonly walletId: string;
  readonly transactionId: string;
  readonly direction: LedgerDirection;
  readonly money: MoneyProps;
  readonly balanceBefore: MoneyProps;
  readonly balanceAfter: MoneyProps;
  readonly walletVersion: number;
}

export class WalletBalanceChanged extends IntegrationEvent<WalletBalanceChangedData> {
  readonly eventType = 'WalletBalanceChanged';
  readonly version = 1;
  constructor(props: EventProps<WalletBalanceChangedData>) {
    super({ ...props.context, aggregateId: props.aggregateId, data: props.data });
  }
}
