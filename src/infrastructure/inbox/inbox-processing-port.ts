/**
 * Adapter boundary for the application use case.
 *
 * `process` must persist the inbox record and every operation-side effect in
 * one SQL transaction. It resolves only after commit. A durable business
 * outcome (processed, rejected, or pending reference) returns `ack`; transient
 * failures return `retry`; permanent failures return `dead-letter` and must
 * already have been recorded as FAILED when they can be associated with an
 * operation.
 */
export interface InboxDelivery {
  readonly consumerName: string;
  readonly messageId: string;
  readonly body: string;
  readonly receivedCount: number;
  readonly receiptHandle: string;
}

export type InboxProcessingResult =
  | { readonly disposition: 'ack' }
  | { readonly disposition: 'retry'; readonly retryAfterSeconds?: number }
  | { readonly disposition: 'dead-letter'; readonly retryAfterSeconds?: number };

export interface InboxProcessingPort {
  process(delivery: InboxDelivery): Promise<InboxProcessingResult>;
}
