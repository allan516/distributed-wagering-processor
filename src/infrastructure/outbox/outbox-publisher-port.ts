/** Persisted outbox record claimed under a short database lease. */
export interface ClaimedOutboxMessage {
  readonly id: string;
  readonly eventId: string;
  readonly aggregateId: string;
  readonly payload: string;
  readonly attempts: number;
  readonly leaseToken: string;
}

/**
 * Application/persistence boundary. Implementations must claim with a
 * transaction + `FOR UPDATE SKIP LOCKED`, persist a lease, and condition all
 * state updates on the lease token. The lease must expire for crash recovery.
 */
export interface OutboxRepositoryPort {
  claimBatch(input: {
    readonly ownerId: string;
    readonly limit: number;
    readonly leaseSeconds: number;
    readonly now: Date;
  }): Promise<readonly ClaimedOutboxMessage[]>;
  markPublished(input: { readonly id: string; readonly leaseToken: string; readonly publishedAt: Date }): Promise<void>;
  scheduleRetry(input: {
    readonly id: string;
    readonly leaseToken: string;
    readonly nextAttemptAt: Date;
    readonly errorCode: string;
  }): Promise<void>;
}
