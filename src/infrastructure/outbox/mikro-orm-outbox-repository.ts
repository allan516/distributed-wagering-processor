import { Inject, Injectable, Optional } from '@nestjs/common';
import { EntityManager, MikroORM } from '@mikro-orm/postgresql';
import { randomUUID } from 'node:crypto';
import type { ClaimedOutboxMessage, OutboxRepositoryPort } from './outbox-publisher-port';
import { MetricsService } from '../../observability/metrics.service';

interface OutboxRow {
  id: string;
  aggregate_id: string;
  payload: unknown;
  attempts: number | string;
  event_id: string;
}

@Injectable()
export class MikroOrmOutboxRepository implements OutboxRepositoryPort {
  constructor(private readonly orm: MikroORM, @Optional() @Inject(MetricsService) private readonly metrics?: MetricsService) {}

  async claimBatch(input: { ownerId: string; limit: number; leaseSeconds: number; now: Date }): Promise<readonly ClaimedOutboxMessage[]> {
    return this.orm.em.transactional(async (em) => {
      const lag = await query<Array<{ seconds: string | null }>>(em,
        `select extract(epoch from (now() - min(created_at)))::text as seconds
         from outbox_messages where published_at is null`);
      this.metrics?.set('outbox_lag_seconds', Number(lag[0]?.seconds ?? 0));
      const rows = await query<OutboxRow[]>(em,
        `select id, aggregate_id, payload, attempts, payload->>'eventId' as event_id
         from outbox_messages
         where published_at is null and next_attempt_at <= ? and (lease_until is null or lease_until <= ?)
         order by next_attempt_at asc, created_at asc, id asc
         limit ? for update skip locked`,
        [input.now, input.now, input.limit],
      );
      const claimed: ClaimedOutboxMessage[] = [];
      for (const row of rows) {
        const leaseToken = randomUUID();
        const leaseUntil = new Date(input.now.getTime() + input.leaseSeconds * 1_000);
        await query(em,
          `update outbox_messages set lease_token = ?, lease_until = ?, attempts = attempts + 1
           where id = ?`, [leaseToken, leaseUntil, row.id],
        );
        claimed.push({
          id: row.id,
          eventId: row.event_id,
          aggregateId: row.aggregate_id,
          payload: typeof row.payload === 'string' ? row.payload : JSON.stringify(row.payload),
          attempts: Number(row.attempts) + 1,
          leaseToken,
        });
      }
      return claimed;
    });
  }

  async markPublished(input: { id: string; leaseToken: string; publishedAt: Date }): Promise<void> {
    await this.orm.em.transactional(async (em) => {
      await query(em,
        `update outbox_messages set published_at = ?, lease_token = null, lease_until = null
         where id = ? and lease_token = ? and published_at is null`,
        [input.publishedAt, input.id, input.leaseToken],
      );
    });
  }

  async scheduleRetry(input: { id: string; leaseToken: string; nextAttemptAt: Date; errorCode: string }): Promise<void> {
    // `errorCode` is intentionally not persisted: external error details can carry secrets or payload data.
    void input.errorCode;
    this.metrics?.increment('sqs_retries_total', { source: 'outbox' });
    await this.orm.em.transactional(async (em) => {
      await query(em,
        `update outbox_messages set next_attempt_at = ?, lease_token = null, lease_until = null
         where id = ? and lease_token = ? and published_at is null`,
        [input.nextAttemptAt, input.id, input.leaseToken],
      );
    });
  }
}

function query<T>(em: EntityManager, sql: string, params: unknown[] = []): Promise<T> {
  return em.getConnection().execute(sql, params, 'all', em.getTransactionContext()) as Promise<T>;
}
