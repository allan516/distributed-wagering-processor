import { HttpException, Inject, Injectable, Optional } from '@nestjs/common';
import { EntityManager, MikroORM } from '@mikro-orm/postgresql';
import { createHash } from 'node:crypto';
import type { WagerBusinessPayload } from '../../application/wagering/canonical-payload';
import { SubmissionResult, WageringService } from '../../application/wagering/wagering.service';
import { MetricsService } from '../../observability/metrics.service';
import type { InboxDelivery, InboxProcessingPort, InboxProcessingResult } from './inbox-processing-port';

interface WagerRequestEnvelope {
  messageId: string;
  type: 'WagerTransactionRequested';
  occurredAt: string;
  data: WagerBusinessPayload & { idempotencyKey: string };
}

@Injectable()
export class MikroOrmInboxProcessingAdapter implements InboxProcessingPort {
  constructor(
    private readonly orm: MikroORM,
    private readonly wagering: WageringService,
    @Optional() @Inject(MetricsService) private readonly metrics?: MetricsService,
  ) {}

  async process(delivery: InboxDelivery): Promise<InboxProcessingResult> {
    const startedAt = Date.now();
    let envelope: WagerRequestEnvelope;
    let payloadHash: string;
    try {
      envelope = parseEnvelope(delivery.body, delivery.messageId);
      payloadHash = hashCanonical(envelope);
    } catch {
      writeStructuredLog('sqs_message_invalid', { messageId: delivery.messageId, disposition: 'dead-letter' });
      return { disposition: 'dead-letter' };
    }

    try {
      let submission: SubmissionResult | undefined;
      let duplicateInbox = false;
      const result = await this.orm.em.transactional(async (em) => {
        const inserted = await query<Array<{ message_id: string }>>(em,
          `insert into inbox_messages (consumer_name, message_id, payload_hash, received_at)
           values (?, ?, ?, now()) on conflict (consumer_name, message_id) do nothing returning message_id`,
          [delivery.consumerName, delivery.messageId, payloadHash],
        );
        if (inserted.length === 0) {
          const prior = await query<Array<{ payload_hash: string; processed_at: Date | null; transaction_id: string | null }>>(em,
            `select payload_hash, processed_at, transaction_id from inbox_messages where consumer_name = ? and message_id = ?`,
            [delivery.consumerName, delivery.messageId],
          );
          const priorMessage = prior[0];
          if (!priorMessage || priorMessage.payload_hash !== payloadHash) return { disposition: 'dead-letter' } as const;
          if (priorMessage.processed_at) {
            duplicateInbox = true;
            return { disposition: 'ack' } as const;
          }
          if (priorMessage.transaction_id) {
            const failed = await query<Array<{ status: string }>>(em,
              'select status from wager_transactions where id = ?', [priorMessage.transaction_id]);
            if (failed[0]?.status === 'FAILED') {
              return { disposition: 'dead-letter' } as const;
            }
          }
        }

        submission = await this.wagering.submit(
          envelope.data, envelope.data.idempotencyKey, delivery.messageId, em,
        );
        await query(em,
          `update inbox_messages set processed_at = now(), transaction_id = ?
           where consumer_name = ? and message_id = ?`,
          [submission.body.transactionId, delivery.consumerName, delivery.messageId],
        );
        return { disposition: 'ack' } as const;
      });
      if (result.disposition === 'ack' && duplicateInbox) {
        this.metrics?.increment('wager_idempotency_duplicates_total');
      } else if (result.disposition === 'ack' && submission) {
        this.wagering.recordCommittedSqsSubmission(
          envelope.data, submission, delivery.messageId, (Date.now() - startedAt) / 1_000,
        );
      }
      return result;
    } catch (error) {
      if (isPermanentPayloadOrConflictError(error)) {
        writeStructuredLog('sqs_message_permanent_failure', {
          messageId: delivery.messageId, providerId: envelope.data.providerId,
          walletId: envelope.data.walletId, disposition: 'dead-letter',
        });
        return { disposition: 'dead-letter' };
      }
      if (isPermanentInfrastructureFailure(error)) {
        try {
          await this.wagering.recordPermanentSqsFailure({
            payload: envelope.data, idempotencyKey: envelope.data.idempotencyKey,
            consumerName: delivery.consumerName, messageId: delivery.messageId, inboxPayloadHash: payloadHash,
          });
          writeStructuredLog('wager_sqs_failed', {
            messageId: delivery.messageId, transactionId: 'audit-recorded',
            walletId: envelope.data.walletId, providerId: envelope.data.providerId, status: 'FAILED',
          });
          return { disposition: 'dead-letter' };
        } catch {
          return { disposition: 'retry', retryAfterSeconds: 5 };
        }
      }
      return { disposition: 'retry', retryAfterSeconds: 2 };
    }
  }
}

function parseEnvelope(body: string, expectedMessageId: string): WagerRequestEnvelope {
  const parsed: unknown = JSON.parse(body);
  if (!isObject(parsed) || parsed.type !== 'WagerTransactionRequested'
    || parsed.messageId !== expectedMessageId || typeof parsed.occurredAt !== 'string'
    || !isObject(parsed.data) || typeof parsed.data.idempotencyKey !== 'string') {
    throw new Error('Invalid wager message envelope');
  }
  return parsed as unknown as WagerRequestEnvelope;
}

function hashCanonical(value: unknown): string {
  return createHash('sha256').update(canonical(value)).digest('hex');
}

function canonical(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  const record = value as Record<string, unknown>;
  return `{${Object.keys(record).sort().map((key) => `${JSON.stringify(key)}:${canonical(record[key])}`).join(',')}}`;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isPermanentPayloadOrConflictError(error: unknown): boolean {
  if (error instanceof HttpException) return [400, 404, 409, 422].includes(error.getStatus());
  if (typeof error !== 'object' || error === null) return false;
  const value = error as { status?: number; statusCode?: number };
  return [400, 409, 422].includes(value.status ?? value.statusCode ?? 0);
}

function isPermanentInfrastructureFailure(error: unknown): boolean {
  const code = databaseErrorCode(error);
  return code.startsWith('23') || code.startsWith('22') || code === '0A000';
}

function databaseErrorCode(error: unknown): string {
  if (typeof error !== 'object' || error === null) return '';
  const value = error as { code?: unknown; cause?: { code?: unknown }; driverException?: { code?: unknown } };
  const code = value.code ?? value.cause?.code ?? value.driverException?.code;
  return typeof code === 'string' ? code : '';
}

function query<T>(em: EntityManager, sql: string, params: unknown[] = []): Promise<T> {
  return em.getConnection().execute(sql, params, 'all', em.getTransactionContext()) as Promise<T>;
}

function writeStructuredLog(event: string, fields: Record<string, string>): void {
  process.stdout.write(`${JSON.stringify({ timestamp: new Date().toISOString(), level: 'info', event, ...fields })}\n`);
}
