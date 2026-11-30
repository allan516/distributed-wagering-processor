import { Logger, type OnApplicationShutdown } from '@nestjs/common';
import type { SqsOutboxPublisher } from './sqs-outbox-publisher';
import type { OutboxRepositoryPort } from './outbox-publisher-port';

export interface OutboxWorkerOptions {
  readonly ownerId?: string;
  readonly batchSize?: number;
  readonly pollIntervalMs?: number;
  readonly leaseSeconds?: number;
  readonly retryBaseSeconds?: number;
  readonly retryMaxSeconds?: number;
}

/** Multi-instance publisher loop; network send is always outside the SQL claim. */
export class OutboxPublisherWorker implements OnApplicationShutdown {
  private readonly logger = new Logger(OutboxPublisherWorker.name);
  private readonly ownerId: string;
  private readonly options: Required<Omit<OutboxWorkerOptions, 'ownerId'>>;
  private running = false;
  private loopPromise: Promise<void> | undefined;

  constructor(
    private readonly repository: OutboxRepositoryPort,
    private readonly publisher: SqsOutboxPublisher,
    options: OutboxWorkerOptions = {},
  ) {
    this.ownerId = options.ownerId ?? crypto.randomUUID();
    this.options = {
      batchSize: options.batchSize ?? 20,
      pollIntervalMs: options.pollIntervalMs ?? 1000,
      leaseSeconds: options.leaseSeconds ?? 60,
      retryBaseSeconds: options.retryBaseSeconds ?? 2,
      retryMaxSeconds: options.retryMaxSeconds ?? 300,
    };
  }

  /** Start one publisher loop. Calling start twice is a no-op. */
  start(): Promise<void> {
    if (this.loopPromise) return this.loopPromise;
    this.running = true;
    this.loopPromise = this.publishUntilStopped().finally(() => {
      this.running = false;
      this.loopPromise = undefined;
    });
    return this.loopPromise;
  }

  /** Stop claiming work; wait for the currently claimed batch to settle. */
  async stop(): Promise<void> {
    this.running = false;
    await this.loopPromise;
  }

  onApplicationShutdown(): Promise<void> {
    return this.stop();
  }

  private async publishUntilStopped(): Promise<void> {
    while (this.running) {
      try {
        const now = new Date();
        const messages = await this.repository.claimBatch({
          ownerId: this.ownerId,
          limit: this.options.batchSize,
          leaseSeconds: this.options.leaseSeconds,
          now,
        });
        if (messages.length === 0) {
          await delay(this.options.pollIntervalMs);
          continue;
        }
        await Promise.all(messages.map((message) => this.publishOne(message)));
      } catch (error) {
        this.logger.error(`Outbox claim failed; worker will retry: ${safeErrorName(error)}`);
        await delay(this.options.pollIntervalMs);
      }
    }
  }

  private async publishOne(message: Parameters<SqsOutboxPublisher['publish']>[0]): Promise<void> {
    try {
      await this.publisher.publish(message);
      await this.repository.markPublished({
        id: message.id,
        leaseToken: message.leaseToken,
        publishedAt: new Date(),
      });
    } catch (error) {
      // If send succeeded but marking failed, retry may publish a duplicate.
      // The stable eventId and downstream Inbox make this at-least-once safe.
      try {
        await this.repository.scheduleRetry({
          id: message.id,
          leaseToken: message.leaseToken,
          nextAttemptAt: new Date(Date.now() + this.retryDelay(message.attempts) * 1000),
          errorCode: safeErrorName(error),
        });
      } catch (retryError) {
        this.logger.error(`Outbox retry state could not be saved; lease recovery will retry: ${safeErrorName(retryError)}`);
      }
    }
  }

  private retryDelay(attempts: number): number {
    const exponent = Math.max(0, Math.min(attempts, 20));
    const capped = Math.min(this.options.retryMaxSeconds, this.options.retryBaseSeconds * 2 ** exponent);
    return Math.floor(capped * (1 + Math.random() * 0.2));
  }
}

function safeErrorName(error: unknown): string {
  return error instanceof Error ? error.name : 'UnknownError';
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
