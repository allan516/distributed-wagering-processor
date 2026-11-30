import { Injectable, Logger, type OnApplicationBootstrap, type OnApplicationShutdown } from '@nestjs/common';
import type { SQSClient } from '@aws-sdk/client-sqs';
import { MikroOrmInboxProcessingAdapter } from '../inbox/mikro-orm-inbox-processing.adapter';
import { MikroOrmOutboxRepository } from '../outbox/mikro-orm-outbox-repository';
import { OutboxPublisherWorker } from '../outbox/outbox-publisher-worker';
import { SqsOutboxPublisher } from '../outbox/sqs-outbox-publisher';
import { ensureEventsQueue, SqsInboxConsumer, ensureWagerTransactionQueues } from './sqs-consumer';
import { SQS_CLIENT } from './sqs-client';
import { Inject } from '@nestjs/common';
import { MetricsService } from '../../observability/metrics.service';

/** Starts queue workers without preventing HTTP startup when SQS is temporarily unavailable. */
@Injectable()
export class MessagingRuntime implements OnApplicationBootstrap, OnApplicationShutdown {
  private readonly logger = new Logger(MessagingRuntime.name);
  private running = false;
  private consumer: SqsInboxConsumer | undefined;
  private publisher: OutboxPublisherWorker | undefined;
  private initialization: Promise<void> | undefined;

  constructor(
    @Inject(SQS_CLIENT) private readonly client: SQSClient,
    private readonly inbox: MikroOrmInboxProcessingAdapter,
    private readonly outbox: MikroOrmOutboxRepository,
    private readonly metrics: MetricsService,
  ) {}

  onApplicationBootstrap(): void {
    this.running = true;
    this.initialization = this.initializeWorkers();
    void this.initialization.catch((error: unknown) => this.logger.error(`Messaging initialization stopped: ${safeErrorName(error)}`));
  }

  async onApplicationShutdown(): Promise<void> {
    this.running = false;
    await this.initialization;
    await Promise.all([this.consumer?.stop(), this.publisher?.stop()]);
    this.client.destroy();
  }

  private async initializeWorkers(): Promise<void> {
    while (this.running) {
      try {
        const [inputQueueUrl, eventQueueUrl] = await Promise.all([
          ensureWagerTransactionQueues(this.client, {
            ...(process.env.SQS_WAGER_QUEUE_NAME ? { queueName: process.env.SQS_WAGER_QUEUE_NAME } : {}),
            ...(process.env.SQS_WAGER_DLQ_NAME ? { deadLetterQueueName: process.env.SQS_WAGER_DLQ_NAME } : {}),
          }),
          ensureEventsQueue(this.client),
        ]);
        if (!this.running) return;
        this.consumer = new SqsInboxConsumer(this.client, this.inbox, {
          queueUrl: process.env.SQS_WAGER_QUEUE_URL ?? inputQueueUrl,
          ...(process.env.SQS_WAGER_QUEUE_NAME ? { queueName: process.env.SQS_WAGER_QUEUE_NAME } : {}),
          ...(process.env.SQS_WAGER_DLQ_NAME ? { deadLetterQueueName: process.env.SQS_WAGER_DLQ_NAME } : {}),
        }, this.metrics);
        this.publisher = new OutboxPublisherWorker(this.outbox, new SqsOutboxPublisher(this.client, eventQueueUrl));
        void this.consumer.start().catch((error: unknown) => this.logger.error(`SQS consumer stopped: ${safeErrorName(error)}`));
        void this.publisher.start().catch((error: unknown) => this.logger.error(`Outbox publisher stopped: ${safeErrorName(error)}`));
        this.logger.log('SQS consumer and Outbox publisher started');
        return;
      } catch (error) {
        if (!this.running) return;
        this.logger.warn(`SQS unavailable; queue workers will retry initialization: ${safeErrorName(error)}`);
        await delay(5_000);
      }
    }
  }
}

function safeErrorName(error: unknown): string {
  return error instanceof Error ? error.name : 'UnknownError';
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
