import {
  CreateQueueCommand,
  DeleteMessageCommand,
  GetQueueUrlCommand,
  GetQueueAttributesCommand,
  ReceiveMessageCommand,
  SetQueueAttributesCommand,
  ChangeMessageVisibilityCommand,
  type Message,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { Logger, type OnApplicationShutdown } from '@nestjs/common';
import type { InboxDelivery, InboxProcessingPort } from '../inbox/inbox-processing-port';
import type { MetricsService } from '../../observability/metrics.service';

const DEFAULT_QUEUE_NAME = 'wager-transactions.fifo';
const DEFAULT_DLQ_NAME = 'wager-transactions-dlq.fifo';
const DEFAULT_CONSUMER_NAME = 'wager-transaction-consumer';
const MAX_RECEIVE_BATCH = 10;

export interface SqsConsumerOptions {
  readonly queueUrl?: string;
  readonly queueName?: string;
  readonly deadLetterQueueName?: string;
  readonly consumerName?: string;
  readonly waitTimeSeconds?: number;
  readonly visibilityTimeoutSeconds?: number;
  readonly maxReceiveCount?: number;
  readonly retryBaseSeconds?: number;
  readonly retryMaxSeconds?: number;
}

/** Long-poll SQS adapter. The application port owns Inbox/finance atomicity. */
export class SqsInboxConsumer implements OnApplicationShutdown {
  private readonly logger = new Logger(SqsInboxConsumer.name);
  private readonly options: Required<Omit<SqsConsumerOptions, 'queueUrl'>> & { readonly queueUrl: string | undefined };
  private queueUrlPromise: Promise<string> | undefined;
  private running = false;
  private loopPromise: Promise<void> | undefined;

  constructor(
    private readonly client: SQSClient,
    private readonly inbox: InboxProcessingPort,
    options: SqsConsumerOptions = {},
    private readonly metrics?: MetricsService,
  ) {
    this.options = {
      queueUrl: options.queueUrl ?? process.env.SQS_WAGER_QUEUE_URL,
      queueName: options.queueName ?? process.env.SQS_WAGER_QUEUE_NAME ?? DEFAULT_QUEUE_NAME,
      deadLetterQueueName: options.deadLetterQueueName ?? process.env.SQS_WAGER_DLQ_NAME ?? DEFAULT_DLQ_NAME,
      consumerName: options.consumerName ?? DEFAULT_CONSUMER_NAME,
      waitTimeSeconds: options.waitTimeSeconds ?? envSeconds('SQS_WAIT_TIME_SECONDS', 20, 0, 20),
      visibilityTimeoutSeconds: options.visibilityTimeoutSeconds ?? 30,
      maxReceiveCount: options.maxReceiveCount ?? 5,
      retryBaseSeconds: options.retryBaseSeconds ?? 2,
      retryMaxSeconds: options.retryMaxSeconds ?? 300,
    };
  }

  /** Start one polling loop. Calling start twice is a no-op. */
  start(): Promise<void> {
    if (this.loopPromise) return this.loopPromise;
    this.running = true;
    this.loopPromise = this.pollUntilStopped().finally(() => {
      this.running = false;
      this.loopPromise = undefined;
    });
    return this.loopPromise;
  }

  /** Stop polling and drain the current batch; uncommitted work is not ACKed. */
  async stop(): Promise<void> {
    this.running = false;
    await this.loopPromise;
  }

  onApplicationShutdown(): Promise<void> {
    return this.stop();
  }

  private async pollUntilStopped(): Promise<void> {
    while (this.running) {
      try {
        const queueUrl = await this.getQueueUrl();
        const response = await this.client.send(new ReceiveMessageCommand({
          QueueUrl: queueUrl,
          MaxNumberOfMessages: MAX_RECEIVE_BATCH,
          WaitTimeSeconds: this.options.waitTimeSeconds,
          VisibilityTimeout: this.options.visibilityTimeoutSeconds,
          MessageSystemAttributeNames: ['ApproximateReceiveCount'],
        }));
        const messages = response.Messages ?? [];
        // A long poll can finish after shutdown has begun. Return any newly
        // received deliveries to SQS instead of starting work after SIGTERM.
        if (!this.running) {
          await Promise.all(messages.map(async (message) => {
            if (!message.ReceiptHandle) return;
            await this.changeVisibility(queueUrl, message.ReceiptHandle, 0).catch((error: unknown) => {
              this.logger.error(`Could not return an unstarted SQS delivery: ${safeErrorName(error)}`);
            });
          }));
          break;
        }
        await Promise.all(messages.map((message) => this.handleMessage(message, queueUrl)));
      } catch (error) {
        if (!this.running) break;
        this.metrics?.increment('sqs_retries_total', { source: 'receive' });
        this.logger.error(`SQS receive failed; polling will retry: ${safeErrorName(error)}`);
        await delay(1000);
      }
    }
  }

  private async handleMessage(message: Message, queueUrl: string): Promise<void> {
    if (!message.ReceiptHandle) {
      this.logger.error('Received an SQS message without a receipt handle');
      return;
    }
    const receiptHandle = message.ReceiptHandle;
    const receivedCount = parseReceivedCount(message.Attributes?.ApproximateReceiveCount);
    const delivery: InboxDelivery = {
      consumerName: this.options.consumerName,
      // Inbox identity uses the messageId carried in the documented envelope.
      messageId: readEnvelopeMessageId(message.Body) ?? message.MessageId ?? 'invalid-message-id',
      body: message.Body ?? '',
      receivedCount,
      receiptHandle,
    };

    try {
      const result = await this.inbox.process(delivery);
      if (result.disposition === 'ack') {
        await this.client.send(new DeleteMessageCommand({ QueueUrl: queueUrl, ReceiptHandle: receiptHandle }));
        return;
      }

      // Permanent failures intentionally remain unacknowledged so the queue's
      // configured redrive policy moves them to the DLQ after maxReceiveCount.
      const delaySeconds = result.retryAfterSeconds ?? this.retryDelay(receivedCount);
      if (result.disposition === 'retry') this.metrics?.increment('sqs_retries_total', { source: 'consumer' });
      if (result.disposition === 'dead-letter') this.metrics?.increment('sqs_dead_letter_total', { reason: 'consumer' });
      await this.changeVisibility(queueUrl, receiptHandle, delaySeconds);
      if (result.disposition === 'dead-letter' && receivedCount >= this.options.maxReceiveCount) {
        this.logger.error(`Permanent SQS delivery reached receive limit (${this.options.maxReceiveCount})`);
      }
    } catch (error) {
      // No DeleteMessage: an uncertain commit is resolved by redelivery and
      // persistent Inbox/idempotency at the application boundary.
      this.logger.error(`SQS message processing failed; delivery remains retryable: ${safeErrorName(error)}`);
      this.metrics?.increment('sqs_retries_total', { source: 'consumer_exception' });
      await this.changeVisibility(queueUrl, receiptHandle, this.retryDelay(receivedCount)).catch(() => undefined);
    }
  }

  private async changeVisibility(queueUrl: string, receiptHandle: string, seconds: number): Promise<void> {
    await this.client.send(new ChangeMessageVisibilityCommand({
      QueueUrl: queueUrl,
      ReceiptHandle: receiptHandle,
      VisibilityTimeout: Math.min(43200, Math.max(0, Math.floor(seconds))),
    }));
  }

  private retryDelay(receivedCount: number): number {
    const exponent = Math.max(0, Math.min(receivedCount - 1, 20));
    const capped = Math.min(this.options.retryMaxSeconds, this.options.retryBaseSeconds * 2 ** exponent);
    return Math.floor(capped * (1 + Math.random() * 0.2));
  }

  private getQueueUrl(): Promise<string> {
    this.queueUrlPromise ??= ensureWagerTransactionQueues(this.client, {
      queueName: this.options.queueName,
      deadLetterQueueName: this.options.deadLetterQueueName,
      maxReceiveCount: this.options.maxReceiveCount,
    }).then((url) => this.options.queueUrl ?? url);
    return this.queueUrlPromise;
  }
}

/** Create/verify the FIFO source queue and its configured redrive DLQ. */
export async function ensureWagerTransactionQueues(
  client: SQSClient,
  options: { readonly queueName?: string; readonly deadLetterQueueName?: string; readonly maxReceiveCount?: number } = {},
): Promise<string> {
  const queueName = options.queueName ?? DEFAULT_QUEUE_NAME;
  const deadLetterQueueName = options.deadLetterQueueName ?? DEFAULT_DLQ_NAME;
  const maxReceiveCount = options.maxReceiveCount ?? 5;
  const deadLetterUrl = await findOrCreateQueue(client, deadLetterQueueName, { FifoQueue: 'true' });
  const deadLetterAttributes = await client.send(new GetQueueAttributesCommand({
    QueueUrl: deadLetterUrl,
    AttributeNames: ['QueueArn'],
  }));
  const deadLetterArn = deadLetterAttributes.Attributes?.QueueArn;
  if (!deadLetterArn) throw new Error('SQS DLQ did not return its ARN');

  const sourceUrl = await findOrCreateQueue(client, queueName, {
    FifoQueue: 'true',
    RedrivePolicy: JSON.stringify({ deadLetterTargetArn: deadLetterArn, maxReceiveCount: String(maxReceiveCount) }),
  });
  await client.send(new SetQueueAttributesCommand({
    QueueUrl: sourceUrl,
    Attributes: {
      RedrivePolicy: JSON.stringify({ deadLetterTargetArn: deadLetterArn, maxReceiveCount: String(maxReceiveCount) }),
    },
  }));
  return sourceUrl;
}

/** Creates or resolves the FIFO integration-event queue used by the Outbox. */
export async function ensureEventsQueue(client: SQSClient, queueName = process.env.SQS_EVENTS_QUEUE_NAME ?? 'wager-events.fifo'): Promise<string> {
  const configuredUrl = process.env.SQS_EVENTS_QUEUE_URL;
  if (configuredUrl) return configuredUrl;
  return findOrCreateQueue(client, queueName, { FifoQueue: 'true', ContentBasedDeduplication: 'false' });
}

async function findOrCreateQueue(client: SQSClient, queueName: string, attributes: Record<string, string>): Promise<string> {
  const existing = await client.send(new GetQueueUrlCommand({ QueueName: queueName }))
    .then((response) => response.QueueUrl)
    .catch((error: unknown) => {
      if (error instanceof Error && /DoesNotExist|NonExistentQueue/.test(error.name)) return undefined;
      throw error;
    });
  if (existing) return existing;
  const created = await client.send(new CreateQueueCommand({ QueueName: queueName, Attributes: attributes }));
  if (!created.QueueUrl) throw new Error(`SQS queue URL not returned for ${queueName}`);
  return created.QueueUrl;
}

function parseReceivedCount(value: string | undefined): number {
  if (!value) return 1;
  const parsed = Number.parseInt(value, 10);
  return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : 1;
}

function readEnvelopeMessageId(body: string | undefined): string | undefined {
  if (!body) return undefined;
  try {
    const parsed: unknown = JSON.parse(body);
    if (typeof parsed !== 'object' || parsed === null || !('messageId' in parsed)) return undefined;
    const messageId = parsed.messageId;
    return typeof messageId === 'string' && messageId.length > 0 ? messageId : undefined;
  } catch {
    return undefined;
  }
}

function safeErrorName(error: unknown): string {
  return error instanceof Error ? error.name : 'UnknownError';
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

function envSeconds(name: string, fallback: number, minimum: number, maximum: number): number {
  const parsed = Number.parseInt(process.env[name] ?? '', 10);
  return Number.isSafeInteger(parsed) && parsed >= minimum && parsed <= maximum ? parsed : fallback;
}
