import { SendMessageCommand, type SQSClient } from '@aws-sdk/client-sqs';
import type { ClaimedOutboxMessage } from './outbox-publisher-port';

/** Publishes immutable event envelopes to a configured FIFO event queue. */
export class SqsOutboxPublisher {
  constructor(
    private readonly client: SQSClient,
    private readonly queueUrl: string = process.env.SQS_EVENTS_QUEUE_URL ?? '',
  ) {}

  async publish(message: ClaimedOutboxMessage): Promise<void> {
    if (!this.queueUrl) throw new Error('SQS_EVENTS_QUEUE_URL is required for Outbox publishing');
    await this.client.send(new SendMessageCommand({
      QueueUrl: this.queueUrl,
      MessageBody: message.payload,
      MessageGroupId: message.aggregateId,
      MessageDeduplicationId: message.eventId,
    }));
  }
}
