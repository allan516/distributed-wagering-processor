import { Inject, Injectable } from '@nestjs/common';
import { MikroORM } from '@mikro-orm/postgresql';
import { ListQueuesCommand, SQSClient } from '@aws-sdk/client-sqs';
import { SQS_CLIENT } from '../infrastructure/messaging/sqs-client';

type DependencyStatus = 'up' | 'down';

@Injectable()
export class HealthService {
  constructor(
    private readonly orm: MikroORM,
    @Inject(SQS_CLIENT) private readonly sqsClient: SQSClient,
  ) {}

  async checkDependencies(): Promise<{
    status: 'ok' | 'error';
    checks: { postgres: DependencyStatus; sqs: DependencyStatus };
  }> {
    const [postgres, sqs] = await Promise.all([
      this.orm.em
        .getConnection()
        .execute('select 1')
        .then((): DependencyStatus => 'up')
        .catch((): DependencyStatus => 'down'),
      this.sqsClient
        .send(new ListQueuesCommand({ MaxResults: 1 }), {
          abortSignal: AbortSignal.timeout(3_000),
        })
        .then((): DependencyStatus => 'up')
        .catch((): DependencyStatus => 'down'),
    ]);

    return {
      status: postgres === 'up' && sqs === 'up' ? 'ok' : 'error',
      checks: { postgres, sqs },
    };
  }
}
