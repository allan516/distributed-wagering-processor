import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { MikroOrmModule } from '@mikro-orm/nestjs';
import { createMikroOrmConfig } from '../mikro-orm.config';
import { HealthController } from './health/health.controller';
import { HealthService } from './health/health.service';
import { SQS_CLIENT, createSqsClient } from './infrastructure/messaging/sqs-client';
import { WageringController } from './application/wagering/wagering.controller';
import { WageringService } from './application/wagering/wagering.service';
import { MikroOrmInboxProcessingAdapter } from './infrastructure/inbox/mikro-orm-inbox-processing.adapter';
import { MikroOrmOutboxRepository } from './infrastructure/outbox/mikro-orm-outbox-repository';
import { MessagingRuntime } from './infrastructure/messaging/messaging-runtime';
import { PendingReferenceWorker } from './application/wagering/pending-reference-worker';
import { MetricsController } from './observability/metrics.controller';
import { MetricsService } from './observability/metrics.service';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true }),
    MikroOrmModule.forRoot(createMikroOrmConfig()),
  ],
  controllers: [HealthController, WageringController, MetricsController],
  providers: [
    HealthService,
    WageringService,
    MikroOrmInboxProcessingAdapter,
    MikroOrmOutboxRepository,
    MessagingRuntime,
    PendingReferenceWorker,
    MetricsService,
    {
      provide: SQS_CLIENT,
      useFactory: createSqsClient,
    },
  ],
})
export class AppModule {}
