import { Injectable, Logger, type OnApplicationBootstrap, type OnApplicationShutdown } from '@nestjs/common';
import { WageringService } from './wagering.service';

/** Durable polling scheduler; database row locks coordinate multiple application instances. */
@Injectable()
export class PendingReferenceWorker implements OnApplicationBootstrap, OnApplicationShutdown {
  private readonly logger = new Logger(PendingReferenceWorker.name);
  private running = false;
  private loopPromise: Promise<void> | undefined;

  constructor(private readonly wagering: WageringService) {}

  onApplicationBootstrap(): void {
    this.running = true;
    this.loopPromise = this.run();
    void this.loopPromise.catch((error: unknown) => this.logger.error(`Pending-reference worker stopped: ${errorName(error)}`));
  }

  async onApplicationShutdown(): Promise<void> {
    this.running = false;
    await this.loopPromise;
  }

  private async run(): Promise<void> {
    while (this.running) {
      try {
        const handled = await this.wagering.retryDuePendingReferences();
        await delay(handled > 0 ? 25 : 1_000);
      } catch (error) {
        this.logger.error(`Pending-reference polling failed: ${errorName(error)}`);
        await delay(5_000);
      }
    }
  }
}

function errorName(error: unknown): string {
  return error instanceof Error ? error.name : 'UnknownError';
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
