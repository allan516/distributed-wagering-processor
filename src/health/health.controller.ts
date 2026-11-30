import { Controller, Get, ServiceUnavailableException } from '@nestjs/common';
import { HealthService } from './health.service';
import { livenessStatus } from './health.status';

@Controller('health')
export class HealthController {
  constructor(private readonly healthService: HealthService) {}

  @Get('live')
  live(): { status: 'ok' } {
    return livenessStatus();
  }

  @Get('ready')
  async ready(): Promise<Awaited<ReturnType<HealthService['checkDependencies']>>> {
    const result = await this.healthService.checkDependencies();

    if (result.status !== 'ok') {
      throw new ServiceUnavailableException(result);
    }

    return result;
  }
}
