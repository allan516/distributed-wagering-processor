import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { parsePort } from './config/port';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule);
  app.enableShutdownHooks();
  const port = parsePort('APP_PORT', process.env.APP_PORT, 3000);

  await app.listen(port, '0.0.0.0');
}

void bootstrap();
