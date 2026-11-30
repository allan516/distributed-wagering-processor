import {
  Body, Controller, Get, Headers, HttpCode, Param, Post, Query, Res,
} from '@nestjs/common';
import type { MoneyProps } from '../../domain/money/money';
import type { WagerBusinessPayload } from './canonical-payload';
import { WageringService } from './wagering.service';

interface StatusResponse { status(code: number): unknown }

@Controller()
export class WageringController {
  constructor(private readonly wagering: WageringService) {}

  @Post('wallets')
  createWallet(@Body() body: { playerId?: unknown; initialBalance?: unknown }) {
    return this.wagering.createWallet(body?.playerId as string, body?.initialBalance as MoneyProps);
  }

  @Get('wallets/:walletId')
  getWallet(@Param('walletId') walletId: string) {
    return this.wagering.getWallet(walletId);
  }

  @Get('wallets/:walletId/ledger')
  listLedger(
    @Param('walletId') walletId: string,
    @Query('cursor') cursor?: string,
    @Query('limit') limit?: string,
  ) {
    return this.wagering.listLedger(walletId, cursor, limit);
  }

  @Get('wagering/transactions/:transactionId')
  getTransaction(@Param('transactionId') transactionId: string) {
    return this.wagering.getTransaction(transactionId);
  }

  @Get('providers/:providerId/wagering/transactions/:externalTransactionId')
  getProviderTransaction(
    @Param('providerId') providerId: string,
    @Param('externalTransactionId') externalTransactionId: string,
  ) {
    return this.wagering.getProviderTransaction(providerId, externalTransactionId);
  }

  @Post('wagering/transactions')
  async submitTransaction(
    @Body() body: WagerBusinessPayload,
    @Headers('idempotency-key') idempotencyKey: string | undefined,
    @Headers('x-correlation-id') correlationId: string | undefined,
    @Res({ passthrough: true }) response: StatusResponse,
  ) {
    const result = await this.wagering.submit(body, idempotencyKey ?? '', correlationId);
    response.status(result.statusCode);
    return result.body;
  }

  @Post('wallets/:walletId/reconciliation')
  @HttpCode(200)
  reconcile(@Param('walletId') walletId: string) {
    return this.wagering.reconcile(walletId);
  }
}
