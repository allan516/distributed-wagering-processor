import { describe, expect, it } from 'bun:test';
import { MetricsService } from './metrics.service';

describe('MetricsService', () => {
  it('exports transaction, contention, retry, DLQ, latency, outbox, and reconciliation metrics', () => {
    const metrics = new MetricsService();
    metrics.increment('wager_transactions_total', { status: 'PROCESSED' });
    metrics.increment('wallet_lock_conflicts_total');
    metrics.increment('sqs_retries_total', { source: 'inbox' });
    metrics.increment('sqs_dead_letter_total', { reason: 'permanent_input' });
    metrics.observeDuration(0.25);
    metrics.set('outbox_lag_seconds', 2.5);
    metrics.increment('wallet_reconciliation_mismatches_total');
    const rendered = metrics.renderPrometheus();
    expect(rendered).toContain('wager_transactions_total{status="PROCESSED"} 1');
    expect(rendered).toContain('wallet_lock_conflicts_total 1');
    expect(rendered).toContain('sqs_retries_total{source="inbox"} 1');
    expect(rendered).toContain('sqs_dead_letter_total{reason="permanent_input"} 1');
    expect(rendered).toContain('wager_processing_duration_seconds_sum 0.25');
    expect(rendered).toContain('outbox_lag_seconds 2.5');
    expect(rendered).toContain('wallet_reconciliation_mismatches_total 1');
  });
});
