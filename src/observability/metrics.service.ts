import { Injectable } from '@nestjs/common';

type Labels = Readonly<Record<string, string>>;

const HELP: Readonly<Record<string, { type: 'counter' | 'gauge' | 'summary'; help: string }>> = {
  wager_transactions_total: { type: 'counter', help: 'Financial transactions by terminal or pending status.' },
  wager_idempotency_duplicates_total: { type: 'counter', help: 'Requests replayed from persistent idempotency records.' },
  sqs_retries_total: { type: 'counter', help: 'SQS deliveries scheduled for retry.' },
  sqs_dead_letter_total: { type: 'counter', help: 'SQS deliveries classified for dead-letter redrive.' },
  wallet_lock_conflicts_total: { type: 'counter', help: 'Wallet row lock waits exceeding the contention threshold.' },
  outbox_lag_seconds: { type: 'gauge', help: 'Age in seconds of the oldest unpublished integration event.' },
  wager_processing_duration_seconds: { type: 'summary', help: 'Request processing duration in seconds.' },
  wallet_reconciliation_mismatches_total: { type: 'counter', help: 'Wallet reconciliations where stored balance differs from ledger.' },
};

@Injectable()
export class MetricsService {
  private readonly values = new Map<string, { name: string; labels: Labels; value: number }>();
  private readonly durations = new Map<string, { count: number; sum: number }>();

  increment(name: keyof typeof HELP, labels: Labels = {}, amount = 1): void {
    this.change(name, labels, amount);
  }

  set(name: keyof typeof HELP, value: number, labels: Labels = {}): void {
    this.values.set(keyFor(name, labels), { name, labels, value: Math.max(0, value) });
  }

  observeDuration(seconds: number): void {
    const current = this.durations.get('wager_processing_duration_seconds') ?? { count: 0, sum: 0 };
    current.count += 1;
    current.sum += Math.max(0, seconds);
    this.durations.set('wager_processing_duration_seconds', current);
  }

  renderPrometheus(): string {
    const lines: string[] = [];
    for (const [name, metadata] of Object.entries(HELP)) {
      lines.push(`# HELP ${name} ${metadata.help}`, `# TYPE ${name} ${metadata.type}`);
      for (const entry of this.values.values()) {
        if (entry.name === name) lines.push(`${name}${formatLabels(entry.labels)} ${entry.value}`);
      }
      if (name === 'wager_processing_duration_seconds') {
        const duration = this.durations.get(name) ?? { count: 0, sum: 0 };
        lines.push(`${name}_count ${duration.count}`, `${name}_sum ${duration.sum}`);
      }
      if (name === 'outbox_lag_seconds' && ![...this.values.values()].some((entry) => entry.name === name)) {
        lines.push(`${name} 0`);
      }
    }
    return `${lines.join('\n')}\n`;
  }

  private change(name: keyof typeof HELP, labels: Labels, amount: number): void {
    const key = keyFor(name, labels);
    const current = this.values.get(key);
    this.values.set(key, { name, labels, value: (current?.value ?? 0) + amount });
  }
}

function keyFor(name: string, labels: Labels): string {
  return `${name}:${Object.entries(labels).sort(([left], [right]) => left.localeCompare(right)).map(([key, value]) => `${key}=${value}`).join(',')}`;
}

function formatLabels(labels: Labels): string {
  const entries = Object.entries(labels);
  if (entries.length === 0) return '';
  return `{${entries.map(([key, value]) => `${key}="${value.replaceAll('\\', '\\\\').replaceAll('"', '\\"')}"`).join(',')}}`;
}
