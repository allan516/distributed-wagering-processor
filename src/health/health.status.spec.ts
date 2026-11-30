import { describe, expect, it } from 'bun:test';
import { livenessStatus } from './health.status';

describe('livenessStatus', () => {
  it('reports a running application as live', () => {
    expect(livenessStatus()).toEqual({ status: 'ok' });
  });
});
