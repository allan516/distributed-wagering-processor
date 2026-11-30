import { describe, expect, it } from 'bun:test';
import { parsePort } from './port';

describe('parsePort', () => {
  it('uses the default when the environment variable is missing', () => {
    expect(parsePort('APP_PORT', undefined, 3000)).toBe(3000);
  });

  it('rejects invalid port values', () => {
    expect(() => parsePort('DB_PORT', 'not-a-port', 5432)).toThrow('DB_PORT must be an integer TCP port');
    expect(() => parsePort('DB_PORT', '70000', 5432)).toThrow('DB_PORT must be between 1 and 65535');
  });
});
