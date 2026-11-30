export function parsePort(name: string, value: string | undefined, fallback: number): number {
  const rawValue = value ?? String(fallback);

  if (!/^\d+$/.test(rawValue)) {
    throw new Error(`${name} must be an integer TCP port`);
  }

  const port = Number(rawValue);

  if (!Number.isInteger(port) || port < 1 || port > 65_535) {
    throw new Error(`${name} must be between 1 and 65535`);
  }

  return port;
}
