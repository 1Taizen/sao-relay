/**
 * Default configuration values for sao-relay.
 */
export const DEFAULT_CONFIG = Object.freeze({
  port: 8765,
  maxPlayers: 4,
  heartbeatIntervalMs: 20000,
  hostGraceMs: 15000,
  maxClientBufferedBytes: 16384,
  maxPayload: 4096,
});

/**
 * Loads server configuration from environment variables and explicit overrides.
 *
 * @param {Partial<typeof DEFAULT_CONFIG>} [overrides]
 */
export function loadConfig(overrides = {}) {
  const envPort =
    process.env.PORT !== undefined && process.env.PORT !== ""
      ? Number(process.env.PORT)
      : DEFAULT_CONFIG.port;

  return {
    port: overrides.port !== undefined ? overrides.port : envPort,
    maxPlayers: overrides.maxPlayers !== undefined ? overrides.maxPlayers : DEFAULT_CONFIG.maxPlayers,
    heartbeatIntervalMs:
      overrides.heartbeatIntervalMs !== undefined
        ? overrides.heartbeatIntervalMs
        : DEFAULT_CONFIG.heartbeatIntervalMs,
    hostGraceMs:
      overrides.hostGraceMs !== undefined ? overrides.hostGraceMs : DEFAULT_CONFIG.hostGraceMs,
    maxClientBufferedBytes:
      overrides.maxClientBufferedBytes !== undefined
        ? overrides.maxClientBufferedBytes
        : DEFAULT_CONFIG.maxClientBufferedBytes,
    maxPayload: overrides.maxPayload !== undefined ? overrides.maxPayload : DEFAULT_CONFIG.maxPayload,
  };
}
