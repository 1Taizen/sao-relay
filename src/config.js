/**
 * Default configuration values for sao-relay.
 */
export const DEFAULT_CONFIG = Object.freeze({
  port: 8765,
  maxPlayers: 4,
  maxRooms: 500,
  maxConnPerIp: 20,
  maxMsgPerSec: 120,
  joinMaxAttempts: 10,
  joinWindowMs: 10000,
  heartbeatIntervalMs: 20000,
  hostGraceMs: 15000,
  maxClientBufferedBytes: 16384,
  maxPayload: 4096,
  allowedOrigins: [],
});

function readNumberEnv(name, fallback) {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return fallback;
  const num = Number(raw);
  return Number.isFinite(num) ? num : fallback;
}

function parseAllowedOrigins(raw) {
  if (Array.isArray(raw)) {
    return raw.map((s) => String(s).trim()).filter(Boolean);
  }
  if (typeof raw === "string") {
    return raw
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
  }
  return [];
}

/**
 * Loads server configuration from environment variables and explicit overrides.
 *
 * @param {Partial<typeof DEFAULT_CONFIG>} [overrides]
 */
export function loadConfig(overrides = {}) {
  const pick = (key, envName) =>
    overrides[key] !== undefined ? overrides[key] : readNumberEnv(envName, DEFAULT_CONFIG[key]);

  const allowedOrigins =
    overrides.allowedOrigins !== undefined
      ? parseAllowedOrigins(overrides.allowedOrigins)
      : parseAllowedOrigins(process.env.ALLOWED_ORIGINS);

  return {
    port: pick("port", "PORT"),
    maxPlayers: pick("maxPlayers", "MAX_PLAYERS"),
    maxRooms: pick("maxRooms", "MAX_ROOMS"),
    maxConnPerIp: pick("maxConnPerIp", "MAX_CONN_PER_IP"),
    maxMsgPerSec: pick("maxMsgPerSec", "MAX_MSG_PER_SEC"),
    joinMaxAttempts: pick("joinMaxAttempts", "JOIN_MAX_ATTEMPTS"),
    joinWindowMs: pick("joinWindowMs", "JOIN_WINDOW_MS"),
    heartbeatIntervalMs: pick("heartbeatIntervalMs", "HEARTBEAT_INTERVAL_MS"),
    hostGraceMs: pick("hostGraceMs", "HOST_GRACE_MS"),
    maxClientBufferedBytes: pick("maxClientBufferedBytes", "MAX_CLIENT_BUFFERED_BYTES"),
    maxPayload: pick("maxPayload", "MAX_PAYLOAD"),
    allowedOrigins,
  };
}
