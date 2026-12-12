import http from "node:http";
import { createRequire } from "node:module";
import { WebSocketServer } from "ws";
import { loadConfig } from "./config.js";
import { handleBinaryMessage, handleJsonMessage, sendJson } from "./protocol.js";
import { createRoomManager } from "./rooms.js";

function getClientIp(req) {
  const forwarded = req.headers["x-forwarded-for"];
  if (typeof forwarded === "string" && forwarded.trim() !== "") {
    return forwarded.split(",")[0].trim();
  }
  return req.socket?.remoteAddress || "unknown";
}

const require = createRequire(import.meta.url);
const { version: PACKAGE_VERSION } = require("../package.json");

function sendJsonResponse(res, statusCode, payload) {
  res.writeHead(statusCode, { "Content-Type": "application/json; charset=utf-8" });
  res.end(JSON.stringify(payload));
}

/**
 * Creates an HTTP + WebSocket relay server instance without binding a port yet.
 *
 * @param {Partial<import("./config.js").DEFAULT_CONFIG>} [options]
 */
export function createRelayServer(options = {}) {
  const config = loadConfig(options);
  const metrics = {
    roomsCreated: 0,
    binaryPacketsForwarded: 0,
    jsonPacketsForwarded: 0,
    droppedBackpressure: 0,
    hostResumes: 0,
  };
  const roomManager = createRoomManager(config, metrics);
  /** @type {Map<string, number>} */
  const ipConnections = new Map();

  let wss;

  const server = http.createServer((req, res) => {
    const pathname = new URL(req.url || "/", "http://localhost").pathname;

    if (pathname === "/") {
      res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
      res.end(`SAO Aincrad Relay OK (active rooms: ${roomManager.activeCount}, v2)\n`);
      return;
    }

    if (pathname === "/health") {
      sendJsonResponse(res, 200, {
        status: "ok",
        version: PACKAGE_VERSION,
        uptimeSec: Math.floor(process.uptime()),
        activeRooms: roomManager.activeCount,
        activeConnections: wss ? wss.clients.size : 0,
        memoryMB: Number((process.memoryUsage().rss / (1024 * 1024)).toFixed(2)),
      });
      return;
    }

    if (pathname === "/metrics") {
      sendJsonResponse(res, 200, {
        ...metrics,
        activeRooms: roomManager.activeCount,
        activeConnections: wss ? wss.clients.size : 0,
      });
      return;
    }

    sendJsonResponse(res, 404, { error: "Not Found" });
  });

  // Disable Nagle's algorithm so 20Hz sync packets leave immediately without TCP coalescing delay.
  server.on("connection", (socket) => {
    socket.setNoDelay(true);
  });

  wss = new WebSocketServer({
    server,
    perMessageDeflate: false,
    maxPayload: config.maxPayload,
    verifyClient: (info, done) => {
      if (config.allowedOrigins.length === 0 || config.allowedOrigins.includes("*")) {
        done(true);
        return;
      }
      const origin = info.req.headers.origin;
      if (origin && config.allowedOrigins.includes(origin)) {
        done(true);
        return;
      }
      done(false, 403, "Forbidden Origin");
    },
  });

  const heartbeatTimer = setInterval(() => {
    for (const ws of wss.clients) {
      if (ws.isAlive === false) {
        ws.terminate();
        continue;
      }
      ws.isAlive = false;
      ws.ping();
    }
  }, config.heartbeatIntervalMs);

  wss.on("close", () => {
    clearInterval(heartbeatTimer);
    roomManager.clearAllTimers();
  });

  wss.on("connection", (ws, req) => {
    const ip = getClientIp(req);
    const activeFromIp = ipConnections.get(ip) || 0;
    if (config.maxConnPerIp > 0 && activeFromIp >= config.maxConnPerIp) {
      sendJson(ws, { t: "error", msg: "連線數已達上限，請稍後再試" });
      ws.close(1008, "Too many connections from IP");
      return;
    }
    ipConnections.set(ip, activeFromIp + 1);

    ws.isAlive = true;
    ws.on("pong", () => {
      ws.isAlive = true;
    });

    const state = {
      joinedCode: null,
      myId: 0,
      ip,
      msgWindowStart: Date.now(),
      msgCount: 0,
    };

    ws.on("message", (raw, isBinary) => {
      if (config.maxMsgPerSec > 0) {
        const now = Date.now();
        if (now - state.msgWindowStart >= 1000) {
          state.msgWindowStart = now;
          state.msgCount = 1;
        } else {
          state.msgCount++;
          if (state.msgCount > config.maxMsgPerSec) {
            sendJson(ws, { t: "error", msg: "訊息發送過於頻繁" });
            ws.close(1008, "Rate limit exceeded");
            return;
          }
        }
      }

      if (isBinary) {
        handleBinaryMessage(ws, raw, state, roomManager, config, metrics);
        return;
      }
      handleJsonMessage(ws, raw, state, roomManager, config, metrics);
    });

    let cleaned = false;
    const onDisconnect = () => {
      if (!cleaned) {
        cleaned = true;
        const count = ipConnections.get(ip) || 0;
        if (count <= 1) {
          ipConnections.delete(ip);
        } else {
          ipConnections.set(ip, count - 1);
        }
      }
      roomManager.cleanupClient(state, false);
    };

    ws.on("close", onDisconnect);
    ws.on("error", onDisconnect);
  });

  let shutdownPromise = null;

  /**
   * Gracefully notifies connected clients, clears timers, and closes WebSocket and HTTP servers.
   *
   * @param {string} [reason]
   */
  function shutdown(reason = "server_shutdown") {
    if (shutdownPromise) return shutdownPromise;

    shutdownPromise = (async () => {
      clearInterval(heartbeatTimer);
      roomManager.clearAllTimers();

      for (const client of wss.clients) {
        sendJson(client, { t: "server_shutdown", reason });
        if (client.readyState === 1 || client.readyState === 0) {
          client.close(1001, "Server shutting down");
        }
      }

      const forceCloseTimer = setTimeout(() => {
        for (const client of wss.clients) {
          client.terminate();
        }
      }, 1000);
      forceCloseTimer.unref?.();

      await new Promise((resolve) => wss.close(() => resolve()));
      clearTimeout(forceCloseTimer);

      if (server.listening) {
        await new Promise((resolve) => server.close(() => resolve()));
      }
    })();

    return shutdownPromise;
  }

  return {
    server,
    wss,
    config,
    roomManager,
    metrics,
    shutdown,
  };
}
