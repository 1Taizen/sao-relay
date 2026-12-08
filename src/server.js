import http from "node:http";
import { createRequire } from "node:module";
import { WebSocketServer } from "ws";
import { loadConfig } from "./config.js";
import { handleBinaryMessage, handleJsonMessage } from "./protocol.js";
import { createRoomManager } from "./rooms.js";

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

  wss.on("connection", (ws) => {
    ws.isAlive = true;
    ws.on("pong", () => {
      ws.isAlive = true;
    });

    const state = {
      joinedCode: null,
      myId: 0,
    };

    ws.on("message", (raw, isBinary) => {
      if (isBinary) {
        handleBinaryMessage(ws, raw, state, roomManager, config, metrics);
        return;
      }
      handleJsonMessage(ws, raw, state, roomManager, config, metrics);
    });

    ws.on("close", () => roomManager.cleanupClient(state, false));
    ws.on("error", () => roomManager.cleanupClient(state, false));
  });

  return {
    server,
    wss,
    config,
    roomManager,
    metrics,
  };
}
