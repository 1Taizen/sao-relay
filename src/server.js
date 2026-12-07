import http from "node:http";
import { WebSocketServer } from "ws";
import { loadConfig } from "./config.js";
import { handleBinaryMessage, handleJsonMessage } from "./protocol.js";
import { createRoomManager } from "./rooms.js";

/**
 * Creates an HTTP + WebSocket relay server instance without binding a port yet.
 *
 * @param {Partial<import("./config.js").DEFAULT_CONFIG>} [options]
 */
export function createRelayServer(options = {}) {
  const config = loadConfig(options);
  const roomManager = createRoomManager(config);

  const server = http.createServer((req, res) => {
    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
    res.end(`SAO Aincrad Relay OK (active rooms: ${roomManager.activeCount}, v2)\n`);
  });

  // Disable Nagle's algorithm so 20Hz sync packets leave immediately without TCP coalescing delay.
  server.on("connection", (socket) => {
    socket.setNoDelay(true);
  });

  const wss = new WebSocketServer({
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
        handleBinaryMessage(ws, raw, state, roomManager, config);
        return;
      }
      handleJsonMessage(ws, raw, state, roomManager, config);
    });

    ws.on("close", () => roomManager.cleanupClient(state, false));
    ws.on("error", () => roomManager.cleanupClient(state, false));
  });

  return {
    server,
    wss,
    config,
    roomManager,
  };
}
