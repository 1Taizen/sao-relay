import http from "node:http";
import { WebSocketServer } from "ws";

const PORT =
  process.env.PORT !== undefined && process.env.PORT !== ""
    ? Number(process.env.PORT)
    : 8765;
const MAX_PLAYERS = 4;
const HEARTBEAT_INTERVAL_MS = 20000;
const HOST_GRACE_MS = 15000;
const MAX_CLIENT_BUFFERED_BYTES = 16384;

/**
 * @type {Map<string, {
 *   hostId: number,
 *   nextId: number,
 *   hostToken: string,
 *   hostGraceTimer: NodeJS.Timeout | null,
 *   clients: Map<number, import("ws").WebSocket>
 * }>}
 */
const rooms = new Map();

function generateCode() {
  for (let i = 0; i < 64; i++) {
    const code = String(Math.floor(1000 + Math.random() * 9000));
    if (!rooms.has(code)) return code;
  }
  return String(Math.floor(1000 + Math.random() * 9000));
}

function generateToken() {
  return Math.random().toString(36).slice(2, 10);
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(payload));
  }
}

function getPeerIds(room) {
  return Array.from(room.clients.keys());
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end(`SAO Aincrad Relay OK (active rooms: ${rooms.size}, v2)\n`);
});

// Disable Nagle's algorithm so 20Hz sync packets leave immediately without TCP coalescing delay.
server.on("connection", (socket) => {
  socket.setNoDelay(true);
});

const wss = new WebSocketServer({
  server,
  perMessageDeflate: false,
  maxPayload: 4096,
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
}, HEARTBEAT_INTERVAL_MS);

wss.on("close", () => {
  clearInterval(heartbeatTimer);
});

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.on("pong", () => {
    ws.isAlive = true;
  });

  let joinedCode = null;
  let myId = 0;

  ws.on("message", (raw, isBinary) => {
    if (isBinary) {
      const buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
      if (buf.length < 1) return;
      const type = buf[0];

      // 3: Client RTT Ping -> 4: Server RTT Pong (echo 4-byte timestamp)
      if (type === 3 && buf.length >= 5) {
        if (ws.readyState === 1) {
          const pong = Buffer.allocUnsafe(5);
          pong[0] = 4;
          buf.copy(pong, 1, 1, 5);
          ws.send(pong, { binary: true });
        }
        return;
      }

      if (!joinedCode || !rooms.has(joinedCode)) return;
      const room = rooms.get(joinedCode);

      // 1: Player state (18B client -> 20B broadcast with u16 peerId)
      if (type === 1 && buf.length >= 18) {
        const out = Buffer.allocUnsafe(20);
        out[0] = 1;
        out.writeUInt16LE(myId, 1);
        buf.copy(out, 3, 1, 18);
        for (const [pid, client] of room.clients.entries()) {
          if (pid !== myId && client.readyState === 1 && client.bufferedAmount < MAX_CLIENT_BUFFERED_BYTES) {
            client.send(out, { binary: true });
          }
        }
        return;
      }

      // 2: Boss state (22B host -> broadcast verbatim)
      if (type === 2 && myId === 1 && buf.length >= 22) {
        for (const [pid, client] of room.clients.entries()) {
          if (pid !== 1 && client.readyState === 1 && client.bufferedAmount < MAX_CLIENT_BUFFERED_BYTES) {
            client.send(buf, { binary: true });
          }
        }
      }
      return;
    }

    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }
    const t = msg.t;

    if (t === "host") {
      cleanupClient(true);
      const requested = typeof msg.code === "string" ? msg.code.trim() : "";
      const existingRoom = requested ? rooms.get(requested) : null;

      if (
        existingRoom &&
        existingRoom.hostGraceTimer !== null &&
        typeof msg.token === "string" &&
        msg.token === existingRoom.hostToken
      ) {
        clearTimeout(existingRoom.hostGraceTimer);
        existingRoom.hostGraceTimer = null;
        existingRoom.clients.set(1, ws);
        joinedCode = requested;
        myId = 1;
        const peers = getPeerIds(existingRoom);
        sendJson(ws, {
          t: "hosted",
          code: requested,
          id: 1,
          peers,
          token: existingRoom.hostToken,
          bin: true,
          v: 2,
          resumed: true,
        });
        for (const [pid, client] of existingRoom.clients.entries()) {
          if (pid !== 1) {
            sendJson(client, { t: "host_resumed", peers });
          }
        }
        return;
      }

      const code = requested && !rooms.has(requested) ? requested : generateCode();
      const hostToken = generateToken();
      const room = {
        hostId: 1,
        nextId: 2,
        hostToken,
        hostGraceTimer: null,
        clients: new Map(),
      };
      room.clients.set(1, ws);
      rooms.set(code, room);
      joinedCode = code;
      myId = 1;
      sendJson(ws, { t: "hosted", code, id: 1, peers: [1], token: hostToken, bin: true, v: 2 });
      return;
    }

    if (t === "join") {
      cleanupClient(true);
      const code = typeof msg.code === "string" ? msg.code.trim() : "";
      const room = rooms.get(code);
      if (!room) {
        sendJson(ws, { t: "error", msg: `找不到房號 ${code}` });
        return;
      }
      if (room.clients.size >= MAX_PLAYERS) {
        sendJson(ws, { t: "error", msg: `房號 ${code} 已滿（上限 ${MAX_PLAYERS} 人）` });
        return;
      }
      myId = room.nextId++;
      joinedCode = code;
      room.clients.set(myId, ws);
      const peers = getPeerIds(room);
      sendJson(ws, { t: "joined", code, id: myId, peers, bin: true, v: 2 });
      for (const [pid, client] of room.clients.entries()) {
        if (pid !== myId) {
          sendJson(client, { t: "peer_join", id: myId, peers });
        }
      }
      return;
    }

    if (t === "leave") {
      cleanupClient(true);
      return;
    }

    if (!joinedCode || !rooms.has(joinedCode)) return;
    const room = rooms.get(joinedCode);

    if (t === "p") {
      const fwd = JSON.stringify({
        t: "p",
        id: myId,
        pos: msg.pos,
        yaw: msg.yaw,
        coat: !!msg.coat,
        atk: !!msg.atk,
      });
      for (const [pid, client] of room.clients.entries()) {
        if (pid !== myId && client.readyState === 1 && client.bufferedAmount < MAX_CLIENT_BUFFERED_BYTES) {
          client.send(fwd);
        }
      }
    } else if (t === "b" && myId === 1) {
      const fwd = JSON.stringify({
        t: "b",
        pos: msg.pos,
        yaw: msg.yaw,
        hp: msg.hp,
        p2: !!msg.p2,
        d: !!msg.d,
      });
      for (const [pid, client] of room.clients.entries()) {
        if (pid !== 1 && client.readyState === 1 && client.bufferedAmount < MAX_CLIENT_BUFFERED_BYTES) {
          client.send(fwd);
        }
      }
    } else if (t === "hit") {
      const hostWs = room.clients.get(1);
      if (hostWs && hostWs.readyState === 1) {
        hostWs.send(JSON.stringify({ t: "hit", dmg: msg.dmg, kb: msg.kb }));
      }
    }
  });

  function cleanupClient(isGraceful = false) {
    if (!joinedCode || !rooms.has(joinedCode)) return;
    const code = joinedCode;
    const id = myId;
    joinedCode = null;
    myId = 0;

    const room = rooms.get(code);
    room.clients.delete(id);

    if (id === 1) {
      if (isGraceful || room.clients.size === 0) {
        if (room.hostGraceTimer !== null) {
          clearTimeout(room.hostGraceTimer);
          room.hostGraceTimer = null;
        }
        for (const client of room.clients.values()) {
          sendJson(client, { t: "host_left" });
        }
        rooms.delete(code);
      } else {
        for (const client of room.clients.values()) {
          sendJson(client, { t: "host_reconnecting", graceSec: Math.round(HOST_GRACE_MS / 1000) });
        }
        room.hostGraceTimer = setTimeout(() => {
          const activeRoom = rooms.get(code);
          if (activeRoom === room) {
            activeRoom.hostGraceTimer = null;
            for (const client of activeRoom.clients.values()) {
              sendJson(client, { t: "host_left" });
            }
            rooms.delete(code);
          }
        }, HOST_GRACE_MS);
      }
    } else {
      const peers = getPeerIds(room);
      for (const client of room.clients.values()) {
        sendJson(client, { t: "peer_left", id, peers });
      }
      if (room.clients.size === 0 && room.hostGraceTimer === null) {
        rooms.delete(code);
      }
    }
  }

  ws.on("close", () => cleanupClient(false));
  ws.on("error", () => cleanupClient(false));
});

server.listen(PORT, () => {
  const addr = server.address();
  const actualPort = typeof addr === "object" && addr ? addr.port : PORT;
  console.log(`[SAO Relay] WebSocket Room Server v2 listening on port ${actualPort}`);
});
