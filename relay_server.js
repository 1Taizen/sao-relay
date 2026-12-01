import http from "node:http";
import { WebSocketServer } from "ws";

const PORT = Number(process.env.PORT || 8765);
const MAX_PLAYERS = 4;

/** @type {Map<string, { hostId: number, nextId: number, clients: Map<number, import("ws").WebSocket> }>} */
const rooms = new Map();

function generateCode() {
  for (let i = 0; i < 64; i++) {
    const code = String(Math.floor(1000 + Math.random() * 9000));
    if (!rooms.has(code)) return code;
  }
  return String(Math.floor(1000 + Math.random() * 9000));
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
  res.end(`SAO Aincrad Relay OK (active rooms: ${rooms.size})\n`);
});

const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  let joinedCode = null;
  let myId = 0;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }
    const t = msg.t;

    if (t === "host") {
      cleanupClient();
      const requested = typeof msg.code === "string" ? msg.code.trim() : "";
      const code = requested && !rooms.has(requested) ? requested : generateCode();
      const room = { hostId: 1, nextId: 2, clients: new Map() };
      room.clients.set(1, ws);
      rooms.set(code, room);
      joinedCode = code;
      myId = 1;
      sendJson(ws, { t: "hosted", code, id: 1, peers: [1] });
      return;
    }

    if (t === "join") {
      cleanupClient();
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
      sendJson(ws, { t: "joined", code, id: myId, peers });
      for (const [pid, client] of room.clients.entries()) {
        if (pid !== myId) {
          sendJson(client, { t: "peer_join", id: myId, peers });
        }
      }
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
        if (pid !== myId && client.readyState === 1) client.send(fwd);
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
        if (pid !== 1 && client.readyState === 1) client.send(fwd);
      }
    } else if (t === "hit") {
      const hostWs = room.clients.get(1);
      if (hostWs && hostWs.readyState === 1) {
        hostWs.send(JSON.stringify({ t: "hit", dmg: msg.dmg, kb: msg.kb }));
      }
    }
  });

  function cleanupClient() {
    if (!joinedCode || !rooms.has(joinedCode)) return;
    const room = rooms.get(joinedCode);
    room.clients.delete(myId);
    if (myId === 1) {
      for (const client of room.clients.values()) {
        sendJson(client, { t: "host_left" });
      }
      rooms.delete(joinedCode);
    } else {
      const peers = getPeerIds(room);
      for (const client of room.clients.values()) {
        sendJson(client, { t: "peer_left", id: myId, peers });
      }
    }
    joinedCode = null;
    myId = 0;
  }

  ws.on("close", cleanupClient);
  ws.on("error", cleanupClient);
});

server.listen(PORT, () => {
  console.log(`[SAO Relay] WebSocket Room Server listening on port ${PORT}`);
});
