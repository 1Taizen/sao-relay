/**
 * Sends a JSON payload over an open WebSocket connection.
 *
 * @param {import("ws").WebSocket | undefined} ws
 * @param {unknown} payload
 */
export function sendJson(ws, payload) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(payload));
  }
}

/**
 * Broadcasts a binary or text frame to all other clients in a room within the backpressure limit.
 *
 * @param {{ clients: Map<number, import("ws").WebSocket> }} room
 * @param {number} senderId
 * @param {Buffer | string} data
 * @param {boolean} isBinary
 * @param {number} maxBufferedBytes
 * @param {{ binaryPacketsForwarded: number, jsonPacketsForwarded: number, droppedBackpressure: number }} [metrics]
 */
export function broadcastFrame(room, senderId, data, isBinary, maxBufferedBytes, metrics) {
  const options = isBinary ? { binary: true } : undefined;
  for (const [pid, client] of room.clients.entries()) {
    if (pid === senderId || client.readyState !== 1) continue;
    if (client.bufferedAmount >= maxBufferedBytes) {
      if (metrics) metrics.droppedBackpressure++;
      continue;
    }
    client.send(data, options);
    if (metrics) {
      if (isBinary) {
        metrics.binaryPacketsForwarded++;
      } else {
        metrics.jsonPacketsForwarded++;
      }
    }
  }
}

/**
 * Handles an incoming v2 Binary frame (0x01 player, 0x02 boss, 0x03 RTT ping).
 *
 * @param {import("ws").WebSocket} ws
 * @param {import("ws").RawData} raw
 * @param {{ joinedCode: string | null, myId: number }} state
 * @param {ReturnType<import("./rooms.js").createRoomManager>} roomManager
 * @param {{ maxClientBufferedBytes: number }} config
 */
export function handleBinaryMessage(ws, raw, state, roomManager, config, metrics) {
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

  if (!state.joinedCode) return;
  const room = roomManager.getRoom(state.joinedCode);
  if (!room) return;

  // 1: Player state (18B client -> 20B broadcast with u16 peerId)
  if (type === 1 && buf.length >= 18) {
    const out = Buffer.allocUnsafe(20);
    out[0] = 1;
    out.writeUInt16LE(state.myId, 1);
    buf.copy(out, 3, 1, 18);
    broadcastFrame(room, state.myId, out, true, config.maxClientBufferedBytes, metrics);
    return;
  }

  // 2: Boss state (22B host -> broadcast verbatim)
  if (type === 2 && state.myId === 1 && buf.length >= 22) {
    broadcastFrame(room, 1, buf, true, config.maxClientBufferedBytes, metrics);
  }
}

/**
 * Handles an incoming JSON control or v1 legacy state message.
 *
 * @param {import("ws").WebSocket} ws
 * @param {import("ws").RawData} raw
 * @param {{ joinedCode: string | null, myId: number }} state
 * @param {ReturnType<import("./rooms.js").createRoomManager>} roomManager
 * @param {{ maxClientBufferedBytes: number }} config
 */
export function handleJsonMessage(ws, raw, state, roomManager, config, metrics) {
  let msg;
  try {
    msg = JSON.parse(raw.toString("utf8"));
  } catch {
    return;
  }
  const t = msg.t;

  if (t === "host") {
    const requested = typeof msg.code === "string" ? msg.code.trim() : "";
    const token = typeof msg.token === "string" ? msg.token : "";
    roomManager.hostRoom(ws, state, requested, token);
    return;
  }

  if (t === "join") {
    const code = typeof msg.code === "string" ? msg.code.trim() : "";
    roomManager.joinRoom(ws, state, code);
    return;
  }

  if (t === "leave") {
    roomManager.cleanupClient(state, true);
    return;
  }

  if (!state.joinedCode) return;
  const room = roomManager.getRoom(state.joinedCode);
  if (!room) return;

  if (t === "p") {
    const fwd = JSON.stringify({
      t: "p",
      id: state.myId,
      pos: msg.pos,
      yaw: msg.yaw,
      coat: !!msg.coat,
      atk: !!msg.atk,
    });
    broadcastFrame(room, state.myId, fwd, false, config.maxClientBufferedBytes, metrics);
  } else if (t === "b" && state.myId === 1) {
    const fwd = JSON.stringify({
      t: "b",
      pos: msg.pos,
      yaw: msg.yaw,
      hp: msg.hp,
      p2: !!msg.p2,
      d: !!msg.d,
    });
    broadcastFrame(room, 1, fwd, false, config.maxClientBufferedBytes, metrics);
  } else if (t === "hit") {
    const hostWs = room.clients.get(1);
    if (hostWs && hostWs.readyState === 1) {
      hostWs.send(JSON.stringify({ t: "hit", dmg: msg.dmg, kb: msg.kb }));
      if (metrics) metrics.jsonPacketsForwarded++;
    }
  }
}
