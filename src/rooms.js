import { sendJson } from "./protocol.js";

function generateToken() {
  return Math.random().toString(36).slice(2, 10);
}

function getPeerIds(room) {
  return Array.from(room.clients.keys());
}

/**
 * Creates a room manager handling room lifecycle, joins, and host reconnect grace periods.
 *
 * @param {{ maxPlayers: number, maxRooms: number, hostGraceMs: number, joinMaxAttempts: number, joinWindowMs: number }} config
 * @param {{ roomsCreated: number, hostResumes: number }} [metrics]
 */
export function createRoomManager(config, metrics) {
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
  /** @type {Map<string, { count: number, resetAt: number }>} */
  const joinAttempts = new Map();

  function generateCode() {
    for (let i = 0; i < 64; i++) {
      const code = String(Math.floor(1000 + Math.random() * 9000));
      if (!rooms.has(code)) return code;
    }
    return String(Math.floor(1000 + Math.random() * 9000));
  }

  function cleanupClient(state, isGraceful = false) {
    if (!state.joinedCode || !rooms.has(state.joinedCode)) return;
    const code = state.joinedCode;
    const id = state.myId;
    state.joinedCode = null;
    state.myId = 0;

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
          sendJson(client, {
            t: "host_reconnecting",
            graceSec: Math.round(config.hostGraceMs / 1000),
          });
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
        }, config.hostGraceMs);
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

  function hostRoom(ws, state, requestedCode, token) {
    cleanupClient(state, true);
    const existingRoom = requestedCode ? rooms.get(requestedCode) : null;

    if (
      existingRoom &&
      existingRoom.hostGraceTimer !== null &&
      token &&
      token === existingRoom.hostToken
    ) {
      clearTimeout(existingRoom.hostGraceTimer);
      existingRoom.hostGraceTimer = null;
      existingRoom.clients.set(1, ws);
      state.joinedCode = requestedCode;
      state.myId = 1;
      const peers = getPeerIds(existingRoom);
      if (metrics) metrics.hostResumes++;
      sendJson(ws, {
        t: "hosted",
        code: requestedCode,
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

    if (config.maxRooms > 0 && rooms.size >= config.maxRooms) {
      sendJson(ws, { t: "error", msg: "伺服器房間數已達上限，請稍後再試" });
      return;
    }

    const code = requestedCode && !rooms.has(requestedCode) ? requestedCode : generateCode();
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
    if (metrics) metrics.roomsCreated++;
    state.joinedCode = code;
    state.myId = 1;
    sendJson(ws, { t: "hosted", code, id: 1, peers: [1], token: hostToken, bin: true, v: 2 });
  }

  function isJoinThrottled(ip) {
    if (!ip || config.joinMaxAttempts <= 0) return false;
    const now = Date.now();
    const entry = joinAttempts.get(ip);
    if (!entry) return false;
    if (now >= entry.resetAt) {
      joinAttempts.delete(ip);
      return false;
    }
    return entry.count >= config.joinMaxAttempts;
  }

  function recordFailedJoin(ip) {
    if (!ip || config.joinMaxAttempts <= 0) return;
    const now = Date.now();
    const entry = joinAttempts.get(ip);
    if (!entry || now >= entry.resetAt) {
      joinAttempts.set(ip, { count: 1, resetAt: now + config.joinWindowMs });
    } else {
      entry.count++;
    }
  }

  function joinRoom(ws, state, code) {
    cleanupClient(state, true);
    if (isJoinThrottled(state.ip)) {
      sendJson(ws, { t: "error", msg: "嘗試加入過於頻繁，請稍後再試" });
      return;
    }
    const room = rooms.get(code);
    if (!room) {
      recordFailedJoin(state.ip);
      sendJson(ws, { t: "error", msg: `找不到房號 ${code}` });
      return;
    }
    if (room.clients.size >= config.maxPlayers) {
      sendJson(ws, { t: "error", msg: `房號 ${code} 已滿（上限 ${config.maxPlayers} 人）` });
      return;
    }
    state.myId = room.nextId++;
    state.joinedCode = code;
    room.clients.set(state.myId, ws);
    const peers = getPeerIds(room);
    sendJson(ws, { t: "joined", code, id: state.myId, peers, bin: true, v: 2 });
    for (const [pid, client] of room.clients.entries()) {
      if (pid !== state.myId) {
        sendJson(client, { t: "peer_join", id: state.myId, peers });
      }
    }
  }

  function clearAllTimers() {
    for (const room of rooms.values()) {
      if (room.hostGraceTimer !== null) {
        clearTimeout(room.hostGraceTimer);
        room.hostGraceTimer = null;
      }
    }
  }

  return {
    get activeCount() {
      return rooms.size;
    },
    getRoom(code) {
      return rooms.get(code);
    },
    hostRoom,
    joinRoom,
    cleanupClient,
    clearAllTimers,
  };
}
