import { after, before, describe, it } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import WebSocket from "ws";
import { createRelayServer } from "../src/server.js";
import { loadConfig } from "../src/config.js";

const __dirname = dirname(fileURLToPath(import.meta.url));
const SERVER_PATH = join(__dirname, "..", "relay_server.js");

class TestClient {
  constructor(url) {
    this.ws = new WebSocket(url);
    this.jsonQueue = [];
    this.binQueue = [];
    this.waiters = [];

    this.ws.on("message", (raw, isBinary) => {
      if (isBinary) {
        const buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
        this.binQueue.push(buf);
      } else {
        const msg = JSON.parse(raw.toString("utf8"));
        this.jsonQueue.push(msg);
      }
      this._flushWaiters();
    });
  }

  async open(timeoutMs = 3000) {
    if (this.ws.readyState === WebSocket.OPEN) return;
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("WebSocket open timeout")), timeoutMs);
      this.ws.once("open", () => {
        clearTimeout(timer);
        resolve();
      });
      this.ws.once("error", (err) => {
        clearTimeout(timer);
        reject(err);
      });
    });
  }

  sendJson(obj) {
    this.ws.send(JSON.stringify(obj));
  }

  sendBinary(buf) {
    this.ws.send(buf, { binary: true });
  }

  _flushWaiters() {
    for (let i = this.waiters.length - 1; i >= 0; i--) {
      const w = this.waiters[i];
      if (w.kind === "json") {
        const idx = this.jsonQueue.findIndex(w.predicate);
        if (idx !== -1) {
          const [item] = this.jsonQueue.splice(idx, 1);
          this.waiters.splice(i, 1);
          clearTimeout(w.timer);
          w.resolve(item);
        }
      } else if (w.kind === "bin") {
        const idx = this.binQueue.findIndex(w.predicate);
        if (idx !== -1) {
          const [item] = this.binQueue.splice(idx, 1);
          this.waiters.splice(i, 1);
          clearTimeout(w.timer);
          w.resolve(item);
        }
      }
    }
  }

  nextJson(predicate = () => true, timeoutMs = 3000) {
    const idx = this.jsonQueue.findIndex(predicate);
    if (idx !== -1) {
      return Promise.resolve(this.jsonQueue.splice(idx, 1)[0]);
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const pos = this.waiters.findIndex((w) => w.resolve === resolve);
        if (pos !== -1) this.waiters.splice(pos, 1);
        reject(new Error(`Timed out waiting for JSON message after ${timeoutMs}ms`));
      }, timeoutMs);
      this.waiters.push({ kind: "json", predicate, resolve, reject, timer });
    });
  }

  nextBinary(predicate = () => true, timeoutMs = 3000) {
    const idx = this.binQueue.findIndex(predicate);
    if (idx !== -1) {
      return Promise.resolve(this.binQueue.splice(idx, 1)[0]);
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const pos = this.waiters.findIndex((w) => w.resolve === resolve);
        if (pos !== -1) this.waiters.splice(pos, 1);
        reject(new Error(`Timed out waiting for binary message after ${timeoutMs}ms`));
      }, timeoutMs);
      this.waiters.push({ kind: "bin", predicate, resolve, reject, timer });
    });
  }

  async close() {
    if (this.ws.readyState === WebSocket.CLOSED) return;
    await new Promise((resolve) => {
      this.ws.once("close", resolve);
      this.ws.close();
      setTimeout(resolve, 500);
    });
  }

  terminate() {
    this.ws.terminate();
  }
}

describe("sao-relay v2 integration tests", () => {
  let child;
  let port;
  let baseUrl;
  let wsUrl;

  before(async () => {
    child = spawn(process.execPath, [SERVER_PATH], {
      env: { ...process.env, PORT: "0" },
      stdio: ["ignore", "pipe", "pipe"],
    });

    port = await new Promise((resolve, reject) => {
      let stdout = "";
      let stderr = "";
      const timer = setTimeout(() => {
        reject(new Error(`Server failed to start within 5s. stdout=${stdout} stderr=${stderr}`));
      }, 5000);

      child.stdout.on("data", (chunk) => {
        stdout += chunk.toString("utf8");
        const match = stdout.match(/listening on port (\d+)/);
        if (match) {
          clearTimeout(timer);
          resolve(Number(match[1]));
        }
      });

      child.stderr.on("data", (chunk) => {
        stderr += chunk.toString("utf8");
      });

      child.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Error(`Server exited early with code ${code}. stderr=${stderr}`));
      });
    });

    baseUrl = `http://127.0.0.1:${port}`;
    wsUrl = `ws://127.0.0.1:${port}`;
  });

  after(async () => {
    if (child && !child.killed) {
      await new Promise((resolve) => {
        child.once("exit", resolve);
        child.kill();
        setTimeout(resolve, 1000);
      });
    }
  });

  it("GET / returns v2 health text", async () => {
    const res = await fetch(`${baseUrl}/`);
    assert.equal(res.status, 200);
    const text = await res.text();
    assert.match(text, /^SAO Aincrad Relay OK \(active rooms: \d+, v2\)/);
  });

  it("GET /health returns JSON status payload", async () => {
    const res = await fetch(`${baseUrl}/health`);
    assert.equal(res.status, 200);
    assert.match(res.headers.get("content-type") || "", /application\/json/);
    const body = await res.json();
    assert.equal(body.status, "ok");
    assert.equal(typeof body.version, "string");
    assert.ok(body.version.length > 0);
    assert.equal(typeof body.uptimeSec, "number");
    assert.ok(body.uptimeSec >= 0);
    assert.equal(typeof body.activeRooms, "number");
    assert.equal(typeof body.activeConnections, "number");
    assert.equal(typeof body.memoryMB, "number");
    assert.ok(body.memoryMB > 0);
  });

  it("handles room creation, joining up to 4 players, full room, and unknown room", async () => {
    const clients = Array.from({ length: 5 }, () => new TestClient(wsUrl));
    try {
      await Promise.all(clients.map((c) => c.open()));

      const [c1, c2, c3, c4, c5] = clients;
      c1.sendJson({ t: "host", code: "4321" });
      const hosted = await c1.nextJson((m) => m.t === "hosted");
      assert.equal(hosted.code, "4321");
      assert.equal(hosted.id, 1);
      assert.equal(hosted.bin, true);
      assert.equal(hosted.v, 2);
      assert.equal(typeof hosted.token, "string");
      assert.deepEqual(hosted.peers, [1]);

      c2.sendJson({ t: "join", code: "4321" });
      const j2 = await c2.nextJson((m) => m.t === "joined");
      assert.equal(j2.id, 2);
      assert.equal(j2.bin, true);
      assert.deepEqual(j2.peers, [1, 2]);
      const pJoin2 = await c1.nextJson((m) => m.t === "peer_join" && m.id === 2);
      assert.deepEqual(pJoin2.peers, [1, 2]);

      c3.sendJson({ t: "join", code: "4321" });
      const j3 = await c3.nextJson((m) => m.t === "joined");
      assert.equal(j3.id, 3);

      c4.sendJson({ t: "join", code: "4321" });
      const j4 = await c4.nextJson((m) => m.t === "joined");
      assert.equal(j4.id, 4);

      c5.sendJson({ t: "join", code: "4321" });
      const fullErr = await c5.nextJson((m) => m.t === "error");
      assert.match(fullErr.msg, /已滿/);

      c5.sendJson({ t: "join", code: "9999" });
      const missingErr = await c5.nextJson((m) => m.t === "error");
      assert.match(missingErr.msg, /找不到房號 9999/);
    } finally {
      await Promise.all(clients.map((c) => c.close()));
    }
  });

  it("forwards Binary 0x01 player state (18B -> 20B)", async () => {
    const host = new TestClient(wsUrl);
    const peer = new TestClient(wsUrl);
    try {
      await Promise.all([host.open(), peer.open()]);
      host.sendJson({ t: "host", code: "5101" });
      await host.nextJson((m) => m.t === "hosted");

      peer.sendJson({ t: "join", code: "5101" });
      await peer.nextJson((m) => m.t === "joined");

      const pkt = Buffer.alloc(18);
      pkt.writeUInt8(1, 0);
      pkt.writeFloatLE(12.5, 1);
      pkt.writeFloatLE(0.25, 5);
      pkt.writeFloatLE(-48.75, 9);
      pkt.writeFloatLE(1.5, 13);
      pkt.writeUInt8(3, 17);
      peer.sendBinary(pkt);

      const fwd = await host.nextBinary((b) => b[0] === 1);
      assert.equal(fwd.length, 20);
      assert.equal(fwd.readUInt16LE(1), 2);
      assert.ok(Math.abs(fwd.readFloatLE(3) - 12.5) < 0.001);
      assert.ok(Math.abs(fwd.readFloatLE(7) - 0.25) < 0.001);
      assert.ok(Math.abs(fwd.readFloatLE(11) - -48.75) < 0.001);
      assert.ok(Math.abs(fwd.readFloatLE(15) - 1.5) < 0.001);
      assert.equal(fwd.readUInt8(19), 3);
    } finally {
      await Promise.all([host.close(), peer.close()]);
    }
  });

  it("forwards Binary 0x02 boss state only from host", async () => {
    const host = new TestClient(wsUrl);
    const peer = new TestClient(wsUrl);
    try {
      await Promise.all([host.open(), peer.open()]);
      host.sendJson({ t: "host", code: "5102" });
      await host.nextJson((m) => m.t === "hosted");
      peer.sendJson({ t: "join", code: "5102" });
      await peer.nextJson((m) => m.t === "joined");

      // Non-host 0x02 must be ignored
      const spoof = Buffer.alloc(22);
      spoof.writeUInt8(2, 0);
      peer.sendBinary(spoof);
      await assert.rejects(() => host.nextBinary((b) => b[0] === 2, 150));

      // Host 0x02 must be forwarded verbatim
      const bossPkt = Buffer.alloc(22);
      bossPkt.writeUInt8(2, 0);
      bossPkt.writeFloatLE(0.0, 1);
      bossPkt.writeFloatLE(0.5, 5);
      bossPkt.writeFloatLE(-145.0, 9);
      bossPkt.writeFloatLE(3.14, 13);
      bossPkt.writeFloatLE(8500.0, 17);
      bossPkt.writeUInt8(1, 21);
      host.sendBinary(bossPkt);

      const fwd = await peer.nextBinary((b) => b[0] === 2);
      assert.equal(fwd.length, 22);
      assert.ok(Math.abs(fwd.readFloatLE(9) - -145.0) < 0.001);
      assert.ok(Math.abs(fwd.readFloatLE(17) - 8500.0) < 0.001);
      assert.equal(fwd.readUInt8(21), 1);
    } finally {
      await Promise.all([host.close(), peer.close()]);
    }
  });

  it("echoes Binary 0x03 ping as 0x04 pong", async () => {
    const client = new TestClient(wsUrl);
    try {
      await client.open();
      const ping = Buffer.alloc(5);
      ping.writeUInt8(3, 0);
      ping.writeUInt32LE(123456789, 1);
      client.sendBinary(ping);

      const pong = await client.nextBinary((b) => b[0] === 4);
      assert.equal(pong.length, 5);
      assert.equal(pong.readUInt32LE(1), 123456789);
    } finally {
      await client.close();
    }
  });

  it("supports legacy v1 JSON p, b, and hit forwarding", async () => {
    const host = new TestClient(wsUrl);
    const peer = new TestClient(wsUrl);
    try {
      await Promise.all([host.open(), peer.open()]);
      host.sendJson({ t: "host", code: "5103" });
      await host.nextJson((m) => m.t === "hosted");
      peer.sendJson({ t: "join", code: "5103" });
      await peer.nextJson((m) => m.t === "joined");

      peer.sendJson({ t: "p", pos: [1, 2, 3], yaw: 0.5, coat: true, atk: false });
      const pFwd = await host.nextJson((m) => m.t === "p");
      assert.equal(pFwd.id, 2);
      assert.deepEqual(pFwd.pos, [1, 2, 3]);
      assert.equal(pFwd.coat, true);

      host.sendJson({ t: "b", pos: [0, 0, -145], yaw: 1.2, hp: 5000, p2: true, d: false });
      const bFwd = await peer.nextJson((m) => m.t === "b");
      assert.equal(bFwd.hp, 5000);
      assert.equal(bFwd.p2, true);

      peer.sendJson({ t: "hit", dmg: 2000, kb: [0, 0, -2] });
      const hitFwd = await host.nextJson((m) => m.t === "hit");
      assert.equal(hitFwd.dmg, 2000);
      assert.deepEqual(hitFwd.kb, [0, 0, -2]);
    } finally {
      await Promise.all([host.close(), peer.close()]);
    }
  });

  it("holds room during 15s grace period on unexpected host drop and allows token resume", async () => {
    const host = new TestClient(wsUrl);
    const hostResume = new TestClient(wsUrl);
    const peer = new TestClient(wsUrl);
    try {
      await Promise.all([host.open(), peer.open()]);
      host.sendJson({ t: "host", code: "5104" });
      const hosted = await host.nextJson((m) => m.t === "hosted");

      peer.sendJson({ t: "join", code: "5104" });
      await peer.nextJson((m) => m.t === "joined");

      // Simulate unexpected network drop
      host.terminate();
      const reconnecting = await peer.nextJson((m) => m.t === "host_reconnecting");
      assert.equal(reconnecting.graceSec, 15);

      await hostResume.open();
      hostResume.sendJson({ t: "host", code: "5104", token: hosted.token });
      const resumed = await hostResume.nextJson((m) => m.t === "hosted");
      assert.equal(resumed.resumed, true);
      assert.equal(resumed.code, "5104");
      assert.deepEqual(resumed.peers, [2, 1]);

      const hostResumed = await peer.nextJson((m) => m.t === "host_resumed");
      assert.deepEqual(hostResumed.peers, [2, 1]);
    } finally {
      await Promise.all([hostResume.close(), peer.close()]);
    }
  });

  it("closes room immediately when host sends graceful leave", async () => {
    const host = new TestClient(wsUrl);
    const peer = new TestClient(wsUrl);
    try {
      await Promise.all([host.open(), peer.open()]);
      host.sendJson({ t: "host", code: "5105" });
      await host.nextJson((m) => m.t === "hosted");
      peer.sendJson({ t: "join", code: "5105" });
      await peer.nextJson((m) => m.t === "joined");

      host.sendJson({ t: "leave" });
      const left = await peer.nextJson((m) => m.t === "host_left", 1000);
      assert.equal(left.t, "host_left");
    } finally {
      await Promise.all([host.close(), peer.close()]);
    }
  });

  it("GET /metrics tracks room, packet, and host resume counters", async () => {
    const beforeRes = await fetch(`${baseUrl}/metrics`);
    assert.equal(beforeRes.status, 200);
    assert.match(beforeRes.headers.get("content-type") || "", /application\/json/);
    const before = await beforeRes.json();
    for (const key of [
      "roomsCreated",
      "binaryPacketsForwarded",
      "jsonPacketsForwarded",
      "droppedBackpressure",
      "hostResumes",
      "activeRooms",
      "activeConnections",
    ]) {
      assert.equal(typeof before[key], "number", `expected numeric metric ${key}`);
    }

    const host = new TestClient(wsUrl);
    const hostResume = new TestClient(wsUrl);
    const peer = new TestClient(wsUrl);
    try {
      await Promise.all([host.open(), peer.open()]);
      host.sendJson({ t: "host", code: "5106" });
      const hosted = await host.nextJson((m) => m.t === "hosted");
      peer.sendJson({ t: "join", code: "5106" });
      await peer.nextJson((m) => m.t === "joined");

      const pkt = Buffer.alloc(18);
      pkt.writeUInt8(1, 0);
      peer.sendBinary(pkt);
      await host.nextBinary((b) => b[0] === 1);

      peer.sendJson({ t: "p", pos: [1, 2, 3], yaw: 0.5, coat: false, atk: false });
      await host.nextJson((m) => m.t === "p");

      peer.sendJson({ t: "hit", dmg: 100, kb: [0, 0, -1] });
      await host.nextJson((m) => m.t === "hit");

      host.terminate();
      await peer.nextJson((m) => m.t === "host_reconnecting");

      await hostResume.open();
      hostResume.sendJson({ t: "host", code: "5106", token: hosted.token });
      const resumed = await hostResume.nextJson((m) => m.t === "hosted");
      assert.equal(resumed.resumed, true);
      await peer.nextJson((m) => m.t === "host_resumed");

      const duringRes = await fetch(`${baseUrl}/metrics`);
      assert.equal(duringRes.status, 200);
      const during = await duringRes.json();
      assert.equal(during.roomsCreated, before.roomsCreated + 1);
      assert.equal(during.binaryPacketsForwarded, before.binaryPacketsForwarded + 1);
      assert.equal(during.jsonPacketsForwarded, before.jsonPacketsForwarded + 2);
      assert.equal(during.hostResumes, before.hostResumes + 1);
      assert.ok(during.droppedBackpressure >= before.droppedBackpressure);
      assert.ok(during.activeRooms >= 1);
      assert.ok(during.activeConnections >= 2);
    } finally {
      await Promise.all([hostResume.close(), peer.close()]);
    }
  });
});

describe("sao-relay v2 security guards", () => {
  async function startTestServer(options) {
    const { server, wss } = createRelayServer({ port: 0, ...options });
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    const wsUrl = `ws://127.0.0.1:${addr.port}`;
    const stop = async () => {
      for (const client of wss.clients) {
        client.terminate();
      }
      await new Promise((resolve) => wss.close(resolve));
      await new Promise((resolve) => server.close(resolve));
    };
    return { wsUrl, stop };
  }

  it("enforces MAX_CONN_PER_IP and frees slots on disconnect", async () => {
    const { wsUrl, stop } = await startTestServer({ maxConnPerIp: 2 });
    const c1 = new TestClient(wsUrl);
    const c2 = new TestClient(wsUrl);
    let c3;
    let c4;
    try {
      await Promise.all([c1.open(), c2.open()]);

      c3 = new TestClient(wsUrl);
      const closedPromise = new Promise((resolve) => {
        c3.ws.once("close", (code) => resolve(code));
      });
      await c3.open();
      const err = await c3.nextJson((m) => m.t === "error");
      assert.match(err.msg, /連線數已達上限/);
      assert.equal(await closedPromise, 1008);

      await c1.close();
      c4 = new TestClient(wsUrl);
      await c4.open();
      c4.sendJson({ t: "host", code: "6001" });
      const hosted = await c4.nextJson((m) => m.t === "hosted");
      assert.equal(hosted.code, "6001");
    } finally {
      await Promise.all([c1.close(), c2.close(), c3?.close(), c4?.close()]);
      await stop();
    }
  });

  it("enforces MAX_MSG_PER_SEC without blocking normal traffic", async () => {
    const { wsUrl, stop } = await startTestServer({ maxMsgPerSec: 5 });
    const client = new TestClient(wsUrl);
    try {
      await client.open();
      const closedPromise = new Promise((resolve) => {
        client.ws.once("close", (code) => resolve(code));
      });

      const ping = Buffer.alloc(5);
      ping.writeUInt8(3, 0);
      for (let i = 0; i < 5; i++) {
        ping.writeUInt32LE(i + 1, 1);
        client.sendBinary(ping);
      }
      for (let i = 0; i < 5; i++) {
        const pong = await client.nextBinary((b) => b[0] === 4);
        assert.equal(pong.readUInt32LE(1), i + 1);
      }

      // 6th message within the same 1s window triggers rate limit
      ping.writeUInt32LE(6, 1);
      client.sendBinary(ping);
      const err = await client.nextJson((m) => m.t === "error");
      assert.match(err.msg, /頻繁/);
      assert.equal(await closedPromise, 1008);
    } finally {
      await client.close();
      await stop();
    }
  });

  it("enforces MAX_ROOMS limit", async () => {
    const { wsUrl, stop } = await startTestServer({ maxRooms: 2 });
    const h1 = new TestClient(wsUrl);
    const h2 = new TestClient(wsUrl);
    const h3 = new TestClient(wsUrl);
    try {
      await Promise.all([h1.open(), h2.open(), h3.open()]);
      h1.sendJson({ t: "host", code: "6101" });
      await h1.nextJson((m) => m.t === "hosted");

      h2.sendJson({ t: "host", code: "6102" });
      await h2.nextJson((m) => m.t === "hosted");

      h3.sendJson({ t: "host", code: "6103" });
      const err = await h3.nextJson((m) => m.t === "error");
      assert.match(err.msg, /房間數已達上限/);
    } finally {
      await Promise.all([h1.close(), h2.close(), h3.close()]);
      await stop();
    }
  });

  it("throttles repeated failed join attempts", async () => {
    const { wsUrl, stop } = await startTestServer({ joinMaxAttempts: 3, joinWindowMs: 5000 });
    const client = new TestClient(wsUrl);
    try {
      await client.open();
      for (let i = 0; i < 3; i++) {
        client.sendJson({ t: "join", code: `900${i}` });
        const err = await client.nextJson((m) => m.t === "error");
        assert.match(err.msg, /找不到房號/);
      }

      client.sendJson({ t: "join", code: "9009" });
      const throttled = await client.nextJson((m) => m.t === "error");
      assert.match(throttled.msg, /嘗試加入過於頻繁/);
    } finally {
      await client.close();
      await stop();
    }
  });
});

describe("sao-relay v2 ops config & graceful shutdown", () => {
  it("loads custom environment config options", () => {
    const keys = [
      "PORT",
      "MAX_PLAYERS",
      "MAX_ROOMS",
      "HEARTBEAT_INTERVAL_MS",
      "HOST_GRACE_MS",
      "MAX_CLIENT_BUFFERED_BYTES",
      "ALLOWED_ORIGINS",
    ];
    const saved = Object.fromEntries(keys.map((k) => [k, process.env[k]]));
    try {
      process.env.PORT = "9900";
      process.env.MAX_PLAYERS = "6";
      process.env.MAX_ROOMS = "42";
      process.env.HEARTBEAT_INTERVAL_MS = "10000";
      process.env.HOST_GRACE_MS = "5000";
      process.env.MAX_CLIENT_BUFFERED_BYTES = "32768";
      process.env.ALLOWED_ORIGINS = "https://game.example.com, http://localhost:3000";

      const cfg = loadConfig();
      assert.equal(cfg.port, 9900);
      assert.equal(cfg.maxPlayers, 6);
      assert.equal(cfg.maxRooms, 42);
      assert.equal(cfg.heartbeatIntervalMs, 10000);
      assert.equal(cfg.hostGraceMs, 5000);
      assert.equal(cfg.maxClientBufferedBytes, 32768);
      assert.deepEqual(cfg.allowedOrigins, ["https://game.example.com", "http://localhost:3000"]);
    } finally {
      for (const k of keys) {
        if (saved[k] === undefined) {
          delete process.env[k];
        } else {
          process.env[k] = saved[k];
        }
      }
    }
  });

  it("enforces ALLOWED_ORIGINS when configured", async () => {
    const { server, shutdown } = createRelayServer({
      port: 0,
      allowedOrigins: ["https://allowed.example.com"],
    });
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    const wsUrl = `ws://127.0.0.1:${addr.port}`;

    try {
      await assert.rejects(
        () =>
          new Promise((resolve, reject) => {
            const ws = new WebSocket(wsUrl, { headers: { Origin: "https://evil.example.com" } });
            ws.once("open", () => {
              ws.close();
              resolve();
            });
            ws.once("unexpected-response", (_req, res) => {
              reject(new Error(`HTTP ${res.statusCode}`));
            });
            ws.once("error", reject);
          }),
        /HTTP 403/
      );

      await new Promise((resolve, reject) => {
        const ws = new WebSocket(wsUrl, { headers: { Origin: "https://allowed.example.com" } });
        ws.once("open", () => {
          ws.close();
          resolve();
        });
        ws.once("error", reject);
      });
    } finally {
      await shutdown();
    }
  });

  it("notifies clients, clears timers, and closes servers on graceful shutdown", async () => {
    const { server, shutdown } = createRelayServer({ port: 0, hostGraceMs: 10000 });
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    const wsUrl = `ws://127.0.0.1:${addr.port}`;

    const host = new TestClient(wsUrl);
    const peer = new TestClient(wsUrl);
    try {
      await Promise.all([host.open(), peer.open()]);
      host.sendJson({ t: "host", code: "7001" });
      await host.nextJson((m) => m.t === "hosted");
      peer.sendJson({ t: "join", code: "7001" });
      await peer.nextJson((m) => m.t === "joined");

      // Trigger an active hostGraceTimer so shutdown must clear it cleanly
      host.terminate();
      await peer.nextJson((m) => m.t === "host_reconnecting");

      const peerClosed = new Promise((resolve) => {
        peer.ws.once("close", (code) => resolve(code));
      });

      await shutdown("SIGTERM");

      const notice = await peer.nextJson((m) => m.t === "server_shutdown");
      assert.equal(notice.reason, "SIGTERM");
      assert.equal(await peerClosed, 1001);
      assert.equal(server.listening, false);
    } finally {
      await Promise.all([host.close(), peer.close()]);
      await shutdown();
    }
  });
});
