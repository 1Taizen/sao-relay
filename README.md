# sao-relay (v2)

[![CI](https://github.com/1Taizen/sao-relay/actions/workflows/ci.yml/badge.svg)](https://github.com/1Taizen/sao-relay/actions/workflows/ci.yml)

A lightweight, self-hostable Node.js WebSocket room-code relay server built for small-party indie co-op games (originally built for a Godot 4 3D Action-RPG).

## Why `sao-relay`?

Standard ENet/UDP direct connections and LAN broadcast discovery often fail behind strict NAT, CGNAT, or campus/dormitory client-isolated networks. `sao-relay` provides a minimal, single-dependency (`ws`) 4-digit room-code WebSocket relay with host-authoritative routing, binary fast-path forwarding, and automatic reconnect protection that deploys to Render, Fly.io, Railway, or any home/VPS machine in minutes.

## Architecture

```mermaid
flowchart LR
    H["Host Client (id = 1)"] <-- "Binary 0x01/0x02/0x03/0x04 + JSON" --> R["sao-relay (Node.js + ws)"]
    P2["Peer #2"] <-- "Binary 0x01/0x02/0x03/0x04 + JSON" --> R
    P3["Peer #3"] <-- "Binary 0x01/0x02/0x03/0x04 + JSON" --> R
    P4["Peer #4"] <-- "Binary 0x01/0x02/0x03/0x04 + JSON" --> R
```

## Key Features (v2)

- **4-Digit Room Codes**: Instant `host` / `join` room matching with up to `4` players per room.
- **Binary Fast-Path**: Fixed-size binary frames (`18B`/`20B` player transforms, `22B` boss state, `5B` RTT ping/pong) forwarded without `JSON.parse`/`JSON.stringify` overhead, while remaining **100% backward-compatible** with v1 JSON clients.
- **Low-Latency Tuning**: Disables Nagle's algorithm (`socket.setNoDelay(true)`), disables `perMessageDeflate` compression, caps `maxPayload` at `4096` bytes, and applies per-client backpressure protection (`bufferedAmount < 16384`).
- **20s Heartbeat & 15s Host Grace Period**: Cleans up dead sockets every `20s` via WebSocket Ping/Pong, and holds the room for `15s` on unexpected host drops so the host can reconnect seamlessly using `hostToken`.
- **Single Runtime Dependency**: Built on native Node.js ESM (`node:http`) + `ws`.

## Quick Start

```bash
npm install
npm start
```

By default, the server listens on port `8765` (or the `PORT` environment variable).

### Health Check

```bash
curl http://localhost:8765/
# SAO Aincrad Relay OK (active rooms: 0, v2)
```

## Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `8765` | HTTP & WebSocket listening port |

## Protocol Summary

See [PROTOCOL.md](./PROTOCOL.md) for full byte-by-byte binary frame layouts, JSON control messages, and reconnect sequence diagrams.

| Frame / Type | Format | Direction | Purpose |
| :--- | :--- | :--- | :--- |
| `0x01` | Binary (`18B` → `20B`) | Bidirectional | Player position, yaw, coat & attack flags |
| `0x02` | Binary (`22B`) | Host → Peers | Boss position, yaw, HP, phase-2 & dormant flags |
| `0x03` / `0x04` | Binary (`5B`) | Client ↔ Server | RTT latency Ping / Pong echo |
| `host` / `join` / `leave` | JSON | Client → Server | Room lifecycle & `hostToken` resume |
| `p` / `b` / `hit` | JSON | Relay | Legacy v1 state sync & reliable client hit events |

## License

MIT
