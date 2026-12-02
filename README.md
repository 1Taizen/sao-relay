# sao-relay

A lightweight, self-hostable Node.js WebSocket room-code relay server built for small-party indie co-op games (initially built for a Godot 4 3D Action-RPG).

## Why sao-relay?

Standard ENet/UDP direct connections and LAN broadcast discovery often fail behind strict NAT, CGNAT, or campus/dormitory client-isolated networks. `sao-relay` provides a minimal, single-dependency (`ws`) 4-digit room-code WebSocket relay with host-authoritative state routing that can be deployed to Render, Fly.io, Railway, or any VPS in minutes.

## Features

- **4-Digit Room Codes**: Instant `host` / `join` room matching with up to 4 players per room.
- **Host-Authoritative Routing**: Forwards player transforms (`p`), host boss state (`b`), and client combat hits (`hit`).
- **Zero Bloat**: Single runtime dependency (`ws`) using native Node.js ESM (`node:http`).
- **Cloud-Ready**: Reads `process.env.PORT` and exposes a plain HTTP health endpoint (`GET /`).

## Quick Start

```bash
npm install
npm start
```

By default, the server listens on port `8765` (or `PORT` environment variable).

## WebSocket Message Protocol (JSON)

| Type | Direction | Description |
| :--- | :--- | :--- |
| `host` | Client → Server | Create a new room (optional custom `code`) |
| `join` | Client → Server | Join an existing room by 4-digit `code` |
| `p` | Bidirectional | Player state broadcast (`pos`, `yaw`, `coat`, `atk`) |
| `b` | Host → Peers | Host-authoritative boss state sync (`pos`, `yaw`, `hp`, `p2`, `d`) |
| `hit` | Peer → Host | Forward damage/knockback hit events to host |

## License

MIT
