# sao-relay Wire Protocol (v2)

`sao-relay` uses a hybrid **JSON + Binary WebSocket** protocol over a single connection. Control messages and reliable hit events use UTF-8 JSON text frames, while high-frequency 20Hz transform updates and RTT measurements use compact little-endian binary frames.

All multi-byte numeric fields are **little-endian** (`LE`).

---

## 1. Binary Fast-Path Frames

Servers advertise binary support during handshake by returning `"bin": true, "v": 2` in `hosted` and `joined` responses.

### `0x01` — Player State (`18B` Client → Server, `20B` Server → Peers)

**Client → Server (`18` bytes)**

| Offset | Size | Type | Field | Description |
| :--- | :--- | :--- | :--- | :--- |
| `0` | `1` | `uint8` | `type` | `0x01` |
| `1` | `4` | `float32` | `pos.x` | World X |
| `5` | `4` | `float32` | `pos.y` | World Y |
| `9` | `4` | `float32` | `pos.z` | World Z |
| `13` | `4` | `float32` | `yaw` | Facing angle (radians) |
| `17` | `1` | `uint8` | `flags` | Bit `0`: `coat_on`, Bit `1`: `is_attacking` |

**Server → Peers (`20` bytes)**

| Offset | Size | Type | Field | Description |
| :--- | :--- | :--- | :--- | :--- |
| `0` | `1` | `uint8` | `type` | `0x01` |
| `1` | `2` | `uint16` | `peer_id` | Assigned sender ID |
| `3` | `17` | `bytes` | `payload` | Verbatim copy of client bytes `[1..17]` |

---

### `0x02` — Boss State (`22B` Host → Server → Peers)

Only accepted from the room host (`id === 1`). Forwarded verbatim to all other peers in the room.

| Offset | Size | Type | Field | Description |
| :--- | :--- | :--- | :--- | :--- |
| `0` | `1` | `uint8` | `type` | `0x02` |
| `1` | `4` | `float32` | `pos.x` | World X |
| `5` | `4` | `float32` | `pos.y` | World Y |
| `9` | `4` | `float32` | `pos.z` | World Z |
| `13` | `4` | `float32` | `yaw` | Facing angle (radians) |
| `17` | `4` | `float32` | `hp` | Current Boss HP |
| `21` | `1` | `uint8` | `flags` | Bit `0`: `phase_two`, Bit `1`: `dormant` |

---

### `0x03` / `0x04` — RTT Ping & Pong (`5B`)

- Client sends `0x03` + 4-byte `uint32` client millisecond timestamp.
- Server immediately echoes `0x04` + the same 4-byte timestamp back to the sender.

---

## 2. JSON Control & Legacy Messages

### Client → Server

| `t` | Payload | Description |
| :--- | :--- | :--- |
| `"host"` | `{ "t": "host", "code"?: "1234", "token"?: "..." }` | Create a room, or resume an existing room during the 15s host grace period if `token` matches. |
| `"join"` | `{ "t": "join", "code": "1234" }` | Join an existing room (max `4` players). |
| `"leave"` | `{ "t": "leave" }` | Graceful leave (immediately closes room if sent by host, bypassing the 15s grace period). |
| `"hit"` | `{ "t": "hit", "dmg": 120.0, "kb": [x, y, z] }` | Forward a client-side hit event to the authoritative host (`id === 1`). |
| `"p"` | `{ "t": "p", "pos": [x,y,z], "yaw": 0.0, "coat": false, "atk": false }` | Legacy v1 JSON player state. |
| `"b"` | `{ "t": "b", "pos": [x,y,z], "yaw": 0.0, "hp": 1000, "p2": false, "d": false }` | Legacy v1 JSON boss state (host only). |

### Server → Client

| `t` | Payload | Description |
| :--- | :--- | :--- |
| `"hosted"` | `{ "t": "hosted", "code", "id": 1, "peers", "token", "bin": true, "v": 2, "resumed"?: true }` | Room created or resumed. Store `token` for automatic host reconnect. |
| `"joined"` | `{ "t": "joined", "code", "id", "peers", "bin": true, "v": 2 }` | Successfully joined room. |
| `"peer_join"` | `{ "t": "peer_join", "id", "peers" }` | Broadcast when another player joins. |
| `"peer_left"` | `{ "t": "peer_left", "id", "peers" }` | Broadcast when a non-host player leaves. |
| `"host_reconnecting"` | `{ "t": "host_reconnecting", "graceSec": 15 }` | Host socket dropped unexpectedly; room is held for `15s`. |
| `"host_resumed"` | `{ "t": "host_resumed", "peers" }` | Host reconnected within the grace window. |
| `"host_left"` | `{ "t": "host_left" }` | Host left gracefully or grace window expired; room closed. |
| `"error"` | `{ "t": "error", "msg": "..." }` | Room not found or full. |

---

## 3. Host Reconnect Grace Period Flow

```mermaid
sequenceDiagram
    participant H as Host (id=1)
    participant S as sao-relay
    participant P as Peers

    H->>S: {"t":"host"}
    S-->>H: {"t":"hosted","code":"3560","token":"abc123","bin":true,"v":2}
    Note over H,S: Host Wi-Fi drops unexpectedly
    S-->>P: {"t":"host_reconnecting","graceSec":15}
    H->>S: {"t":"host","code":"3560","token":"abc123"}
    S-->>H: {"t":"hosted","code":"3560","resumed":true,...}
    S-->>P: {"t":"host_resumed","peers":[1,2]}
```

---

## 4. Server Safeguards & Limits

- **Max Payload**: `4096` bytes per WebSocket message.
- **Heartbeat**: WebSocket `ping()` every `20,000` ms; unresponsive sockets are terminated.
- **Backpressure Drop**: High-frequency transform packets (`0x01`, `0x02`, `p`, `b`) are skipped for any recipient whose `ws.bufferedAmount >= 16384` bytes. Reliable `hit` and control messages are never dropped by backpressure.
