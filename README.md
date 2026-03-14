# rust-webrtc-signaling

Lightweight WebRTC signaling server and client library built on Tokio and WebSocket.

This crate provides the signaling layer needed to establish WebRTC peer-to-peer connections. It handles SDP offer/answer exchange, ICE candidate forwarding, and peer discovery — all over a simple WebSocket transport.

## Features

- Async WebSocket signaling server (Tokio-based)
- Async signaling client with reconnection support
- JSON-based signaling protocol (SDP, ICE candidates, peer events)
- Room-based peer routing
- Heartbeat/keepalive with configurable timeouts
- Clean shutdown support
- Minimal dependencies

## Quick Start

### Server

```rust
use webrtc_signaling::{SignalingServer, ServerConfig};

#[tokio::main]
async fn main() {
    let config = ServerConfig {
        bind_addr: "0.0.0.0:9090".to_string(),
        ..Default::default()
    };

    let server = SignalingServer::new(config);
    server.run().await.unwrap();
}
```

### Client

```rust
use webrtc_signaling::{SignalingClient, ClientConfig, SignalingMessage};

#[tokio::main]
async fn main() {
    let config = ClientConfig {
        server_url: "ws://localhost:9090".to_string(),
        peer_id: "my-peer".to_string(),
        room: Some("demo".to_string()),
        ..Default::default()
    };

    let client = SignalingClient::new(config);
    let mut conn = client.connect().await.unwrap();

    while let Some(msg) = conn.rx.recv().await {
        match msg {
            SignalingMessage::Offer { from, sdp, .. } => {
                println!("Offer from {}", from);
                // Create WebRTC answer and send back
            }
            SignalingMessage::IceCandidate { from, candidate, .. } => {
                println!("ICE candidate from {}: {}", from, candidate);
            }
            _ => {}
        }
    }
}
```

## Protocol

All messages are JSON-encoded and use a `type` field for routing:

| Message Type | Direction | Description |
|---|---|---|
| `register` | Client → Server | Register peer with ID, room, and optional metadata |
| `registered` | Server → Client | Confirmation of registration |
| `peer_joined` | Server → Client | A new peer joined the room |
| `peer_left` | Server → Client | A peer left the room |
| `peer_list` | Server → Client | List of peers currently in the room |
| `offer` | Client → Server → Client | SDP offer routed to target peer |
| `answer` | Client → Server → Client | SDP answer routed to target peer |
| `ice_candidate` | Client → Server → Client | ICE candidate routed to target peer |
| `ping` / `pong` | Both | Heartbeat keepalive |
| `error` | Server → Client | Error notification |

## Architecture

```
┌──────────┐         WebSocket          ┌──────────────────┐
│  Peer A  │ ◄─────────────────────────► │                  │
└──────────┘    register, offer,         │   Signaling      │
                answer, ice_candidate    │   Server         │
┌──────────┐         WebSocket          │                  │
│  Peer B  │ ◄─────────────────────────► │  (routes msgs    │
└──────────┘                             │   by peer_id)    │
                                         └──────────────────┘
```

## Configuration

### ServerConfig

| Field | Default | Description |
|---|---|---|
| `bind_addr` | `0.0.0.0:9090` | Address to bind the WebSocket server |
| `heartbeat_interval_secs` | `5` | Interval between heartbeat pings |
| `heartbeat_timeout_secs` | `20` | Timeout before disconnecting unresponsive peer |
| `default_room` | `"default"` | Room for peers that don't specify one |

### ClientConfig

| Field | Default | Description |
|---|---|---|
| `server_url` | `ws://localhost:9090` | WebSocket URL of the signaling server |
| `peer_id` | `""` | Unique identifier for this peer |
| `room` | `None` | Room to join |
| `connect_timeout_secs` | `10` | Connection timeout |
| `auto_reconnect` | `true` | Reconnect on disconnect |
| `reconnect_delay_secs` | `2` | Delay between reconnection attempts |

## License

MIT
