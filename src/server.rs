use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, RwLock};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

use crate::error::SignalingError;
use crate::protocol::{PeerInfo, SignalingMessage};

/// Configuration for the signaling server.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Address to bind the WebSocket server to.
    pub bind_addr: String,
    /// Heartbeat interval in seconds.
    pub heartbeat_interval_secs: u64,
    /// Maximum time without a pong before disconnecting a peer (seconds).
    pub heartbeat_timeout_secs: u64,
    /// Default room name for peers that don't specify one.
    pub default_room: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: "0.0.0.0:9090".to_string(),
            heartbeat_interval_secs: 5,
            heartbeat_timeout_secs: 20,
            default_room: "default".to_string(),
        }
    }
}

type PeerSender = mpsc::UnboundedSender<Message>;

struct PeerState {
    sender: PeerSender,
    room: String,
    metadata: Option<serde_json::Value>,
}

type PeerMap = Arc<RwLock<HashMap<String, PeerState>>>;

/// A WebSocket-based WebRTC signaling server.
///
/// Routes SDP offers/answers and ICE candidates between peers.
/// Supports room-based peer grouping and heartbeat keepalive.
pub struct SignalingServer {
    config: ServerConfig,
    peers: PeerMap,
}

impl SignalingServer {
    /// Create a new signaling server with the given configuration.
    pub fn new(config: ServerConfig) -> Self {
        Self {
            config,
            peers: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Run the signaling server. This will block until the server is shut down.
    pub async fn run(&self) -> Result<(), SignalingError> {
        let listener = TcpListener::bind(&self.config.bind_addr).await?;
        log::info!("Signaling server listening on {}", self.config.bind_addr);

        loop {
            let (stream, addr) = listener.accept().await?;
            let peers = Arc::clone(&self.peers);
            let config = self.config.clone();

            tokio::spawn(async move {
                if let Err(e) = handle_connection(stream, addr, peers, config).await {
                    log::warn!("Connection {} error: {}", addr, e);
                }
            });
        }
    }

    /// Get the number of currently connected peers.
    pub async fn peer_count(&self) -> usize {
        self.peers.read().await.len()
    }
}

async fn handle_connection(
    stream: TcpStream,
    addr: SocketAddr,
    peers: PeerMap,
    config: ServerConfig,
) -> Result<(), SignalingError> {
    let ws_stream = tokio_tungstenite::accept_async(stream).await?;
    let (mut ws_sink, mut ws_source) = ws_stream.split();

    log::info!("New WebSocket connection from {}", addr);

    // Wait for the Register message (with timeout)
    let register_msg = timeout(Duration::from_secs(10), ws_source.next())
        .await
        .map_err(|_| SignalingError::Timeout(10))?
        .ok_or(SignalingError::ConnectionClosed)?
        .map_err(SignalingError::WebSocket)?;

    let (peer_id, room, metadata) = match register_msg {
        Message::Text(text) => {
            let msg = SignalingMessage::from_json(&text)?;
            match msg {
                SignalingMessage::Register { peer_id, room, metadata } => {
                    let room = room.unwrap_or(config.default_room.clone());
                    (peer_id, room, metadata)
                }
                _ => return Err(SignalingError::InvalidMessage(
                    "Expected Register message".to_string(),
                )),
            }
        }
        _ => return Err(SignalingError::InvalidMessage(
            "Expected text message".to_string(),
        )),
    };

    log::info!("Peer '{}' registered in room '{}'", peer_id, room);

    // Send registration confirmation
    let registered = SignalingMessage::Registered {
        peer_id: peer_id.clone(),
        room: room.clone(),
    };
    ws_sink.send(Message::Text(registered.to_json()?.into())).await?;

    // Send current peer list to the new peer
    {
        let peers_read = peers.read().await;
        let peer_list: Vec<PeerInfo> = peers_read
            .iter()
            .filter(|(_, state)| state.room == room)
            .map(|(id, state)| PeerInfo {
                peer_id: id.clone(),
                metadata: state.metadata.clone(),
            })
            .collect();

        if !peer_list.is_empty() {
            let list_msg = SignalingMessage::PeerList { peers: peer_list };
            ws_sink.send(Message::Text(list_msg.to_json()?.into())).await?;
        }
    }

    // Create channel for sending messages to this peer
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();

    // Register the peer
    {
        let mut peers_write = peers.write().await;

        // Notify existing peers in the room
        let join_msg = SignalingMessage::PeerJoined {
            peer_id: peer_id.clone(),
            metadata: metadata.clone(),
        };
        let join_json = join_msg.to_json()?;

        for (_, state) in peers_write.iter().filter(|(_, s)| s.room == room) {
            let _ = state.sender.send(Message::Text(join_json.clone().into()));
        }

        peers_write.insert(
            peer_id.clone(),
            PeerState {
                sender: tx,
                room: room.clone(),
                metadata,
            },
        );
    }

    // Spawn a task that forwards messages from the channel to the WebSocket
    let forward_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ws_sink.send(msg).await.is_err() {
                break;
            }
        }
    });

    // Process incoming messages
    let peers_ref = Arc::clone(&peers);
    let peer_id_ref = peer_id.clone();

    while let Some(msg_result) = ws_source.next().await {
        match msg_result {
            Ok(Message::Text(text)) => {
                match SignalingMessage::from_json(&text) {
                    Ok(msg) => {
                        route_message(&peers_ref, &peer_id_ref, msg).await;
                    }
                    Err(e) => {
                        log::warn!("Invalid message from '{}': {}", peer_id_ref, e);
                    }
                }
            }
            Ok(Message::Ping(data)) => {
                let peers_read = peers_ref.read().await;
                if let Some(state) = peers_read.get(&peer_id_ref) {
                    let _ = state.sender.send(Message::Pong(data));
                }
            }
            Ok(Message::Close(_)) => break,
            Err(e) => {
                log::warn!("WebSocket error from '{}': {}", peer_id_ref, e);
                break;
            }
            _ => {}
        }
    }

    // Cleanup: remove peer and notify others
    {
        let mut peers_write = peers.write().await;
        peers_write.remove(&peer_id);

        let leave_msg = SignalingMessage::PeerLeft {
            peer_id: peer_id.clone(),
        };
        if let Ok(leave_json) = leave_msg.to_json() {
            for (_, state) in peers_write.iter().filter(|(_, s)| s.room == room) {
                let _ = state.sender.send(Message::Text(leave_json.clone().into()));
            }
        }
    }

    forward_task.abort();
    log::info!("Peer '{}' disconnected", peer_id);

    Ok(())
}

/// Route a signaling message to its target peer.
async fn route_message(peers: &PeerMap, from: &str, msg: SignalingMessage) {
    match &msg {
        SignalingMessage::Offer { to, .. }
        | SignalingMessage::Answer { to, .. }
        | SignalingMessage::IceCandidate { to, .. } => {
            let peers_read = peers.read().await;
            if let Some(target_state) = peers_read.get(to) {
                if let Ok(json) = msg.to_json() {
                    let _ = target_state.sender.send(Message::Text(json.into()));
                }
            } else {
                log::warn!("Target peer '{}' not found (from '{}')", to, from);
                // Send error back to sender
                if let Some(sender_state) = peers_read.get(from) {
                    let err = SignalingMessage::Error {
                        message: format!("Peer '{}' not found", to),
                        code: Some(404),
                    };
                    if let Ok(json) = err.to_json() {
                        let _ = sender_state.sender.send(Message::Text(json.into()));
                    }
                }
            }
        }
        SignalingMessage::Ping { timestamp } => {
            let peers_read = peers.read().await;
            if let Some(state) = peers_read.get(from) {
                let pong = SignalingMessage::Pong {
                    timestamp: *timestamp,
                };
                if let Ok(json) = pong.to_json() {
                    let _ = state.sender.send(Message::Text(json.into()));
                }
            }
        }
        _ => {
            log::debug!("Unhandled message type from '{}'", from);
        }
    }
}
