use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

use crate::error::SignalingError;
use crate::protocol::SignalingMessage;

/// Configuration for the signaling client.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// WebSocket URL of the signaling server (e.g. "ws://localhost:9090").
    pub server_url: String,
    /// Unique identifier for this peer.
    pub peer_id: String,
    /// Room to join.
    pub room: Option<String>,
    /// Optional metadata to share with other peers.
    pub metadata: Option<serde_json::Value>,
    /// Connection timeout in seconds.
    pub connect_timeout_secs: u64,
    /// Whether to automatically reconnect on disconnect.
    pub auto_reconnect: bool,
    /// Delay between reconnection attempts in seconds.
    pub reconnect_delay_secs: u64,
    /// Maximum number of consecutive reconnection attempts (0 = unlimited).
    pub max_reconnect_attempts: u32,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            server_url: "ws://localhost:9090".to_string(),
            peer_id: String::new(),
            room: None,
            metadata: None,
            connect_timeout_secs: 10,
            auto_reconnect: true,
            reconnect_delay_secs: 2,
            max_reconnect_attempts: 0,
        }
    }
}

/// A WebSocket-based signaling client for WebRTC peer-to-peer connection setup.
///
/// Connects to a signaling server, registers as a peer, and provides channels
/// for sending and receiving signaling messages (SDP offers/answers, ICE candidates).
pub struct SignalingClient {
    config: ClientConfig,
}

/// Handle returned after connecting, used to send and receive signaling messages.
pub struct SignalingConnection {
    /// Send signaling messages through this sender.
    pub tx: mpsc::UnboundedSender<SignalingMessage>,
    /// Receive signaling messages from this receiver.
    pub rx: mpsc::UnboundedReceiver<SignalingMessage>,
    /// Handle to the background connection task. Aborting this will close the connection.
    task: tokio::task::JoinHandle<()>,
}

impl SignalingConnection {
    /// Shut down the connection gracefully.
    pub fn close(self) {
        self.task.abort();
    }

    /// Send an SDP offer to a specific peer.
    pub fn send_offer(&self, to: &str, sdp: &str, from: &str) -> Result<(), SignalingError> {
        let msg = SignalingMessage::Offer {
            from: from.to_string(),
            to: to.to_string(),
            sdp: sdp.to_string(),
        };
        self.tx.send(msg).map_err(|_| SignalingError::ConnectionClosed)
    }

    /// Send an SDP answer to a specific peer.
    pub fn send_answer(&self, to: &str, sdp: &str, from: &str) -> Result<(), SignalingError> {
        let msg = SignalingMessage::Answer {
            from: from.to_string(),
            to: to.to_string(),
            sdp: sdp.to_string(),
        };
        self.tx.send(msg).map_err(|_| SignalingError::ConnectionClosed)
    }

    /// Send an ICE candidate to a specific peer.
    pub fn send_ice_candidate(
        &self,
        to: &str,
        from: &str,
        candidate: &str,
        sdp_mid: Option<String>,
        sdp_mline_index: Option<u16>,
    ) -> Result<(), SignalingError> {
        let msg = SignalingMessage::IceCandidate {
            from: from.to_string(),
            to: to.to_string(),
            candidate: candidate.to_string(),
            sdp_mid,
            sdp_mline_index,
        };
        self.tx.send(msg).map_err(|_| SignalingError::ConnectionClosed)
    }
}

impl SignalingClient {
    /// Create a new signaling client with the given configuration.
    pub fn new(config: ClientConfig) -> Self {
        Self { config }
    }

    /// Connect to the signaling server and register as a peer.
    ///
    /// Returns a `SignalingConnection` with channels for sending/receiving messages.
    pub async fn connect(&self) -> Result<SignalingConnection, SignalingError> {
        let config = self.config.clone();

        let (ws_stream, _) = timeout(
            Duration::from_secs(config.connect_timeout_secs),
            tokio_tungstenite::connect_async(&config.server_url),
        )
        .await
        .map_err(|_| SignalingError::Timeout(config.connect_timeout_secs))?
        .map_err(SignalingError::WebSocket)?;

        log::info!("Connected to signaling server at {}", config.server_url);

        let (mut ws_sink, mut ws_source) = ws_stream.split();

        // Send register message
        let register = SignalingMessage::Register {
            peer_id: config.peer_id.clone(),
            room: config.room.clone(),
            metadata: config.metadata.clone(),
        };
        ws_sink
            .send(Message::Text(register.to_json()?.into()))
            .await
            .map_err(SignalingError::WebSocket)?;

        // Create channels for the public API
        let (outgoing_tx, mut outgoing_rx) = mpsc::unbounded_channel::<SignalingMessage>();
        let (incoming_tx, incoming_rx) = mpsc::unbounded_channel::<SignalingMessage>();

        // Spawn background task that bridges channels and WebSocket
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    // Forward outgoing messages to the WebSocket
                    Some(msg) = outgoing_rx.recv() => {
                        if let Ok(json) = msg.to_json() {
                            if ws_sink.send(Message::Text(json.into())).await.is_err() {
                                log::warn!("Failed to send message to signaling server");
                                break;
                            }
                        }
                    }
                    // Forward incoming WebSocket messages to the channel
                    Some(ws_msg) = ws_source.next() => {
                        match ws_msg {
                            Ok(Message::Text(text)) => {
                                match SignalingMessage::from_json(&text) {
                                    Ok(msg) => {
                                        if incoming_tx.send(msg).is_err() {
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        log::warn!("Invalid signaling message: {}", e);
                                    }
                                }
                            }
                            Ok(Message::Ping(data)) => {
                                let _ = ws_sink.send(Message::Pong(data)).await;
                            }
                            Ok(Message::Close(_)) => {
                                log::info!("Signaling server closed connection");
                                break;
                            }
                            Err(e) => {
                                log::warn!("WebSocket error: {}", e);
                                break;
                            }
                            _ => {}
                        }
                    }
                    else => break,
                }
            }
        });

        Ok(SignalingConnection {
            tx: outgoing_tx,
            rx: incoming_rx,
            task,
        })
    }
}
