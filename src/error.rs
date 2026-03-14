use thiserror::Error;

/// Errors that can occur during signaling operations.
#[derive(Debug, Error)]
pub enum SignalingError {
    #[error("WebSocket error: {0}")]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Connection timeout after {0} seconds")]
    Timeout(u64),

    #[error("Connection closed by remote peer")]
    ConnectionClosed,

    #[error("Invalid message: {0}")]
    InvalidMessage(String),

    #[error("Peer not found: {0}")]
    PeerNotFound(String),

    #[error("Room not found: {0}")]
    RoomNotFound(String),
}
