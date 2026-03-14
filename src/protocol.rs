use serde::{Deserialize, Serialize};

/// A signaling message exchanged between peers via the signaling server.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum SignalingMessage {
    /// Register this peer with the signaling server.
    #[serde(rename = "register")]
    Register {
        peer_id: String,
        #[serde(default)]
        room: Option<String>,
        #[serde(default)]
        metadata: Option<serde_json::Value>,
    },

    /// Registration acknowledged by the server.
    #[serde(rename = "registered")]
    Registered {
        peer_id: String,
        room: String,
    },

    /// A new peer has joined the room.
    #[serde(rename = "peer_joined")]
    PeerJoined {
        peer_id: String,
        #[serde(default)]
        metadata: Option<serde_json::Value>,
    },

    /// A peer has left the room.
    #[serde(rename = "peer_left")]
    PeerLeft {
        peer_id: String,
    },

    /// List of peers currently in the room.
    #[serde(rename = "peer_list")]
    PeerList {
        peers: Vec<PeerInfo>,
    },

    /// SDP offer from one peer to another.
    #[serde(rename = "offer")]
    Offer {
        from: String,
        to: String,
        sdp: String,
    },

    /// SDP answer in response to an offer.
    #[serde(rename = "answer")]
    Answer {
        from: String,
        to: String,
        sdp: String,
    },

    /// ICE candidate for connection negotiation.
    #[serde(rename = "ice_candidate")]
    IceCandidate {
        from: String,
        to: String,
        candidate: String,
        #[serde(default)]
        sdp_mid: Option<String>,
        #[serde(default)]
        sdp_mline_index: Option<u16>,
    },

    /// Heartbeat ping.
    #[serde(rename = "ping")]
    Ping {
        #[serde(default)]
        timestamp: Option<u64>,
    },

    /// Heartbeat pong.
    #[serde(rename = "pong")]
    Pong {
        #[serde(default)]
        timestamp: Option<u64>,
    },

    /// Error from the signaling server.
    #[serde(rename = "error")]
    Error {
        message: String,
        #[serde(default)]
        code: Option<u32>,
    },
}

/// Information about a connected peer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerInfo {
    pub peer_id: String,
    #[serde(default)]
    pub metadata: Option<serde_json::Value>,
}

impl SignalingMessage {
    /// Serialize this message to a JSON string.
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    /// Deserialize a message from a JSON string.
    pub fn from_json(s: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(s)
    }

    /// Returns the target peer ID if this is a routable message (offer, answer, ice_candidate).
    pub fn target_peer(&self) -> Option<&str> {
        match self {
            SignalingMessage::Offer { to, .. } => Some(to),
            SignalingMessage::Answer { to, .. } => Some(to),
            SignalingMessage::IceCandidate { to, .. } => Some(to),
            _ => None,
        }
    }
}
