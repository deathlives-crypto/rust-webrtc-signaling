use webrtc_signaling::{SignalingClient, ClientConfig, SignalingMessage};

#[tokio::main]
async fn main() {
    env_logger::init();

    let config = ClientConfig {
        server_url: "ws://localhost:9090".to_string(),
        peer_id: "my-peer-001".to_string(),
        room: Some("demo-room".to_string()),
        metadata: Some(serde_json::json!({"name": "Alice"})),
        ..Default::default()
    };

    let client = SignalingClient::new(config);
    let mut conn = client.connect().await.unwrap();

    println!("Connected to signaling server");

    // Listen for incoming signaling messages
    while let Some(msg) = conn.rx.recv().await {
        match msg {
            SignalingMessage::Registered { peer_id, room } => {
                println!("Registered as '{}' in room '{}'", peer_id, room);
            }
            SignalingMessage::PeerJoined { peer_id, .. } => {
                println!("Peer '{}' joined", peer_id);
            }
            SignalingMessage::PeerLeft { peer_id } => {
                println!("Peer '{}' left", peer_id);
            }
            SignalingMessage::Offer { from, sdp, .. } => {
                println!("Received offer from '{}'", from);
                // In a real app, you would create a WebRTC answer here
                // and send it back via conn.send_answer(...)
                let _ = sdp;
            }
            SignalingMessage::IceCandidate { from, candidate, .. } => {
                println!("Received ICE candidate from '{}': {}", from, candidate);
            }
            other => {
                println!("Received: {:?}", other);
            }
        }
    }
}
