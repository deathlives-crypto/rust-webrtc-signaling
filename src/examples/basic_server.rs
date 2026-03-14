use webrtc_signaling::{SignalingServer, ServerConfig};

#[tokio::main]
async fn main() {
    env_logger::init();

    let config = ServerConfig {
        bind_addr: "0.0.0.0:9090".to_string(),
        heartbeat_interval_secs: 5,
        heartbeat_timeout_secs: 20,
        default_room: "default".to_string(),
    };

    println!("Starting signaling server on {}", config.bind_addr);

    let server = SignalingServer::new(config);
    server.run().await.unwrap();
}
