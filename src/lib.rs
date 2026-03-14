//! # webrtc-signaling
//!
//! Lightweight WebRTC signaling server and client library built on Tokio and WebSocket.
//!
//! This crate provides the signaling layer needed to establish WebRTC peer-to-peer
//! connections. It handles SDP offer/answer exchange, ICE candidate forwarding,
//! and peer discovery over WebSocket.
//!
//! ## Features
//!
//! - Async WebSocket signaling server (Tokio-based)
//! - Async signaling client with auto-reconnect
//! - JSON-based signaling protocol (SDP, ICE candidates, peer events)
//! - Room-based peer routing
//! - Heartbeat/keepalive with configurable timeouts
//! - Clean shutdown support
//!
//! ## Quick Start
//!
//! ```rust,no_run
//! use webrtc_signaling::{SignalingServer, ServerConfig};
//!
//! #[tokio::main]
//! async fn main() {
//!     let config = ServerConfig::default();
//!     let server = SignalingServer::new(config);
//!     server.run().await.unwrap();
//! }
//! ```

mod protocol;
mod server;
mod client;
mod error;

pub use protocol::*;
pub use server::{SignalingServer, ServerConfig};
pub use client::{SignalingClient, ClientConfig};
pub use error::SignalingError;
