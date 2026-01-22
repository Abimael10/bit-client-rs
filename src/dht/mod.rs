//! Distributed Hash Table (DHT) implementation for BitTorrent (BEP 5)
//!
//! This module implements the Distributed Hash Table protocol as defined in BEP 5,
//! allowing clients to find peers without relying solely on trackers.

mod dht_node;
mod dht_client;

pub use dht_node::DhtNode;
pub use dht_client::DhtClient;

/// DHT Protocol constants
pub const DHT_PORT: u16 = 6881;
pub const NODE_ID_LENGTH: usize = 20;
pub const TRANSACTION_ID_LENGTH: usize = 2;

/// DHT Message Types
#[derive(Debug, Clone, PartialEq)]
pub enum MessageType {
    Query,
    Response,
    Error,
}

/// DHT Queries
#[derive(Debug, Clone, PartialEq)]
pub enum QueryType {
    Ping,
    FindNode,
    GetPeers,
    AnnouncePeer,
}