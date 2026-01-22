pub mod bitfield;
pub mod client;
pub mod handshake;
pub mod message;
pub mod p2p;
pub mod peers;
pub mod torrentfile;
pub mod connection_pool;
pub mod error;
pub mod dht;
pub mod fast_extension;

// Re-export modules for easier access
pub use bitfield::Bitfield;
pub use client::Client;
pub use p2p::Torrent;
pub use torrentfile::TorrentFile;
pub use connection_pool::ConnectionPool;
pub use error::BitTorrentError;
pub use dht::{DhtClient, DhtNode};
pub use fast_extension::{FastExtension, FastExtensionMessage};