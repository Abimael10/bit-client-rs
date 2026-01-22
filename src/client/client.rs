use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use std::time::Duration;
use tokio::time::timeout;

use crate::{
    handshake::{Handshake, ReservedBytes},
    message::{Message, MessageId},
    bitfield::Bitfield,
    fast_extension::FastExtension,
    BitTorrentError,
};

#[derive(Debug)]
pub struct Client {
    pub stream: tokio::net::TcpStream,
    pub choked: bool,
    pub bitfield: Bitfield,
    pub peer: crate::peers::Peer,
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
    pub reserved: ReservedBytes,  // Added to store peer's reserved bytes
    pub fast_extension: FastExtension,  // Added to handle fast extension messages
}

impl Client {
    pub async fn new_async(
        peer: crate::peers::Peer,
        peer_id: [u8; 20],
        info_hash: [u8; 20],
    ) -> Result<Client, BitTorrentError> {
        let mut stream = TcpStream::connect(peer.socket_addr()).await.map_err(|e| BitTorrentError::IoError(e))?;

        // For now, use all zeros for reserved bytes to ensure compatibility
        // Extensions will be negotiated separately after handshake
        let reserved = ReservedBytes::new();

        // Set timeouts using Tokio's timeout mechanism
        let handshake_msg = Handshake::with_extensions(info_hash, peer_id, reserved);
        stream.write_all(&handshake_msg.serialize()).await.map_err(|e| BitTorrentError::IoError(e))?;

        let response = Handshake::read_async(&mut stream).await?;
        if response.info_hash != info_hash {
            return Err(BitTorrentError::ProtocolError("Info hash mismatch".to_string()));
        }

        // Store the peer's reserved bytes to know what extensions it supports
        let peer_reserved = response.reserved;

        // Receive bitfield
        let msg = Message::read_async_proper(&mut stream).await?;
        let bitfield = match msg {
            Some(m) if m.id == MessageId::Bitfield => {
                Bitfield::from_bytes(&m.payload)
            },
            _ => return Err(BitTorrentError::ProtocolError("Expected bitfield message".to_string())),
        };

        Ok(Client {
            stream,
            choked: true, // Initially choked until unchoke message received
            bitfield,
            peer,
            info_hash,
            peer_id,
            reserved: peer_reserved,  // Store peer's reserved bytes
            fast_extension: FastExtension::new(),  // Initialize FastExtension
        })
    }

    pub async fn read(&mut self) -> Result<Option<Message>, BitTorrentError> {
        // Add timeout to prevent hanging on broken connections
        match timeout(Duration::from_secs(30), Message::read_async_proper(&mut self.stream)).await {
            Ok(result) => result.map_err(|e| BitTorrentError::from(e.to_string())),
            Err(_) => Err(BitTorrentError::NetworkError("Read timeout".to_string())),
        }
    }

    pub async fn send_request(&mut self, index: usize, begin: usize, length: usize) -> Result<(), BitTorrentError> {
        // Add timeout to prevent hanging on broken connections
        match timeout(Duration::from_secs(10), self.stream.write_all(&Message::format_request(index, begin, length).serialize())).await {
            Ok(result) => result.map_err(|e| BitTorrentError::IoError(e)),
            Err(_) => Err(BitTorrentError::NetworkError("Write timeout".to_string())),
        }
    }

    pub async fn send_interested(&mut self) -> Result<(), BitTorrentError> {
        // Add timeout to prevent hanging on broken connections
        match timeout(Duration::from_secs(10), self.stream.write_all(&Message::new(MessageId::Interested, vec![]).serialize())).await {
            Ok(result) => result.map_err(|e| BitTorrentError::IoError(e)),
            Err(_) => Err(BitTorrentError::NetworkError("Write timeout".to_string())),
        }
    }

    pub async fn send_not_interested(&mut self) -> Result<(), BitTorrentError> {
        // Add timeout to prevent hanging on broken connections
        match timeout(Duration::from_secs(10), self.stream.write_all(&Message::new(MessageId::NotInterested, vec![]).serialize())).await {
            Ok(result) => result.map_err(|e| BitTorrentError::IoError(e)),
            Err(_) => Err(BitTorrentError::NetworkError("Write timeout".to_string())),
        }
    }

    pub async fn send_unchoke(&mut self) -> Result<(), BitTorrentError> {
        // Add timeout to prevent hanging on broken connections
        match timeout(Duration::from_secs(10), self.stream.write_all(&Message::new(MessageId::Unchoke, vec![]).serialize())).await {
            Ok(result) => result.map_err(|e| BitTorrentError::IoError(e)),
            Err(_) => Err(BitTorrentError::NetworkError("Write timeout".to_string())),
        }
    }

    pub async fn send_have(&mut self, index: usize) -> Result<(), BitTorrentError> {
        // Add timeout to prevent hanging on broken connections
        match timeout(Duration::from_secs(10), self.stream.write_all(&Message::format_have(index).serialize())).await {
            Ok(result) => result.map_err(|e| BitTorrentError::IoError(e)),
            Err(_) => Err(BitTorrentError::NetworkError("Write timeout".to_string())),
        }
    }

    pub async fn send_have_all(&mut self) -> Result<(), BitTorrentError> {
        if self.reserved.fast_extension {
            match timeout(Duration::from_secs(10), self.stream.write_all(&self.fast_extension.create_have_all().serialize())).await {
                Ok(result) => result.map_err(|e| BitTorrentError::IoError(e)),
                Err(_) => Err(BitTorrentError::NetworkError("Write timeout".to_string())),
            }
        } else {
            Err(BitTorrentError::ProtocolError("Fast extension not supported by peer".to_string()))
        }
    }

    pub async fn send_have_none(&mut self) -> Result<(), BitTorrentError> {
        if self.reserved.fast_extension {
            match timeout(Duration::from_secs(10), self.stream.write_all(&self.fast_extension.create_have_none().serialize())).await {
                Ok(result) => result.map_err(|e| BitTorrentError::IoError(e)),
                Err(_) => Err(BitTorrentError::NetworkError("Write timeout".to_string())),
            }
        } else {
            Err(BitTorrentError::ProtocolError("Fast extension not supported by peer".to_string()))
        }
    }

    pub async fn send_reject(&mut self, index: usize, begin: usize, length: usize) -> Result<(), BitTorrentError> {
        if self.reserved.fast_extension {
            match timeout(Duration::from_secs(10), self.stream.write_all(&self.fast_extension.create_reject(index, begin, length).serialize())).await {
                Ok(result) => result.map_err(|e| BitTorrentError::IoError(e)),
                Err(_) => Err(BitTorrentError::NetworkError("Write timeout".to_string())),
            }
        } else {
            Err(BitTorrentError::ProtocolError("Fast extension not supported by peer".to_string()))
        }
    }

    pub async fn send_allow_fast(&mut self, piece_index: usize) -> Result<(), BitTorrentError> {
        if self.reserved.fast_extension {
            match timeout(Duration::from_secs(10), self.stream.write_all(&self.fast_extension.create_allow_fast(piece_index).serialize())).await {
                Ok(result) => result.map_err(|e| BitTorrentError::IoError(e)),
                Err(_) => Err(BitTorrentError::NetworkError("Write timeout".to_string())),
            }
        } else {
            Err(BitTorrentError::ProtocolError("Fast extension not supported by peer".to_string()))
        }
    }
}