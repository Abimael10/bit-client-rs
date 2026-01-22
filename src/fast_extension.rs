//! Fast Extension implementation for BitTorrent (BEP 6)
//!
//! This module implements the Fast Extension protocol as defined in BEP 6,
//! which adds several extensions to the basic BitTorrent protocol to improve
//! efficiency, particularly for seeders and high-latency connections.

use crate::message::{Message, MessageId};
use crate::BitTorrentError;

/// Fast Extension message types (extension to standard message IDs)
/// These are implemented as extensions to the existing message system
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FastExtensionMessage {
    HaveAll = 100,    // Indicates peer has all pieces
    HaveNone = 101,   // Indicates peer has no pieces
    Reject = 102,     // Reject a request
    AllowFast = 103,  // Allow fast piece requests
}

impl FastExtensionMessage {
    /// Convert to the raw message ID byte
    pub fn to_u8(&self) -> u8 {
        *self as u8
    }

    /// Create from a raw message ID byte
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            100 => Some(FastExtensionMessage::HaveAll),
            101 => Some(FastExtensionMessage::HaveNone),
            102 => Some(FastExtensionMessage::Reject),
            103 => Some(FastExtensionMessage::AllowFast),
            _ => None,
        }
    }
}

/// Fast Extension functionality
#[derive(Debug)]
pub struct FastExtension {
    /// Pieces that this client allows the peer to request without queuing
    allowed_fast_set: Vec<usize>,
}

impl FastExtension {
    /// Create a new FastExtension instance
    pub fn new() -> Self {
        FastExtension {
            allowed_fast_set: Vec::new(),
        }
    }

    /// Add a piece to the allowed fast set
    pub fn add_allowed_fast_piece(&mut self, piece_index: usize) {
        if !self.allowed_fast_set.contains(&piece_index) {
            self.allowed_fast_set.push(piece_index);
        }
    }

    /// Check if a piece is in the allowed fast set
    pub fn is_allowed_fast(&self, piece_index: usize) -> bool {
        self.allowed_fast_set.contains(&piece_index)
    }

    /// Process a fast extension message
    pub fn process_message(&mut self, message: &Message) -> Result<FastExtensionMessage, BitTorrentError> {
        match FastExtensionMessage::from_u8(message.id as u8) {
            Some(fast_msg) => Ok(fast_msg),
            None => Err(BitTorrentError::ProtocolError(
                format!("Unknown fast extension message ID: {}", message.id as u8)
            )),
        }
    }

    /// Create a HaveAll message
    pub fn create_have_all(&self) -> Message {
        Message {
            id: MessageId::Extended, // Using Extended message type with specific extension ID
            payload: vec![FastExtensionMessage::HaveAll.to_u8()],
        }
    }

    /// Create a HaveNone message
    pub fn create_have_none(&self) -> Message {
        Message {
            id: MessageId::Extended,
            payload: vec![FastExtensionMessage::HaveNone.to_u8()],
        }
    }

    /// Create a Reject message
    pub fn create_reject(&self, index: usize, begin: usize, length: usize) -> Message {
        let mut payload = Vec::with_capacity(1 + 4 + 4 + 4);
        payload.push(FastExtensionMessage::Reject.to_u8());
        payload.extend_from_slice(&(index as u32).to_be_bytes());
        payload.extend_from_slice(&(begin as u32).to_be_bytes());
        payload.extend_from_slice(&(length as u32).to_be_bytes());

        Message {
            id: MessageId::Extended,
            payload,
        }
    }

    /// Create an AllowFast message
    pub fn create_allow_fast(&self, piece_index: usize) -> Message {
        let mut payload = Vec::with_capacity(1 + 4);
        payload.push(FastExtensionMessage::AllowFast.to_u8());
        payload.extend_from_slice(&(piece_index as u32).to_be_bytes());

        Message {
            id: MessageId::Extended,
            payload,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fast_extension_creation() {
        let ext = FastExtension::new();
        assert_eq!(ext.allowed_fast_set.len(), 0);
    }

    #[test]
    fn test_allowed_fast_operations() {
        let mut ext = FastExtension::new();
        ext.add_allowed_fast_piece(5);
        assert!(ext.is_allowed_fast(5));
        assert!(!ext.is_allowed_fast(6));
    }

    #[test]
    fn test_message_conversion() {
        assert_eq!(FastExtensionMessage::from_u8(100), Some(FastExtensionMessage::HaveAll));
        assert_eq!(FastExtensionMessage::from_u8(101), Some(FastExtensionMessage::HaveNone));
        assert_eq!(FastExtensionMessage::from_u8(102), Some(FastExtensionMessage::Reject));
        assert_eq!(FastExtensionMessage::from_u8(103), Some(FastExtensionMessage::AllowFast));
        assert_eq!(FastExtensionMessage::from_u8(99), None);
    }
}