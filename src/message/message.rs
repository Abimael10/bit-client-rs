use tokio::io::AsyncReadExt;
use byteorder::{BigEndian, WriteBytesExt, ByteOrder};
use std::io::Cursor;

use crate::BitTorrentError;

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum MessageId {
    Choke = 0,
    Unchoke = 1,
    Interested = 2,
    NotInterested = 3,
    Have = 4,
    Bitfield = 5,
    Request = 6,
    Piece = 7,
    Cancel = 8,      // Added for completeness
    Port = 9,        // Added for completeness
    Extended = 20,   // Extension protocol (BEP 10)
}

#[derive(Debug, Clone)]
pub struct Message {
    pub id: MessageId,
    pub payload: Vec<u8>,
}

impl Message {
    pub fn new(id: MessageId, payload: Vec<u8>) -> Self {
        Message { id, payload }
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(5 + self.payload.len()); // 4 bytes for length + 1 for ID + payload

        // Length prefix (payload length + 1 for ID)
        let total_payload_len = self.payload.len() + 1;
        buf.write_u32::<BigEndian>(total_payload_len as u32).unwrap();

        // Message ID
        buf.push(self.id as u8);

        // Payload
        buf.extend_from_slice(&self.payload);

        buf
    }

    pub async fn read_async_proper<R: AsyncReadExt + Unpin>(reader: &mut R) -> Result<Option<Message>, BitTorrentError> {
        use std::io::ErrorKind;

        // Read the length prefix (4 bytes)
        let mut length_buf = [0u8; 4];
        match reader.read_exact(&mut length_buf).await {
            Ok(_) => {},
            Err(ref e) if e.kind() == ErrorKind::UnexpectedEof => {
                // Connection closed gracefully
                return Ok(None);
            },
            Err(e) => return Err(BitTorrentError::IoError(e)),
        }

        let length = BigEndian::read_u32(&length_buf) as usize;

        if length == 0 {
            // Keep-alive message
            return Ok(None);
        }

        // Read the message ID (1 byte)
        let mut id_byte = [0u8; 1];
        match reader.read_exact(&mut id_byte).await {
            Ok(_) => {},
            Err(ref e) if e.kind() == ErrorKind::UnexpectedEof => {
                // Connection closed gracefully
                return Ok(None);
            },
            Err(e) => return Err(BitTorrentError::IoError(e)),
        }
        let id_byte = id_byte[0];

        // Read the remaining payload
        let payload_len = length - 1;
        let mut payload = vec![0u8; payload_len];
        match reader.read_exact(&mut payload).await {
            Ok(_) => {},
            Err(ref e) if e.kind() == ErrorKind::UnexpectedEof => {
                // Connection closed gracefully
                return Ok(None);
            },
            Err(e) => return Err(BitTorrentError::IoError(e)),
        }

        // Convert ID byte to MessageId enum
        let id = match id_byte {
            0 => MessageId::Choke,
            1 => MessageId::Unchoke,
            2 => MessageId::Interested,
            3 => MessageId::NotInterested,
            4 => MessageId::Have,
            5 => MessageId::Bitfield,
            6 => MessageId::Request,
            7 => MessageId::Piece,
            8 => MessageId::Cancel,
            9 => MessageId::Port,
            20 => MessageId::Extended,
            _ => return Err(BitTorrentError::ProtocolError(format!("Unknown message ID: {}", id_byte))),
        };

        Ok(Some(Message { id, payload }))
    }

    pub fn format_request(index: usize, begin: usize, length: usize) -> Message {
        let mut payload = Vec::with_capacity(12);
        payload.write_u32::<BigEndian>(index as u32).unwrap();
        payload.write_u32::<BigEndian>(begin as u32).unwrap();
        payload.write_u32::<BigEndian>(length as u32).unwrap();

        Message::new(MessageId::Request, payload)
    }

    pub fn format_have(index: usize) -> Message {
        let mut payload = Vec::with_capacity(4);
        payload.write_u32::<BigEndian>(index as u32).unwrap();

        Message::new(MessageId::Have, payload)
    }

    pub fn parse_have(&self) -> Result<usize, &'static str> {
        if self.id != MessageId::Have {
            return Err("Message is not a Have message");
        }

        if self.payload.len() != 4 {
            return Err("Invalid payload length for Have message");
        }

        let mut cursor = Cursor::new(&self.payload);
        let index = byteorder::ReadBytesExt::read_u32::<BigEndian>(&mut cursor).map_err(|_| "Failed to read index")? as usize;

        Ok(index)
    }

    pub fn parse_piece(&self, expected_index: usize, buf: &mut [u8], _offset: usize) -> Result<usize, &'static str> {
        if self.id != MessageId::Piece {
            return Err("Message is not a Piece message");
        }

        if self.payload.len() < 8 {
            return Err("Invalid payload length for Piece message");
        }

        let mut cursor = Cursor::new(&self.payload);

        let index = byteorder::ReadBytesExt::read_u32::<BigEndian>(&mut cursor).map_err(|_| "Failed to read index")? as usize;
        if index != expected_index {
            return Err("Piece index mismatch");
        }

        let begin = byteorder::ReadBytesExt::read_u32::<BigEndian>(&mut cursor).map_err(|_| "Failed to read begin")? as usize;
        let data = &self.payload[8..];

        // The 'begin' field specifies the zero-based byte offset within the piece
        // So the write position is at 'begin' within the piece buffer
        if begin + data.len() > buf.len() {
            return Err("Buffer overflow when writing piece data");
        }

        buf[begin..begin + data.len()].copy_from_slice(data);

        Ok(data.len())
    }

    pub fn parse_piece_at_offset(&self, expected_index: usize, expected_begin: usize, buf: &mut [u8]) -> Result<usize, &'static str> {
        if self.id != MessageId::Piece {
            return Err("Message is not a Piece message");
        }

        if self.payload.len() < 8 {
            return Err("Invalid payload length for Piece message");
        }

        let mut cursor = Cursor::new(&self.payload);

        let index = byteorder::ReadBytesExt::read_u32::<BigEndian>(&mut cursor).map_err(|_| "Failed to read index")? as usize;
        if index != expected_index {
            return Err("Piece index mismatch");
        }

        let begin = byteorder::ReadBytesExt::read_u32::<BigEndian>(&mut cursor).map_err(|_| "Failed to read begin")? as usize;
        if begin != expected_begin {
            return Err("Piece begin offset mismatch");
        }

        let data = &self.payload[8..];

        // The 'begin' field specifies the zero-based byte offset within the piece
        // So the write position is at 'begin' within the piece buffer
        if begin + data.len() > buf.len() {
            return Err("Buffer overflow when writing piece data");
        }

        buf[begin..begin + data.len()].copy_from_slice(data);

        Ok(data.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_serialization() {
        let msg = Message::new(MessageId::Choke, vec![]);
        let serialized = msg.serialize();

        // Length prefix should be 1 (just the ID, no payload)
        assert_eq!(serialized[0..4], [0, 0, 0, 1]);
        // ID should be 0 (Choke)
        assert_eq!(serialized[4], 0);
    }

    #[test]
    fn test_format_request() {
        let msg = Message::format_request(1, 2, 3);
        assert_eq!(msg.id, MessageId::Request);
        assert_eq!(msg.payload.len(), 12); // 3 * 4 bytes for u32s
    }
}