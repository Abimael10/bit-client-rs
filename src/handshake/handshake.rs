use tokio::io::AsyncReadExt;

use crate::BitTorrentError;

const PROTOCOL_STRING: &str = "BitTorrent protocol";

#[derive(Debug, Clone, Copy)]
pub struct ReservedBytes {
    pub dht: bool,
    pub fast_extension: bool,
    pub extension_protocol: bool,
    pub metadata_only: bool,
    pub udp_tracker: bool,
    pub lt_tex: bool,  // µTorrent transport protocol
    pub extended_dont_have: bool,
    pub hybrid_torznab: bool,  // Hybrid Torznab support
    // Add other extension flags as needed
}

impl ReservedBytes {
    pub fn new() -> Self {
        ReservedBytes {
            dht: false,
            fast_extension: false,
            extension_protocol: false,
            metadata_only: false,
            udp_tracker: false,
            lt_tex: false,
            extended_dont_have: false,
            hybrid_torznab: false,
        }
    }

    pub fn from_bytes(bytes: &[u8; 8]) -> Self {
        ReservedBytes {
            dht: (bytes[7] & 0x01) != 0,              // Byte 7, bit 7 (DHT)
            fast_extension: (bytes[7] & 0x04) != 0,   // Byte 7, bit 5 (Fast Extension)
            extension_protocol: (bytes[5] & 0x10) != 0, // Byte 5, bit 4 (Extension Protocol)
            metadata_only: (bytes[5] & 0x08) != 0,    // Byte 5, bit 3
            udp_tracker: (bytes[5] & 0x04) != 0,     // Byte 5, bit 2
            lt_tex: (bytes[5] & 0x01) != 0,         // Byte 5, bit 0
            extended_dont_have: (bytes[4] & 0x10) != 0, // Byte 4, bit 4
            hybrid_torznab: (bytes[4] & 0x08) != 0,  // Byte 4, bit 3
        }
    }

    pub fn to_bytes(&self) -> [u8; 8] {
        let mut bytes = [0u8; 8];

        // Set bits according to extension support
        if self.dht { bytes[7] |= 0x01; }              // Byte 7, bit 7 (DHT)
        if self.fast_extension { bytes[7] |= 0x04; }   // Byte 7, bit 5 (Fast Extension)
        if self.extension_protocol { bytes[5] |= 0x10; } // Byte 5, bit 4 (Extension Protocol)
        if self.metadata_only { bytes[5] |= 0x08; }    // Byte 5, bit 3
        if self.udp_tracker { bytes[5] |= 0x04; }     // Byte 5, bit 2
        if self.lt_tex { bytes[5] |= 0x01; }         // Byte 5, bit 0
        if self.extended_dont_have { bytes[4] |= 0x10; } // Byte 4, bit 4
        if self.hybrid_torznab { bytes[4] |= 0x08; }  // Byte 4, bit 3

        bytes
    }
}

#[derive(Debug)]
pub struct Handshake {
    pub pstr: String,
    pub reserved: ReservedBytes,
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
}

impl Handshake {
    pub fn new(info_hash: [u8; 20], peer_id: [u8; 20]) -> Self {
        Handshake {
            pstr: PROTOCOL_STRING.to_string(),
            reserved: ReservedBytes::new(), // Initialize with default values
            info_hash,
            peer_id,
        }
    }

    pub fn with_extensions(info_hash: [u8; 20], peer_id: [u8; 20], reserved: ReservedBytes) -> Self {
        Handshake {
            pstr: PROTOCOL_STRING.to_string(),
            reserved,
            info_hash,
            peer_id,
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut buf = Vec::new();

        // Length of protocol string (19 for "BitTorrent protocol")
        buf.push(self.pstr.len() as u8);

        // Protocol string
        buf.extend_from_slice(self.pstr.as_bytes());

        // 8 reserved bytes with extension flags
        buf.extend_from_slice(&self.reserved.to_bytes());

        // Info hash
        buf.extend_from_slice(&self.info_hash);

        // Peer ID
        buf.extend_from_slice(&self.peer_id);

        buf
    }

    pub async fn read_async<R: AsyncReadExt + Unpin>(reader: &mut R) -> Result<Self, BitTorrentError> {
        use std::io::ErrorKind;

        // For async reading, we'll read all bytes at once then process them
        let mut length_byte = [0u8; 1];
        match reader.read_exact(&mut length_byte).await {
            Ok(_) => {},
            Err(ref e) if e.kind() == ErrorKind::UnexpectedEof => {
                return Err(BitTorrentError::ProtocolError("Connection closed during handshake".to_string()));
            },
            Err(e) => return Err(BitTorrentError::IoError(e)),
        }
        let pstrlen = length_byte[0] as usize;

        if pstrlen == 0 {
            return Err(BitTorrentError::ProtocolError("Protocol string length cannot be 0".to_string()));
        }

        // Read the protocol string
        let mut pstr_bytes = vec![0u8; pstrlen];
        match reader.read_exact(&mut pstr_bytes).await {
            Ok(_) => {},
            Err(ref e) if e.kind() == ErrorKind::UnexpectedEof => {
                return Err(BitTorrentError::ProtocolError("Connection closed during handshake".to_string()));
            },
            Err(e) => return Err(BitTorrentError::IoError(e)),
        }
        let pstr = String::from_utf8(pstr_bytes).map_err(|e| BitTorrentError::ParseError(e.to_string()))?;

        // Read 8 reserved bytes
        let mut reserved_bytes = [0u8; 8];
        match reader.read_exact(&mut reserved_bytes).await {
            Ok(_) => {},
            Err(ref e) if e.kind() == ErrorKind::UnexpectedEof => {
                return Err(BitTorrentError::ProtocolError("Connection closed during handshake".to_string()));
            },
            Err(e) => return Err(BitTorrentError::IoError(e)),
        }
        let reserved = ReservedBytes::from_bytes(&reserved_bytes);

        // Read info hash (20 bytes)
        let mut info_hash = [0u8; 20];
        match reader.read_exact(&mut info_hash).await {
            Ok(_) => {},
            Err(ref e) if e.kind() == ErrorKind::UnexpectedEof => {
                return Err(BitTorrentError::ProtocolError("Connection closed during handshake".to_string()));
            },
            Err(e) => return Err(BitTorrentError::IoError(e)),
        }

        // Read peer ID (20 bytes)
        let mut peer_id = [0u8; 20];
        match reader.read_exact(&mut peer_id).await {
            Ok(_) => {},
            Err(ref e) if e.kind() == ErrorKind::UnexpectedEof => {
                return Err(BitTorrentError::ProtocolError("Connection closed during handshake".to_string()));
            },
            Err(e) => return Err(BitTorrentError::IoError(e)),
        }

        Ok(Handshake {
            pstr,
            reserved,
            info_hash,
            peer_id,
        })
    }
}