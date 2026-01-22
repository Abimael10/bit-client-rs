use std::fmt;

#[derive(Debug)]
pub enum BitTorrentError {
    IoError(std::io::Error),
    NetworkError(String),
    ProtocolError(String),
    ParseError(String),
    InvalidData(String),
}

impl fmt::Display for BitTorrentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BitTorrentError::IoError(e) => write!(f, "IO Error: {}", e),
            BitTorrentError::NetworkError(msg) => write!(f, "Network Error: {}", msg),
            BitTorrentError::ProtocolError(msg) => write!(f, "Protocol Error: {}", msg),
            BitTorrentError::ParseError(msg) => write!(f, "Parse Error: {}", msg),
            BitTorrentError::InvalidData(msg) => write!(f, "Invalid Data: {}", msg),
        }
    }
}

impl std::error::Error for BitTorrentError {}

impl From<std::io::Error> for BitTorrentError {
    fn from(error: std::io::Error) -> Self {
        BitTorrentError::IoError(error)
    }
}

impl From<String> for BitTorrentError {
    fn from(error: String) -> Self {
        BitTorrentError::NetworkError(error)
    }
}

impl From<&str> for BitTorrentError {
    fn from(error: &str) -> Self {
        BitTorrentError::NetworkError(error.to_string())
    }
}