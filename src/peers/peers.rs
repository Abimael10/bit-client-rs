use std::net::{IpAddr, SocketAddr};
use std::fmt;

#[derive(Debug, Clone, PartialEq)]
pub struct Peer {
    pub ip: IpAddr,
    pub port: u16,
}

impl Peer {
    pub fn new(ip: IpAddr, port: u16) -> Self {
        Peer { ip, port }
    }

    pub fn unmarshal(data: &[u8]) -> Result<Vec<Peer>, Box<dyn std::error::Error>> {
        if data.len() % 6 != 0 {
            return Err("Received malformed peer data".into());
        }

        let mut peers = Vec::new();
        for chunk in data.chunks(6) {
            let ip_bytes = [chunk[0], chunk[1], chunk[2], chunk[3]];
            
            // Convert bytes to IP address
            let ip = IpAddr::V4(std::net::Ipv4Addr::new(ip_bytes[0], ip_bytes[1], ip_bytes[2], ip_bytes[3]));
            
            // Convert port bytes to u16
            let port = ((chunk[4] as u16) << 8) | (chunk[5] as u16);
            
            peers.push(Peer::new(ip, port));
        }

        Ok(peers)
    }

    pub fn socket_addr(&self) -> SocketAddr {
        SocketAddr::new(self.ip, self.port)
    }

    pub fn from_socket_addr(socket_addr: SocketAddr) -> Self {
        Peer {
            ip: socket_addr.ip(),
            port: socket_addr.port(),
        }
    }
}

impl fmt::Display for Peer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.ip, self.port)
    }
}