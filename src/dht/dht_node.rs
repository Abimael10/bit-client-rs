use std::net::{SocketAddr, IpAddr};

/// Represents a DHT node in the network
#[derive(Debug, Clone, PartialEq)]
pub struct DhtNode {
    /// Node ID (20-byte SHA1 hash)
    pub id: [u8; 20],
    /// Socket address of the node
    pub addr: SocketAddr,
}

impl DhtNode {
    /// Create a new DHT node with a randomly generated ID
    pub fn new(addr: SocketAddr) -> Self {
        let id = generate_random_node_id();
        DhtNode { id, addr }
    }

    /// Create a DHT node with a specific ID
    pub fn with_id(id: [u8; 20], addr: SocketAddr) -> Self {
        DhtNode { id, addr }
    }

    /// Get the IP address of the node
    pub fn ip(&self) -> IpAddr {
        self.addr.ip()
    }

    /// Get the port of the node
    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// Calculate the distance between this node and another node
    pub fn distance(&self, other: &[u8; 20]) -> [u8; 20] {
        xor_bytes(&self.id, other)
    }
}

/// Generate a random 20-byte node ID
fn generate_random_node_id() -> [u8; 20] {
    use rand::Rng;
    let mut rng = rand::thread_rng();
    let mut id = [0u8; 20];
    rng.fill(&mut id);
    id
}

/// XOR two 20-byte arrays
fn xor_bytes(a: &[u8; 20], b: &[u8; 20]) -> [u8; 20] {
    let mut result = [0u8; 20];
    for i in 0..20 {
        result[i] = a[i] ^ b[i];
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_distance_calculation() {
        let node1 = DhtNode::with_id([1u8; 20], "127.0.0.1:6881".parse().unwrap());
        let node2 = DhtNode::with_id([2u8; 20], "127.0.0.1:6882".parse().unwrap());
        
        let dist = node1.distance(&node2.id);
        assert_ne!(dist, [0u8; 20]);
    }
}