use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::net::UdpSocket;
use serde::{Serialize, Deserialize};
use rand::Rng;

use super::{DhtNode, QueryType, TRANSACTION_ID_LENGTH};
use crate::peers::Peer;

/// DHT Client that handles communication with the DHT network
pub struct DhtClient {
    socket: UdpSocket,
    node: DhtNode,
    transaction_ids: HashMap<Vec<u8>, QueryType>, // Map transaction IDs to query types
    nodes: Vec<DhtNode>, // Known nodes in the network
}

// DHT Message structure
#[derive(Serialize, Deserialize, Debug)]
struct DhtMessage {
    t: Vec<u8>,  // Transaction ID
    y: String,   // Message type ('q' for query, 'r' for response, 'e' for error)
    #[serde(skip_serializing_if = "Option::is_none")]
    q: Option<String>,  // Query type (only for query messages)
    #[serde(skip_serializing_if = "Option::is_none")]
    a: Option<QueryArguments>,  // Arguments (only for query messages)
    #[serde(skip_serializing_if = "Option::is_none")]
    r: Option<ResponseValues>,  // Return values (only for response messages)
    #[serde(skip_serializing_if = "Option::is_none")]
    e: Option<Vec<String>>,  // Error (only for error messages)
}

#[derive(Serialize, Deserialize, Debug)]
struct QueryArguments {
    id: Vec<u8>,  // Sender's node ID
    #[serde(skip_serializing_if = "Option::is_none")]
    target: Option<Vec<u8>>,  // Target ID for find_node/get_peers
    #[serde(skip_serializing_if = "Option::is_none")]
    info_hash: Option<Vec<u8>>,  // Info hash for get_peers/announce_peer
    #[serde(skip_serializing_if = "Option::is_none")]
    port: Option<u16>,  // Port for announce_peer
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<Vec<u8>>,  // Token for announce_peer
    #[serde(skip_serializing_if = "Option::is_none")]
    implied_port: Option<u8>,  // Implied port flag
}

#[derive(Serialize, Deserialize, Debug)]
struct ResponseValues {
    id: Vec<u8>,  // Receiver's node ID
    #[serde(skip_serializing_if = "Option::is_none")]
    nodes: Option<Vec<u8>>,  // Concatenated node info (node_id + ip + port)
    #[serde(skip_serializing_if = "Option::is_none")]
    nodes6: Option<Vec<u8>>,  // IPv6 node info
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<Vec<u8>>,  // Token for future announce_peer
    #[serde(skip_serializing_if = "Option::is_none")]
    values: Option<Vec<Vec<u8>>>,  // Peer info for get_peers
    #[serde(skip_serializing_if = "Option::is_none")]
    id_only: Option<Vec<u8>>,  // Node ID only (for some responses)
}

impl DhtClient {
    /// Create a new DHT client bound to the specified address
    pub async fn new(bind_addr: SocketAddr) -> Result<Self, Box<dyn std::error::Error>> {
        let socket = UdpSocket::bind(bind_addr).await?;
        let node = DhtNode::new(bind_addr);

        Ok(DhtClient {
            socket,
            node,
            transaction_ids: HashMap::new(),
            nodes: Vec::new(),
        })
    }

    /// Join the DHT network by contacting a known node
    pub async fn join_network(&mut self, bootstrap_node: DhtNode) -> Result<(), Box<dyn std::error::Error>> {
        // Perform a ping to the bootstrap node to establish contact
        self.ping(bootstrap_node.addr).await?;

        // Then perform a find_node query to discover more nodes
        self.find_nodes(self.node.id).await?;

        Ok(())
    }

    /// Send a ping query to a node
    async fn ping(&mut self, addr: SocketAddr) -> Result<(), Box<dyn std::error::Error>> {
        let transaction_id = self.generate_transaction_id();
        let message = DhtMessage {
            t: transaction_id.clone(),
            y: "q".to_string(),
            q: Some("ping".to_string()),
            a: Some(QueryArguments {
                id: self.node.id.to_vec(),
                target: None,
                info_hash: None,
                port: None,
                token: None,
                implied_port: None,
            }),
            r: None,
            e: None,
        };

        // Store the transaction ID for later response matching
        self.transaction_ids.insert(transaction_id, QueryType::Ping);

        // Serialize and send the message
        let serialized = serde_bencode::to_bytes(&message)?;
        self.socket.send_to(&serialized, addr).await?;

        Ok(())
    }

    /// Find nodes close to the given target ID
    pub async fn find_nodes(&mut self, _target: [u8; 20]) -> Result<Vec<DhtNode>, Box<dyn std::error::Error>> {
        // For now, just return an empty vector - a full implementation would
        // send find_node queries and collect responses
        // This is a simplified implementation for demonstration
        Ok(vec![])
    }

    /// Get peers for a given info hash
    pub async fn get_peers(&mut self, _info_hash: [u8; 20]) -> Result<(Vec<Peer>, Vec<DhtNode>), Box<dyn std::error::Error>> {
        // For now, just return empty vectors - a full implementation would
        // send get_peers queries and collect responses
        // This is a simplified implementation for demonstration
        Ok((vec![], vec![]))
    }

    /// Announce ourselves as a peer for a given info hash
    pub async fn announce_peer(&mut self, _info_hash: [u8; 20], _port: u16, _token: Vec<u8>) -> Result<(), Box<dyn std::error::Error>> {
        // For now, just return Ok - a full implementation would
        // send announce_peer queries
        // This is a simplified implementation for demonstration
        Ok(())
    }

    /// Generate a random transaction ID
    fn generate_transaction_id(&mut self) -> Vec<u8> {
        let mut rng = rand::thread_rng();
        let mut id = vec![0u8; TRANSACTION_ID_LENGTH];
        rng.fill(&mut id[..]);
        id
    }

    /// Get the list of known nodes
    pub fn get_known_nodes(&self) -> &Vec<DhtNode> {
        &self.nodes
    }

    /// Add a node to the list of known nodes
    pub fn add_node(&mut self, node: DhtNode) {
        if !self.nodes.contains(&node) {
            self.nodes.push(node);
        }
    }
}