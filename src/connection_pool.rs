use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Mutex, Semaphore};

use crate::{
    client::Client,
    peers::Peer,
};

pub struct ConnectionPool {
    pool: Arc<Mutex<HashMap<String, Vec<Client>>>>,
    semaphore: Arc<Semaphore>,
    max_connections_per_peer: usize,
}

impl ConnectionPool {
    pub fn new(max_total_connections: usize, max_connections_per_peer: usize) -> Self {
        ConnectionPool {
            pool: Arc::new(Mutex::new(HashMap::new())),
            semaphore: Arc::new(Semaphore::new(max_total_connections)),
            max_connections_per_peer,
        }
    }

    pub async fn get_connection(
        &self,
        peer: Peer,
        peer_id: [u8; 20],
        info_hash: [u8; 20],
    ) -> Result<Client, Box<dyn std::error::Error + Send + Sync>> {
        let peer_key = peer.socket_addr().to_string();

        // Try to get an existing connection from the pool
        {
            let mut pool = self.pool.lock().await;
            if let Some(connections) = pool.get_mut(&peer_key) {
                if let Some(conn) = connections.pop() {
                    return Ok(conn);
                }
            }
        }

        // No available connection, create a new one
        let conn = Client::new_async(peer, peer_id, info_hash).await?;
        Ok(conn)
    }

    pub async fn return_connection(&self, peer_addr: String, conn: Client) {
        let _permit = self.semaphore.acquire().await.unwrap();

        let mut pool = self.pool.lock().await;
        let connections = pool.entry(peer_addr).or_insert_with(Vec::new);

        if connections.len() < self.max_connections_per_peer {
            connections.push(conn);
        }
        // Otherwise, the connection will be dropped when it goes out of scope
    }

    pub async fn close_all_connections(&self) {
        let mut pool = self.pool.lock().await;
        pool.clear();
    }
}

impl Clone for ConnectionPool {
    fn clone(&self) -> Self {
        ConnectionPool {
            pool: self.pool.clone(),
            semaphore: self.semaphore.clone(),
            max_connections_per_peer: self.max_connections_per_peer,
        }
    }
}