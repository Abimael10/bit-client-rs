use serde::{Deserialize, Serialize};
use serde_bencode::de;
use sha1::{Sha1, Digest};
use std::fs::File;
use std::io::Read;
use std::path::Path;

use crate::{p2p::Torrent, peers::Peer, dht::DhtClient, BitTorrentError};

fn parse_tracker_response(bytes: &[u8]) -> Result<Vec<Peer>, BitTorrentError> {
    use serde_bencode::value::Value;

    let Value::Dict(mut response) = de::from_bytes(bytes)
        .map_err(|e| BitTorrentError::ParseError(e.to_string()))?
    else {
        return Err(BitTorrentError::ProtocolError(
            "Tracker response is not a dictionary".to_string(),
        ));
    };

    if let Some(Value::Bytes(reason)) = response.remove(b"failure reason".as_slice()) {
        return Err(BitTorrentError::ProtocolError(format!(
            "Tracker failure: {}",
            String::from_utf8_lossy(&reason)
        )));
    }

    match response.remove(b"peers".as_slice()) {
        Some(Value::Bytes(bytes)) => {
            Peer::unmarshal(&bytes).map_err(|e| BitTorrentError::ParseError(e.to_string()))
        }
        Some(Value::List(entries)) => entries
            .into_iter()
            .map(|entry| {
                let Value::Dict(mut fields) = entry else {
                    return Err(BitTorrentError::ParseError(
                        "Tracker peer is not a dictionary".to_string(),
                    ));
                };
                let ip = match fields.remove(b"ip".as_slice()) {
                    Some(Value::Bytes(ip)) => String::from_utf8(ip)
                        .ok()
                        .and_then(|ip| ip.parse().ok())
                        .ok_or_else(|| BitTorrentError::ParseError(
                            "Tracker peer has an invalid IP address".to_string(),
                        ))?,
                    _ => return Err(BitTorrentError::ParseError(
                        "Tracker peer has no IP address".to_string(),
                    )),
                };
                let port = match fields.remove(b"port".as_slice()) {
                    Some(Value::Int(port)) => u16::try_from(port)
                        .ok()
                        .filter(|port| *port != 0)
                        .ok_or_else(|| BitTorrentError::ParseError(
                            "Tracker peer has an invalid port".to_string(),
                        ))?,
                    _ => return Err(BitTorrentError::ParseError(
                        "Tracker peer has no port".to_string(),
                    )),
                };
                Ok(Peer::new(ip, port))
            })
            .collect(),
        _ => Err(BitTorrentError::ProtocolError(
            "Tracker response has no supported peers value".to_string(),
        )),
    }
}

#[derive(Debug, Clone)]
pub struct TorrentFile {
    pub announce: String,
    pub info_hash: [u8; 20],
    pub piece_hashes: Vec<[u8; 20]>,
    pub piece_length: usize,
    pub length: usize,
    pub name: String,
}

#[derive(Deserialize, Debug, Serialize)]
struct BencodeInfo {
    #[serde(rename = "pieces", with = "serde_bytes")]
    pieces: Vec<u8>,

    #[serde(rename = "piece length")]
    piece_length: usize,

    length: usize,
    name: String,
}

#[derive(Deserialize, Debug)]
struct BencodeTorrent {
    announce: String,
    info: BencodeInfo,
}

impl TorrentFile {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<TorrentFile, BitTorrentError> {
        let mut file = File::open(path).map_err(|e| BitTorrentError::IoError(e))?;
        let mut contents = Vec::new();
        file.read_to_end(&mut contents).map_err(|e| BitTorrentError::IoError(e))?;

        let bto: BencodeTorrent = de::from_bytes(&contents).map_err(|e| BitTorrentError::ParseError(e.to_string()))?;
        bto.to_torrent_file()
    }

    pub fn download_to_file<P: AsRef<Path>>(&self, path: P) -> Result<(), BitTorrentError> {
        use rand::Rng;
        let mut rng = rand::thread_rng();
        let mut peer_id = [0u8; 20];
        rng.fill(&mut peer_id);

        let peers = self.request_peers(peer_id)?;

        let torrent = Torrent {
            peers,
            peer_id,
            info_hash: self.info_hash,
            piece_hashes: self.piece_hashes.clone(),
            piece_length: self.piece_length,
            length: self.length,
            name: self.name.clone(),
        };

        let rt = tokio::runtime::Runtime::new().map_err(|e| BitTorrentError::NetworkError(e.to_string()))?;
        let buf = rt.block_on(torrent.download())?;

        std::fs::write(path, buf).map_err(|e| BitTorrentError::IoError(e))?;

        Ok(())
    }

    pub async fn download_to_file_async<P: AsRef<Path>>(&self, path: P) -> Result<(), BitTorrentError> {
        use rand::Rng;
        let mut rng = rand::thread_rng();
        let mut peer_id = [0u8; 20];
        rng.fill(&mut peer_id);

        let peers = self.request_peers_async(peer_id).await?;

        let torrent = Torrent {
            peers,
            peer_id,
            info_hash: self.info_hash,
            piece_hashes: self.piece_hashes.clone(),
            piece_length: self.piece_length,
            length: self.length,
            name: self.name.clone(),
        };

        let buf = torrent.download().await?;

        std::fs::write(path, buf).map_err(|e| BitTorrentError::IoError(e))?;

        Ok(())
    }

    fn request_peers(&self, peer_id: [u8; 20]) -> Result<Vec<Peer>, BitTorrentError> {
        use reqwest::blocking::Client;
        let url = self.build_tracker_url(peer_id)?;

        // Use a standard Rust user agent
        let client = Client::builder()
            .user_agent("bit-client-rs/1.0")
            .timeout(std::time::Duration::from_secs(15))
            .danger_accept_invalid_certs(true)
            .build()
            .map_err(|e| BitTorrentError::NetworkError(e.to_string()))?;

        let response = client.get(&url).send()
            .map_err(|e| BitTorrentError::NetworkError(e.to_string()))?;

        // Check if the response is successful
        if !response.status().is_success() {
            return Err(BitTorrentError::NetworkError(format!("Tracker request failed with status: {}", response.status())));
        }

        // Get response bytes
        let response_bytes = response.bytes()
            .map_err(|e| BitTorrentError::NetworkError(e.to_string()))?;

        let mut peers = parse_tracker_response(&response_bytes)?;
        if peers.len() < 10 {
            if let Ok(dht_peers) = self.request_peers_from_dht() {
                for dht_peer in dht_peers {
                    if !peers.contains(&dht_peer) {
                        peers.push(dht_peer);
                    }
                }
            }
        }
        Ok(peers)
    }

    async fn request_peers_async(&self, peer_id: [u8; 20]) -> Result<Vec<Peer>, BitTorrentError> {
        use reqwest::Client;
        let url = self.build_tracker_url(peer_id)?;

        // Use a standard Rust user agent
        let client = Client::builder()
            .user_agent("bit-client-rs/1.0")
            .timeout(std::time::Duration::from_secs(15))
            .danger_accept_invalid_certs(true)
            .build()
            .map_err(|e| BitTorrentError::NetworkError(e.to_string()))?;

        let response = client.get(&url).send().await
            .map_err(|e| BitTorrentError::NetworkError(e.to_string()))?;

        // Check if the response is successful
        if !response.status().is_success() {
            return Err(BitTorrentError::NetworkError(format!("Tracker request failed with status: {}", response.status())));
        }

        // Get response bytes
        let response_bytes = response.bytes().await
            .map_err(|e| BitTorrentError::NetworkError(e.to_string()))?;

        let mut peers = parse_tracker_response(&response_bytes)?;
        if peers.len() < 10 {
            if let Ok(dht_peers) = self.request_peers_from_dht_async().await {
                for dht_peer in dht_peers {
                    if !peers.contains(&dht_peer) {
                        peers.push(dht_peer);
                    }
                }
            }
        }
        Ok(peers)
    }

    async fn request_peers_from_dht_async(&self) -> Result<Vec<Peer>, BitTorrentError> {
        // Create a DHT client
        use std::net::SocketAddr;

        let bind_addr: SocketAddr = "0.0.0.0:6881".parse()
            .map_err(|e: std::net::AddrParseError| BitTorrentError::NetworkError(e.to_string()))?;

        let mut dht_client = match DhtClient::new(bind_addr).await {
            Ok(client) => client,
            Err(_) => return Ok(vec![]), // If DHT initialization fails, return empty list
        };

        // Try to join the DHT network using a public bootstrap node
        let bootstrap_node_str = "router.bittorrent.com:6881";
        if let Ok(bootstrap_addr) = bootstrap_node_str.parse::<SocketAddr>() {
            let bootstrap_dht_node = crate::dht::DhtNode::new(bootstrap_addr);

            // Attempt to join the network
            if dht_client.join_network(bootstrap_dht_node).await.is_ok() {
                // Now try to get peers for our info hash
                let (peers, _) = dht_client.get_peers(self.info_hash).await
                    .unwrap_or_else(|_| (vec![], vec![]));

                // Convert DHT peers to our Peer format
                let converted_peers: Vec<Peer> = peers.into_iter().map(|dht_peer| {
                    Peer {
                        ip: dht_peer.ip,
                        port: dht_peer.port,
                    }
                }).collect();

                return Ok(converted_peers);
            }
        }

        Ok(vec![]) // Return empty list if DHT operations fail
    }

    fn build_tracker_url(&self, peer_id: [u8; 20]) -> Result<String, BitTorrentError> {
        // Properly percent-encode binary data for URL
        let info_hash_encoded: String = self.info_hash.iter()
            .map(|&b| {
                if b.is_ascii_graphic() && b != b'%' && b != b'#' && b != b'?' && b != b'&' {
                    // Safe ASCII characters
                    (b as char).to_string()
                } else {
                    // Percent-encode unsafe characters
                    format!("%{:02X}", b)
                }
            })
            .collect();

        let peer_id_encoded: String = peer_id.iter()
            .map(|&b| {
                if b.is_ascii_graphic() && b != b'%' && b != b'#' && b != b'?' && b != b'&' {
                    // Safe ASCII characters
                    (b as char).to_string()
                } else {
                    // Percent-encode unsafe characters
                    format!("%{:02X}", b)
                }
            })
            .collect();

        let query = format!(
            "info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&compact={}&left={}",
            info_hash_encoded,
            peer_id_encoded,
            6881,
            0,
            0,
            1,
            self.length
        );

        Ok(format!("{}?{}", self.announce, query))
    }

    fn request_peers_from_dht(&self) -> Result<Vec<Peer>, BitTorrentError> {
        // This is a simplified implementation of DHT peer discovery
        // In a full implementation, we would:
        // 1. Initialize a DHT client
        // 2. Join the DHT network (if not already joined)
        // 3. Query for peers using the info hash
        // 4. Return the found peers

        // For now, we'll create a basic implementation that attempts to connect to a default DHT node
        use std::net::SocketAddr;
        use tokio::runtime::Runtime;

        // Create a temporary runtime for async DHT operations
        let rt = Runtime::new().map_err(|e| BitTorrentError::NetworkError(e.to_string()))?;

        rt.block_on(async {
            // Create a DHT client
            let bind_addr: SocketAddr = "0.0.0.0:6881".parse()
                .map_err(|e: std::net::AddrParseError| BitTorrentError::NetworkError(e.to_string()))?;

            let mut dht_client = match DhtClient::new(bind_addr).await {
                Ok(client) => client,
                Err(_) => return Ok(vec![]), // If DHT initialization fails, return empty list
            };

            // Try to join the DHT network using a public bootstrap node
            let bootstrap_node_str = "router.bittorrent.com:6881";
            if let Ok(bootstrap_addr) = bootstrap_node_str.parse::<SocketAddr>() {
                let bootstrap_dht_node = crate::dht::DhtNode::new(bootstrap_addr);

                // Attempt to join the network
                if dht_client.join_network(bootstrap_dht_node).await.is_ok() {
                    // Now try to get peers for our info hash
                    let (peers, _) = dht_client.get_peers(self.info_hash).await
                        .unwrap_or_else(|_| (vec![], vec![]));

                    // Convert DHT peers to our Peer format
                    let converted_peers: Vec<Peer> = peers.into_iter().map(|dht_peer| {
                        Peer {
                            ip: dht_peer.ip,
                            port: dht_peer.port,
                        }
                    }).collect();

                    return Ok(converted_peers);
                }
            }

            Ok(vec![]) // Return empty list if DHT operations fail
        })
    }
}

impl BencodeInfo {
    fn hash(&self) -> Result<[u8; 20], BitTorrentError> {
        let serialized_info = serde_bencode::ser::to_bytes(&self)
            .map_err(|e| BitTorrentError::ParseError(e.to_string()))?;
        let mut hasher = Sha1::new();
        hasher.update(&serialized_info);
        let result = hasher.finalize();

        let mut hash_array = [0u8; 20];
        hash_array.copy_from_slice(&result[..20]);
        Ok(hash_array)
    }

    fn split_piece_hashes(&self) -> Result<Vec<[u8; 20]>, BitTorrentError> {
        let hash_len = 20; // Length of SHA-1 hash
        let buf = &self.pieces;

        if buf.len() % hash_len != 0 {
            return Err(BitTorrentError::InvalidData(format!("Received malformed pieces of length {}", buf.len())));
        }

        let num_hashes = buf.len() / hash_len;
        let mut hashes = Vec::with_capacity(num_hashes);

        for i in 0..num_hashes {
            let mut hash = [0u8; 20];
            hash.copy_from_slice(&buf[i * hash_len..(i + 1) * hash_len]);
            hashes.push(hash);
        }

        Ok(hashes)
    }
}

impl BencodeTorrent {
    fn to_torrent_file(self) -> Result<TorrentFile, BitTorrentError> {
        let info_hash = self.info.hash()?;
        let piece_hashes = self.info.split_piece_hashes()?;

        Ok(TorrentFile {
            announce: self.announce,
            info_hash,
            piece_hashes,
            piece_length: self.info.piece_length,
            length: self.info.length,
            name: self.info.name,
        })
    }
}

#[cfg(test)]
mod tracker_response_tests {
    use super::parse_tracker_response;
    use crate::peers::Peer;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    #[test]
    fn parses_compact_and_dictionary_peers() {
        let compact = b"d5:peers6:\x7f\x00\x00\x01\x1a\xe1e";
        assert_eq!(
            parse_tracker_response(compact).unwrap(),
            vec![Peer::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 6881)]
        );

        let dictionary_v4 = b"d5:peersld2:ip9:192.0.2.14:porti6881eeee";
        assert_eq!(
            parse_tracker_response(dictionary_v4).unwrap(),
            vec![Peer::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)), 6881)]
        );

        let dictionary_v6 = b"d5:peersld2:ip3:::14:porti6882eeee";
        assert_eq!(
            parse_tracker_response(dictionary_v6).unwrap(),
            vec![Peer::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 6882)]
        );
    }

    #[test]
    fn rejects_malformed_peer_entries() {
        let invalid: [&[u8]; 5] = [
            b"d5:peers5:abcdee",
            b"d5:peersld4:porti80eeee",
            b"d5:peersld2:ip3:bad4:porti80eeee",
            b"d5:peersld2:ip9:192.0.2.14:porti0eeee",
            b"d5:peersld2:ip9:192.0.2.14:porti65536eeee",
        ];
        for response in invalid {
            assert!(parse_tracker_response(response).is_err());
        }
    }

    #[test]
    fn reports_tracker_failure_reason() {
        let response =
            b"d14:failure reason63:Requested download is not authorized for use with this tracker.e";
        let error = parse_tracker_response(response).unwrap_err();
        assert!(error.to_string().contains(
            "Requested download is not authorized for use with this tracker"
        ));
    }
}