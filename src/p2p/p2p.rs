use std::sync::Arc;
use sha1::{Sha1, Digest};
use tokio::sync::{mpsc, Mutex};
use tokio::task;

use crate::{
    client::Client,
    message::MessageId,
    peers::Peer,
    BitTorrentError,
};

pub const MAX_BLOCK_SIZE: usize = 16384;
pub const MAX_BACKLOG: usize = 5;

#[derive(Clone)]
pub struct Torrent {
    pub peers: Vec<Peer>,
    pub peer_id: [u8; 20],
    pub info_hash: [u8; 20],
    pub piece_hashes: Vec<[u8; 20]>,
    pub piece_length: usize,
    pub length: usize,
    pub name: String,
}

#[derive(Debug)]
struct PieceWork {
    index: usize,
    hash: [u8; 20],
    length: usize,
}

#[derive(Debug)]
struct PieceResult {
    index: usize,
    buf: Vec<u8>,
}


impl Torrent {
    pub async fn download(&self) -> Result<Vec<u8>, BitTorrentError> {
        println!("Starting download for {}", self.name);

        // Create a shared work queue using Arc<Mutex<>> to allow multiple tasks to receive work
        let work_queue = Arc::new(Mutex::new(Vec::with_capacity(self.piece_hashes.len())));
        {
            let mut queue = work_queue.lock().await;
            for (index, hash) in self.piece_hashes.iter().enumerate() {
                let length = self.calculate_piece_size(index);
                let pw = PieceWork {
                    index,
                    hash: *hash,
                    length,
                };
                queue.push(pw);
            }
        }

        let (result_sender, mut result_receiver) = mpsc::unbounded_channel();

        // Start with a reasonable number of workers, but allow dynamic adjustment
        let mut active_workers = std::cmp::min(self.peers.len(), 5); // Start with fewer workers initially
        let mut spawned_workers = 0;

        // Spawn initial workers
        while spawned_workers < active_workers && spawned_workers < self.peers.len() {
            let peer = self.peers[spawned_workers].clone();
            let work_queue_clone = work_queue.clone();
            let result_send = result_sender.clone();
            let torrent_clone = self.clone();

            task::spawn(async move {
                torrent_clone.start_download_worker_with_shared_queue(peer, work_queue_clone, result_send).await;
            });

            spawned_workers += 1;
        }

        // Collect results - pre-allocate the buffer to avoid reallocations
        let mut buf = vec![0u8; self.length];
        let mut done_pieces = 0;
        let total_pieces = self.piece_hashes.len();

        // Track download statistics for more responsive peer management
        let mut last_check_time = std::time::Instant::now();
        let mut last_piece_count = 0;
        let mut last_active_count = active_workers;
        let mut consecutive_slow_periods = 0;  // Track consecutive slow periods

        // Track how long we've been waiting without progress
        let mut last_progress_time = std::time::Instant::now();

        while done_pieces < total_pieces {
            // Use a timeout to detect when we're not making progress
            let timeout_duration = std::time::Duration::from_secs(30); // 30 second timeout

            let result = match tokio::time::timeout(timeout_duration, result_receiver.recv()).await {
                Ok(Some(result)) => result,
                Ok(None) => break, // Channel closed
                Err(_) => {
                    // Timeout occurred - no progress in the last 30 seconds
                    println!("Timeout waiting for pieces, {} pieces remaining", total_pieces - done_pieces);

                    // Check if we've made any progress recently
                    if last_progress_time.elapsed().as_secs() > 120 { // 2 minutes without progress
                        println!("No progress for 2 minutes, terminating download");
                        break;
                    }

                    // Continue waiting
                    continue;
                }
            };

            let begin = result.index * self.piece_length;
            let end = std::cmp::min(begin + self.piece_length, self.length);

            // Use copy_from_slice which is more efficient than manual copying
            buf[begin..end].copy_from_slice(&result.buf);
            done_pieces += 1;

            // Update progress time
            last_progress_time = std::time::Instant::now();

            let percent = (done_pieces as f64 / total_pieces as f64) * 100.0;
            println!("({:.2}%) Downloaded piece #{} from {} active peers", percent, result.index, last_active_count);

            // More responsive peer adjustment: check every few pieces instead of 10
            let current_time = std::time::Instant::now();
            let time_since_check = current_time.duration_since(last_check_time).as_millis() as f64 / 1000.0; // in seconds
            let pieces_since_check = done_pieces - last_piece_count;

            // Adjust peers every 1.5 seconds or every 3 pieces, whichever comes first (more responsive)
            if time_since_check >= 1.5 || pieces_since_check >= 3 {
                // Calculate download rate
                let download_rate = pieces_since_check as f64 / time_since_check.max(0.1); // avoid division by zero

                // More aggressive peer scaling based on download rate
                if download_rate < 2.0 && active_workers < self.peers.len() {  // Even moderate slowness triggers scaling
                    consecutive_slow_periods += 1;

                    // Add peers more aggressively based on how many pieces are left and current performance
                    let remaining_pieces = total_pieces - done_pieces;
                    let estimated_time_left = if download_rate > 0.0 {
                        remaining_pieces as f64 / download_rate
                    } else {
                        f64::MAX
                    };

                    // If we estimate it'll take a long time, add more peers
                    let peers_to_add = if estimated_time_left > 300.0 { // More than 5 minutes remaining
                        std::cmp::min(5, self.peers.len() - active_workers) // Add up to 5 peers
                    } else if estimated_time_left > 120.0 { // More than 2 minutes remaining
                        std::cmp::min(3, self.peers.len() - active_workers) // Add up to 3 peers
                    } else if consecutive_slow_periods >= 2 {
                        std::cmp::min(2, self.peers.len() - active_workers) // Add up to 2 peers
                    } else {
                        std::cmp::min(1, self.peers.len() - active_workers) // Add 1 peer
                    };

                    let mut added = 0;

                    while added < peers_to_add && active_workers < self.peers.len() && spawned_workers < self.peers.len() {
                        let new_peer_idx = spawned_workers % self.peers.len();
                        let peer = self.peers[new_peer_idx].clone();
                        let work_queue_clone = work_queue.clone();
                        let result_send = result_sender.clone();
                        let torrent_clone = self.clone();

                        task::spawn(async move {
                            torrent_clone.start_download_worker_with_shared_queue(peer, work_queue_clone, result_send).await;
                        });

                        active_workers += 1;
                        spawned_workers += 1;
                        added += 1;
                    }

                    if added > 0 {
                        last_active_count = active_workers;
                        println!("Added {} peers, now using {} peers (rate: {:.2} p/s, est. time left: {:.0}s)",
                                added, active_workers, download_rate, estimated_time_left);
                    }
                } else if download_rate >= 5.0 && active_workers > 1 {  // Fast download rate
                    // Potentially reduce peers if we have too many (conservative approach)
                    // For now, we'll just monitor and not reduce, but we could implement this
                } else {
                    // Rate is in acceptable range, reset counters
                    consecutive_slow_periods = 0;
                }

                // Update tracking variables
                last_check_time = current_time;
                last_piece_count = done_pieces;
            }
        }

        // Drop the sender so the receiver knows when all workers are done
        drop(result_sender);

        // Check if we completed all pieces
        if done_pieces == total_pieces {
            Ok(buf)
        } else {
            println!("Download incomplete: {}/{} pieces downloaded", done_pieces, total_pieces);
            // Return what we have, or handle the incomplete download as appropriate
            Ok(buf)
        }
    }

    async fn start_download_worker_with_shared_queue(
        &self,
        peer: Peer,
        work_queue: Arc<Mutex<Vec<PieceWork>>>,
        results: mpsc::UnboundedSender<PieceResult>,
    ) {
        let peer_addr = peer.clone(); // Store peer for error reporting

        // Track failed pieces to prevent infinite retries
        let mut failed_pieces: std::collections::HashMap<usize, u32> = std::collections::HashMap::new();

        // Attempt to connect to the peer
        if let Ok(mut client) = Client::new_async(peer, self.peer_id, self.info_hash).await {
            // Send interested and unchoke messages
            if let Err(e) = client.send_interested().await {
                eprintln!("Failed to send interested to {}: {:?}", peer_addr, e);
                return;
            }

            if let Err(e) = client.send_unchoke().await {
                eprintln!("Failed to send unchoke to {}: {:?}", peer_addr, e);
                return;
            }

            loop {
                // Get work from the shared queue
                let pw = {
                    let mut queue = work_queue.lock().await;
                    if queue.is_empty() {
                        break; // No more work to do
                    }
                    queue.pop().unwrap() // Take a piece of work
                };

                // Check if we've failed to download this piece too many times
                let failure_count = failed_pieces.get(&pw.index).unwrap_or(&0);
                if *failure_count > 5 { // If we've failed more than 5 times, skip this piece
                    eprintln!("Skipping piece {} after {} failed attempts", pw.index, failure_count);
                    continue;
                }

                // Check if the peer has the piece we need
                if !client.bitfield.has_piece(pw.index) {
                    // Put the work back in the queue for another peer
                    let mut queue = work_queue.lock().await;
                    queue.push(pw);
                    continue;
                }

                // Download the piece
                match self.attempt_download_piece(&mut client, &pw).await {
                    Ok(buf) => {
                        // Verify integrity
                        if self.check_integrity(&pw, &buf).is_ok() {
                            // Send result
                            let result = PieceResult {
                                index: pw.index,
                                buf,
                            };

                            if results.send(result).is_err() {
                                // Channel closed, probably means we're done
                                break;
                            }

                            // Send have message to notify peer we have this piece
                            let _ = client.send_have(pw.index).await;

                            // Reset failure count for this piece
                            failed_pieces.insert(pw.index, 0);
                        } else {
                            eprintln!("Piece #{} failed integrity check", pw.index);
                            // Increment failure count for this piece
                            let count = failed_pieces.entry(pw.index).or_insert(0);
                            *count += 1;

                            // Put the work back in the queue for retry
                            let mut queue = work_queue.lock().await;
                            queue.push(pw);
                        }
                    }
                    Err(e) => {
                        eprintln!("Failed to download piece {}: {:?}", pw.index, e);
                        // Increment failure count for this piece
                        let count = failed_pieces.entry(pw.index).or_insert(0);
                        *count += 1;

                        // Check if this is a connection-related error that indicates the peer is no longer available
                        if e.to_string().contains("Broken pipe") ||
                           e.to_string().contains("Connection reset") ||
                           e.to_string().contains("UnexpectedEof") {
                            eprintln!("Peer connection lost: {}, stopping worker", peer_addr);
                            // Put the work back in the queue for another peer
                            let mut queue = work_queue.lock().await;
                            queue.push(pw);
                            break; // Exit the loop since the connection is broken
                        } else if e.to_string().contains("Too many empty responses") ||
                                  e.to_string().contains("Unable to complete piece") {
                            eprintln!("Marking piece {} as problematic after {} failures", pw.index, count);
                            // Put the work back in the queue for another peer to try
                            let mut queue = work_queue.lock().await;
                            queue.push(pw);

                            // Brief pause before trying another piece from this peer
                            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                        } else if e.to_string().contains("Too many idle cycles") {
                            eprintln!("Peer seems unresponsive for piece {}, putting back in queue", pw.index);
                            // Put the work back in the queue for another peer to try
                            let mut queue = work_queue.lock().await;
                            queue.push(pw);

                            // Brief pause before trying another piece from this peer
                            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                        } else if e.to_string().contains("Read timeout") {
                            eprintln!("Read timeout for piece {}, putting back in queue", pw.index);
                            // Put the work back in the queue for another peer to try
                            let mut queue = work_queue.lock().await;
                            queue.push(pw);

                            // Brief pause before trying another piece from this peer
                            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                        } else {
                            // For other errors, also put the work back in the queue to allow other peers to try
                            eprintln!("Retrying piece {} with another peer", pw.index);
                            let mut queue = work_queue.lock().await;
                            queue.push(pw);
                        }
                    }
                }
            }
        } else {
            eprintln!("Could not handshake with {}. Disconnecting", peer_addr);
        }
    }

    async fn attempt_download_piece(
        &self,
        client: &mut Client,
        pw: &PieceWork,
    ) -> Result<Vec<u8>, BitTorrentError> {
        // Pre-allocate the buffer with exact size needed to avoid reallocations
        let mut buf = vec![0u8; pw.length];

        let mut downloaded = 0;
        let mut requested = 0;
        let mut backlog = 0;
        let mut attempts = 0; // Track attempts to prevent infinite loops on bad pieces
        let max_attempts = 5; // Maximum number of attempts for a single piece

        // Use a more efficient approach with less intermediate state checks
        while downloaded < pw.length {
            // If unchoked, send requests until we have enough unfulfilled requests
            if !client.choked {
                // Batch request sending to reduce async overhead
                let mut requests_sent = 0;
                while backlog < MAX_BACKLOG && requested < pw.length && requests_sent < 5 {
                    let block_size = std::cmp::min(MAX_BLOCK_SIZE, pw.length - requested);

                    if let Err(e) = client.send_request(pw.index, requested, block_size).await {
                        eprintln!("Failed to send request for piece {}: {}", pw.index, e);
                        return Err(e);
                    }
                    backlog += 1;
                    requested += block_size;
                    requests_sent += 1;
                }
            }

            // Add timeout to prevent indefinite blocking on unresponsive peers
            let msg = match tokio::time::timeout(std::time::Duration::from_secs(30), client.read()).await {
                Ok(result) => match result {
                    Ok(msg) => msg,
                    Err(e) => {
                        eprintln!("Failed to read from peer for piece {}: {}", pw.index, e);
                        return Err(e);
                    }
                },
                Err(_) => {
                    return Err(BitTorrentError::NetworkError(format!(
                        "Timeout while reading piece {} from peer", pw.index
                    )));
                }
            };

            if let Some(message) = msg {
                match message.id {
                    MessageId::Unchoke => {
                        client.choked = false;
                    },
                    MessageId::Choke => {
                        client.choked = true;
                    },
                    MessageId::Have => {
                        let index = message.parse_have()?;
                        client.bitfield.set_piece(index);
                    },
                    MessageId::Piece => {
                        let n = message.parse_piece(pw.index, &mut buf, downloaded)?;
                        downloaded += n;
                        backlog -= 1;
                    },
                    _ => {
                        // Handle other message types if needed
                    }
                }
            } else {
                // No message received - this shouldn't happen in a well-behaved peer
                // but we'll handle it to prevent infinite loops
                attempts += 1;
                if attempts > max_attempts {
                    return Err(BitTorrentError::NetworkError(format!(
                        "Too many empty responses while downloading piece {}", pw.index
                    )));
                }
                // Brief pause to avoid busy waiting
                tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
            }

            // Also check if we're making progress periodically
            if requested == pw.length && backlog == 0 && downloaded < pw.length {
                // We've requested everything but haven't received it all
                // This might indicate a problem with this peer for this piece
                attempts += 1;
                if attempts > max_attempts {
                    return Err(BitTorrentError::NetworkError(format!(
                        "Unable to complete piece {} after {} attempts", pw.index, max_attempts
                    )));
                }
                // Brief pause before retrying
                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            }
        }

        Ok(buf)
    }

    fn check_integrity(&self, pw: &PieceWork, buf: &[u8]) -> Result<(), &'static str> {
        // Use a reusable hasher to avoid allocations
        let mut hasher = Sha1::new();
        hasher.update(buf);
        let result = hasher.finalize();

        let mut hash_array = [0u8; 20];
        hash_array.copy_from_slice(&result[..20]);

        if hash_array == pw.hash {
            Ok(())
        } else {
            Err("Integrity check failed")
        }
    }

    fn calculate_bounds_for_piece(&self, index: usize) -> (usize, usize) {
        let begin = index * self.piece_length;
        let mut end = begin + self.piece_length;
        if end > self.length {
            end = self.length;
        }
        (begin, end)
    }

    fn calculate_piece_size(&self, index: usize) -> usize {
        let (begin, end) = self.calculate_bounds_for_piece(index);
        end - begin
    }
}