use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{RwLock, mpsc, oneshot};

use crate::protocol::{
    FileMeta, ProtocolError, ResponseCode, STREAM_BUF_SIZE, TransferOffer, read_offer,
    read_response, write_offer, write_response,
};

#[derive(Debug, Clone)]
pub enum TransferDirection {
    Sending,
    Receiving,
}

#[derive(Debug, Clone)]
pub struct TransferProgress {
    pub direction: TransferDirection,
    pub peer_name: String,
    pub current_file: String,
    pub file_index: usize,
    pub total_files: usize,
    pub bytes_transferred: u64,
    pub total_bytes: u64,
    pub speed_mbps: f64,
}

#[derive(Debug)]
pub struct IncomingOffer {
    pub peer_addr: SocketAddr,
    pub offer: TransferOffer,
    pub respond: oneshot::Sender<bool>,
}

#[derive(Debug, Clone)]
pub enum TransferEvent {
    Progress(TransferProgress),
    Completed {
        direction: TransferDirection,
        peer_name: String,
        total_files: usize,
        total_bytes: u64,
        avg_speed_mbps: f64,
        saved_dir: Option<PathBuf>,
    },
    Failed {
        direction: TransferDirection,
        message: String,
    },
}

/// Configure a TCP stream for maximum LAN throughput.
fn tune_tcp_stream(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
}

/// Start the async TCP receiver server.
pub async fn start_receiver(
    bind_port: u16,
    save_dir: Arc<RwLock<PathBuf>>,
    auto_accept: Arc<RwLock<bool>>,
    offer_tx: mpsc::UnboundedSender<IncomingOffer>,
    event_tx: mpsc::UnboundedSender<TransferEvent>,
) -> std::io::Result<SocketAddr> {
    let listener = TcpListener::bind(("0.0.0.0", bind_port)).await?;
    let local_addr = listener.local_addr()?;

    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, peer_addr)) => {
                    tune_tcp_stream(&stream);
                    let save_dir = Arc::clone(&save_dir);
                    let auto_accept = Arc::clone(&auto_accept);
                    let offer_tx = offer_tx.clone();
                    let event_tx = event_tx.clone();
                    tokio::spawn(async move {
                        if let Err(err) = handle_incoming_connection(
                            stream,
                            peer_addr,
                            save_dir,
                            auto_accept,
                            offer_tx,
                            event_tx.clone(),
                        )
                        .await
                        {
                            let _ = event_tx.send(TransferEvent::Failed {
                                direction: TransferDirection::Receiving,
                                message: err.to_string(),
                            });
                        }
                    });
                }
                Err(_) => break,
            }
        }
    });

    Ok(local_addr)
}

async fn handle_incoming_connection(
    mut stream: TcpStream,
    peer_addr: SocketAddr,
    save_dir: Arc<RwLock<PathBuf>>,
    auto_accept: Arc<RwLock<bool>>,
    offer_tx: mpsc::UnboundedSender<IncomingOffer>,
    event_tx: mpsc::UnboundedSender<TransferEvent>,
) -> Result<(), ProtocolError> {
    let offer = read_offer(&mut stream).await?;
    let accept = if *auto_accept.read().await {
        true
    } else {
        let (tx, rx) = oneshot::channel();
        let _ = offer_tx.send(IncomingOffer {
            peer_addr,
            offer: offer.clone(),
            respond: tx,
        });
        rx.await.unwrap_or(false)
    };

    if !accept {
        write_response(&mut stream, ResponseCode::Reject).await?;
        return Err(ProtocolError::Rejected);
    }

    write_response(&mut stream, ResponseCode::Accept).await?;

    let dest_root = save_dir.read().await.clone();
    tokio::fs::create_dir_all(&dest_root).await?;

    let total_files = offer.files.len();
    let total_bytes = offer.total_bytes;
    let mut transferred: u64 = 0;
    let started = Instant::now();
    let mut last_emit = Instant::now();

    // Single reusable 1 MiB heap buffer -> constant minimal RAM!
    let mut buf = vec![0u8; STREAM_BUF_SIZE];

    for (idx, file_meta) in offer.files.iter().enumerate() {
        let safe_name = sanitize_filename(&file_meta.name)?;
        let out_path = unique_dest_path(&dest_root, &safe_name);
        let mut out_file = File::create(&out_path).await?;
        let mut hasher = blake3::Hasher::new();
        let mut remaining = file_meta.size;

        while remaining > 0 {
            let to_read = (remaining as usize).min(buf.len());
            let n = stream.read(&mut buf[..to_read]).await?;
            if n == 0 {
                return Err(ProtocolError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "Connection closed mid-file",
                )));
            }
            out_file.write_all(&buf[..n]).await?;
            hasher.update(&buf[..n]);
            remaining -= n as u64;
            transferred += n as u64;

            if last_emit.elapsed().as_millis() >= 80 {
                last_emit = Instant::now();
                let secs = started.elapsed().as_secs_f64().max(0.001);
                let _ = event_tx.send(TransferEvent::Progress(TransferProgress {
                    direction: TransferDirection::Receiving,
                    peer_name: offer.sender_name.clone(),
                    current_file: file_meta.name.clone(),
                    file_index: idx + 1,
                    total_files,
                    bytes_transferred: transferred,
                    total_bytes,
                    speed_mbps: (transferred as f64 / (1024.0 * 1024.0)) / secs,
                }));
            }
        }

        out_file.flush().await?;

        // Verify 32-byte BLAKE3 hash sent right after raw file bytes
        let mut expected_hash = [0u8; 32];
        stream.read_exact(&mut expected_hash).await?;
        let actual_hash = *hasher.finalize().as_bytes();
        if actual_hash != expected_hash {
            write_response(&mut stream, ResponseCode::HashError).await?;
            let _ = tokio::fs::remove_file(&out_path).await;
            return Err(ProtocolError::HashMismatch(file_meta.name.clone()));
        }
    }

    write_response(&mut stream, ResponseCode::Ok).await?;

    let secs = started.elapsed().as_secs_f64().max(0.001);
    let _ = event_tx.send(TransferEvent::Completed {
        direction: TransferDirection::Receiving,
        peer_name: offer.sender_name,
        total_files,
        total_bytes,
        avg_speed_mbps: (total_bytes as f64 / (1024.0 * 1024.0)) / secs,
        saved_dir: Some(dest_root),
    });

    Ok(())
}

/// Send one or more files to a target peer over TCP with real-time BLAKE3 verification.
pub async fn send_files(
    target_addr: SocketAddr,
    peer_name: String,
    sender_id: String,
    sender_name: String,
    paths: Vec<PathBuf>,
    event_tx: mpsc::UnboundedSender<TransferEvent>,
) -> Result<(), ProtocolError> {
    let mut files_meta = Vec::with_capacity(paths.len());
    let mut total_bytes: u64 = 0;

    for path in &paths {
        let meta = tokio::fs::metadata(path).await?;
        if !meta.is_file() {
            return Err(ProtocolError::InvalidPath(format!(
                "{} is not a regular file",
                path.display()
            )));
        }
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| ProtocolError::InvalidPath(path.display().to_string()))?
            .to_string();
        let size = meta.len();
        total_bytes += size;
        files_meta.push(FileMeta { name, size });
    }

    let mut stream = TcpStream::connect(target_addr).await?;
    tune_tcp_stream(&stream);

    let offer = TransferOffer {
        sender_id,
        sender_name,
        files: files_meta.clone(),
        total_bytes,
    };
    write_offer(&mut stream, &offer).await?;

    let resp = read_response(&mut stream).await?;
    if resp != ResponseCode::Accept {
        return Err(ProtocolError::Rejected);
    }

    let total_files = paths.len();
    let mut transferred: u64 = 0;
    let started = Instant::now();
    let mut last_emit = Instant::now();
    let mut buf = vec![0u8; STREAM_BUF_SIZE];

    for (idx, (path, meta)) in paths.iter().zip(files_meta.iter()).enumerate() {
        let mut file = File::open(path).await?;
        let mut hasher = blake3::Hasher::new();

        loop {
            let n = file.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            stream.write_all(&buf[..n]).await?;
            hasher.update(&buf[..n]);
            transferred += n as u64;

            if last_emit.elapsed().as_millis() >= 80 {
                last_emit = Instant::now();
                let secs = started.elapsed().as_secs_f64().max(0.001);
                let _ = event_tx.send(TransferEvent::Progress(TransferProgress {
                    direction: TransferDirection::Sending,
                    peer_name: peer_name.clone(),
                    current_file: meta.name.clone(),
                    file_index: idx + 1,
                    total_files,
                    bytes_transferred: transferred,
                    total_bytes,
                    speed_mbps: (transferred as f64 / (1024.0 * 1024.0)) / secs,
                }));
            }
        }

        // Send 32-byte BLAKE3 digest immediately after file bytes
        let hash = hasher.finalize();
        stream.write_all(hash.as_bytes()).await?;
    }

    stream.flush().await?;

    let final_resp = read_response(&mut stream).await?;
    if final_resp != ResponseCode::Ok {
        return Err(ProtocolError::UnexpectedCode(final_resp as u8));
    }

    let secs = started.elapsed().as_secs_f64().max(0.001);
    let _ = event_tx.send(TransferEvent::Completed {
        direction: TransferDirection::Sending,
        peer_name,
        total_files,
        total_bytes,
        avg_speed_mbps: (total_bytes as f64 / (1024.0 * 1024.0)) / secs,
        saved_dir: None,
    });

    Ok(())
}

/// Prevent directory traversal attacks by extracting only a safe file name.
fn sanitize_filename(name: &str) -> Result<String, ProtocolError> {
    let p = Path::new(name);
    let mut clean = None;
    for comp in p.components() {
        if let Component::Normal(os_str) = comp {
            clean = os_str.to_str().map(|s| s.to_string());
        }
    }
    clean.ok_or_else(|| ProtocolError::InvalidPath(name.to_string()))
}

/// If a file already exists at `dir/name`, append ` (1)`, ` (2)`, etc.
fn unique_dest_path(dir: &Path, filename: &str) -> PathBuf {
    let candidate = dir.join(filename);
    if !candidate.exists() {
        return candidate;
    }
    let stem = Path::new(filename)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(filename);
    let ext = Path::new(filename).extension().and_then(|e| e.to_str());
    for i in 1..10_000 {
        let new_name = match ext {
            Some(e) => format!("{stem} ({i}).{e}"),
            None => format!("{stem} ({i})"),
        };
        let path = dir.join(new_name);
        if !path.exists() {
            return path;
        }
    }
    dir.join(format!("{filename}.dup"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[tokio::test]
    async fn test_high_speed_transfer_and_blake3_verification() {
        let tmp = std::env::temp_dir().join(format!("flashdrop_test_{}", rand::random::<u32>()));
        let src_dir = tmp.join("src");
        let dst_dir = tmp.join("dst");
        tokio::fs::create_dir_all(&src_dir).await.unwrap();
        tokio::fs::create_dir_all(&dst_dir).await.unwrap();

        // Create a 32 MiB test file
        let test_file = src_dir.join("payload_32mb.bin");
        let chunk = vec![0xABu8; 1024 * 1024];
        {
            let mut f = File::create(&test_file).await.unwrap();
            for _ in 0..32 {
                f.write_all(&chunk).await.unwrap();
            }
            f.flush().await.unwrap();
        }

        let (offer_tx, _offer_rx) = mpsc::unbounded_channel();
        let (recv_ev_tx, mut recv_ev_rx) = mpsc::unbounded_channel();
        let (send_ev_tx, _send_ev_rx) = mpsc::unbounded_channel();

        let addr = start_receiver(
            0,
            Arc::new(RwLock::new(dst_dir.clone())),
            Arc::new(RwLock::new(true)),
            offer_tx,
            recv_ev_tx,
        )
        .await
        .unwrap();

        let target_addr = SocketAddr::from(([127, 0, 0, 1], addr.port()));
        let started = Instant::now();
        send_files(
            target_addr,
            "Local Receiver".to_string(),
            "sender-1".to_string(),
            "Local Sender".to_string(),
            vec![test_file.clone()],
            send_ev_tx,
        )
        .await
        .unwrap();
        let elapsed = started.elapsed();

        // Wait for receiver completion event
        let mut completed = false;
        while let Some(ev) = recv_ev_rx.recv().await {
            if let TransferEvent::Completed { total_bytes, .. } = ev {
                assert_eq!(total_bytes, 32 * 1024 * 1024);
                completed = true;
                break;
            }
        }
        assert!(completed);

        let received_file = dst_dir.join("payload_32mb.bin");
        let src_meta = tokio::fs::metadata(&test_file).await.unwrap();
        let dst_meta = tokio::fs::metadata(&received_file).await.unwrap();
        assert_eq!(src_meta.len(), dst_meta.len());

        let mbps = 32.0 / elapsed.as_secs_f64();
        println!("32 MiB transfer + BLAKE3 verified in {:?} ({:.1} MB/s)", elapsed, mbps);

        let _ = tokio::fs::remove_dir_all(&tmp).await;
    }
}
