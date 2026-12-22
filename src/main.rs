mod bencode;
mod metainfo;
mod peer;
mod piece;
mod tracker;
mod udp_tracker;

use anyhow::{Context, Result};
use metainfo::Metainfo;
use peer::{PeerConnection, PeerMessage};
use piece::PieceManager;
use std::collections::HashSet;
use std::io::Write;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinSet;
use tracker::{announce_http, AnnounceRequest};
use udp_tracker::{announce_udp, UdpAnnounceParams};

const MAX_CONCURRENT_PEERS: usize = 48;
const PIPELINE_DEPTH: usize = 8;

static LOG_LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();

fn log_stdout(msg: &str) {
    let lock = LOG_LOCK.get_or_init(|| std::sync::Mutex::new(()));
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{msg}");
    let _ = out.flush();
}

fn log_stderr(msg: &str) {
    let lock = LOG_LOCK.get_or_init(|| std::sync::Mutex::new(()));
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    let mut err = std::io::stderr().lock();
    let _ = writeln!(err, "{msg}");
    let _ = err.flush();
}

struct CliArgs {
    torrent_path: PathBuf,
    out_dir: PathBuf,
    verbose: bool,
}

fn parse_cli_args() -> Result<CliArgs> {
    let mut verbose = false;
    let mut positional = Vec::new();

    for arg in std::env::args().skip(1) {
        if arg == "--verbose" || arg == "-v" {
            verbose = true;
        } else {
            positional.push(arg);
        }
    }

    let torrent_path = PathBuf::from(
        positional
            .first()
            .context("usage: torrent-rs [--verbose|-v] <file.torrent> [out_dir]")?,
    );
    let out_dir = PathBuf::from(
        positional
            .get(1)
            .cloned()
            .unwrap_or_else(|| "./downloads".to_string()),
    );

    Ok(CliArgs {
        torrent_path,
        out_dir,
        verbose,
    })
}

fn generate_peer_id() -> [u8; 20] {
    let mut id = [0u8; 20];
    id[..8].copy_from_slice(b"-TR0001-");
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(1);
    for (i, b) in id[8..].iter_mut().enumerate() {
        let mixed = nanos.wrapping_mul((i as u128 + 1).wrapping_mul(0x9E3779B97F4A7C15));
        *b = b'a' + ((mixed >> (i * 3)) % 26) as u8;
    }
    id
}

fn is_valid_peer_addr(addr: &SocketAddr) -> bool {
    if addr.port() == 0 {
        return false;
    }
    match addr.ip() {
        IpAddr::V4(ip) => {
            !ip.is_unspecified()
                && !ip.is_broadcast()
                && !ip.is_multicast()
                && !ip.is_loopback()
                && !ip.is_link_local()
                && ip.octets()[0] != 0
        }
        IpAddr::V6(ip) => !ip.is_unspecified() && !ip.is_multicast() && !ip.is_loopback(),
    }
}

fn build_http_client() -> Option<reqwest::Client> {
    match reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
    {
        Ok(c) => Some(c),
        Err(e) => {
            log_stderr(&format!("Failed to build HTTP client: {e}"));
            None
        }
    }
}

async fn announce_once_to_trackers(
    urls: &[String],
    info_hash: [u8; 20],
    peer_id: [u8; 20],
    port: u16,
    uploaded: u64,
    downloaded: u64,
    left: u64,
    event: Option<&'static str>,
    verbose: bool,
) -> Vec<SocketAddr> {
    let http_client = build_http_client();
    let mut join_set = JoinSet::new();

    for url in urls {
        let url = url.clone();
        let client = http_client.clone();

        join_set.spawn(async move {
            if url.starts_with("http://") || url.starts_with("https://") {
                let Some(client) = client else {
                    return Vec::new();
                };
                let req = AnnounceRequest {
                    announce_url: &url,
                    info_hash: &info_hash,
                    peer_id: &peer_id,
                    port,
                    uploaded,
                    downloaded,
                    left,
                    compact: true,
                    event,
                };
                match tokio::time::timeout(Duration::from_secs(10), announce_http(&client, &req)).await {
                    Ok(Ok(resp)) => {
                        if event == Some("started") || verbose {
                            log_stdout(&format!(
                                "[HTTP tracker] {url} -> {} peers (interval={}s)",
                                resp.peers.len(),
                                resp.interval
                            ));
                        }
                        resp.peers
                    }
                    Ok(Err(e)) => {
                        if verbose {
                            log_stderr(&format!("[HTTP tracker] {url} failed: {e}"));
                        }
                        Vec::new()
                    }
                    Err(_) => {
                        if verbose {
                            log_stderr(&format!("[HTTP tracker] {url} timed out"));
                        }
                        Vec::new()
                    }
                }
            } else if url.starts_with("udp://") {
                let udp_event = match event {
                    Some("completed") => 1,
                    Some("started") => 2,
                    Some("stopped") => 3,
                    _ => 0,
                };
                let params = UdpAnnounceParams {
                    tracker_url: &url,
                    info_hash: &info_hash,
                    peer_id: &peer_id,
                    downloaded,
                    left,
                    uploaded,
                    event: udp_event,
                    port,
                };
                match announce_udp(&params, Duration::from_secs(5)).await {
                    Ok(resp) => {
                        if event == Some("started") || verbose {
                            log_stdout(&format!(
                                "[UDP tracker]  {url} -> {} peers (seeders={}, leechers={}, interval={}s)",
                                resp.peers.len(),
                                resp.seeders,
                                resp.leechers,
                                resp.interval
                            ));
                        }
                        resp.peers
                    }
                    Err(e) => {
                        if verbose {
                            log_stderr(&format!("[UDP tracker]  {url} failed: {e}"));
                        }
                        Vec::new()
                    }
                }
            } else {
                Vec::new()
            }
        });
    }

    let mut unique_peers = HashSet::new();
    while let Some(res) = join_set.join_next().await {
        if let Ok(peers) = res {
            unique_peers.extend(peers.into_iter().filter(is_valid_peer_addr));
        }
    }

    unique_peers.into_iter().collect()
}

async fn run_peer_session(
    addr: SocketAddr,
    metainfo: Metainfo,
    peer_id: [u8; 20],
    manager: Arc<Mutex<PieceManager>>,
    out_dir: PathBuf,
    verbose: bool,
) {
    if manager.lock().await.is_complete() {
        return;
    }

    let timeout = Duration::from_secs(5);
    let mut conn = match PeerConnection::connect_and_handshake(
        addr,
        metainfo.info_hash,
        peer_id,
        timeout,
    )
    .await
    {
        Ok(c) => c,
        Err(e) => {
            if verbose {
                log_stderr(&format!("[peer] {addr} handshake failed: {e}"));
            }
            return;
        }
    };

    if verbose {
        let remote_id_str = String::from_utf8_lossy(&conn.peer_id);
        log_stdout(&format!(
            "[peer] connected to {} (id={remote_id_str})",
            conn.addr
        ));
    }

    let num_pieces = metainfo.piece_hashes.len();
    let mut peer_bitfield = vec![0u8; num_pieces.div_ceil(8)];
    let mut keepalive_interval = tokio::time::interval(Duration::from_secs(45));
    keepalive_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        if manager.lock().await.is_complete() {
            break;
        }

        let msg = tokio::select! {
            _ = keepalive_interval.tick() => {
                if conn.send_message(&PeerMessage::KeepAlive).await.is_err() {
                    break;
                }
                continue;
            }
            res = tokio::time::timeout(Duration::from_secs(90), conn.read_message()) => {
                match res {
                    Ok(Ok(m)) => m,
                    _ => break,
                }
            }
        };

        conn.apply_state_from_message(&msg);

        match msg {
            PeerMessage::Bitfield(bf) => {
                let copy_len = peer_bitfield.len().min(bf.len());
                peer_bitfield[..copy_len].copy_from_slice(&bf[..copy_len]);
                if !conn.state.am_interested
                    && (0..num_pieces).any(|i| PieceManager::peer_has_piece(&peer_bitfield, i))
                {
                    if conn.send_message(&PeerMessage::Interested).await.is_err() {
                        break;
                    }
                    conn.state.am_interested = true;
                }
            }
            PeerMessage::Have(idx) => {
                let i = idx as usize;
                if i < num_pieces {
                    peer_bitfield[i / 8] |= 1 << (7 - (i % 8));
                    if !conn.state.am_interested && PieceManager::peer_has_piece(&peer_bitfield, i) {
                        if conn.send_message(&PeerMessage::Interested).await.is_err() {
                            break;
                        }
                        conn.state.am_interested = true;
                    }
                }
            }
            PeerMessage::Unchoke => {
                let reqs = {
                    let mut guard = manager.lock().await;
                    guard.next_requests_for_peer(&peer_bitfield, PIPELINE_DEPTH)
                };
                for r in reqs {
                    if conn.send_message(&PeerMessage::Request(r)).await.is_err() {
                        return;
                    }
                }
            }
            PeerMessage::Piece(block) => {
                let to_write = {
                    let mut guard = manager.lock().await;
                    match guard.ingest_block_for_write(block) {
                        Ok(opt) => opt,
                        Err(_) => break,
                    }
                };

                if let Some((piece_idx, verified_buf)) = to_write {
                    match PieceManager::write_piece_to_files(
                        &metainfo,
                        piece_idx,
                        &verified_buf,
                        &out_dir,
                    )
                    .await
                    {
                        Ok(()) => {
                            let done_bytes = {
                                let mut guard = manager.lock().await;
                                guard.mark_piece_verified(piece_idx);
                                guard.verified_bytes()
                            };
                            log_stdout(&format!(
                                "[peer {}] verified piece {piece_idx} -> {done_bytes}/{} bytes",
                                conn.addr, metainfo.total_length
                            ));
                        }
                        Err(e) => {
                            log_stderr(&format!(
                                "[peer {}] disk write failed for piece {piece_idx}: {e}",
                                conn.addr
                            ));
                            let mut guard = manager.lock().await;
                            guard.reset_piece_after_io_error(piece_idx);
                        }
                    }
                }

                if !conn.state.peer_choking {
                    let reqs = {
                        let mut guard = manager.lock().await;
                        guard.next_requests_for_peer(&peer_bitfield, PIPELINE_DEPTH)
                    };
                    for r in reqs {
                        if conn.send_message(&PeerMessage::Request(r)).await.is_err() {
                            return;
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_cli_args()?;

    let torrent_bytes = tokio::fs::read(&args.torrent_path).await?;
    let metainfo = Metainfo::from_bytes(&torrent_bytes)?;
    let peer_id = generate_peer_id();

    let manager = Arc::new(Mutex::new(PieceManager::new(metainfo.clone())));
    let left = manager.lock().await.bytes_left();

    let peers = announce_once_to_trackers(
        &metainfo.announce_list,
        metainfo.info_hash,
        peer_id,
        6881,
        0,
        0,
        left,
        Some("started"),
        args.verbose,
    )
    .await;

    log_stdout(&format!(
        "Total valid unique peers discovered: {}",
        peers.len()
    ));
    if peers.is_empty() {
        anyhow::bail!("no valid peers returned by any tracker");
    }

    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_PEERS));
    let mut join_set = JoinSet::new();

    for addr in peers {
        if manager.lock().await.is_complete() {
            break;
        }
        let permit = Arc::clone(&semaphore).acquire_owned().await?;
        let meta = metainfo.clone();
        let mgr = Arc::clone(&manager);
        let dir = args.out_dir.clone();
        let verbose = args.verbose;

        join_set.spawn(async move {
            let _permit = permit;
            run_peer_session(addr, meta, peer_id, mgr, dir, verbose).await;
        });
    }

    while join_set.join_next().await.is_some() {
        if manager.lock().await.is_complete() {
            join_set.abort_all();
            break;
        }
    }

    let verified_bytes = manager.lock().await.verified_bytes();
    let is_complete = manager.lock().await.is_complete();

    if is_complete {
        log_stdout("[tracker] announcing event=completed...");
        let _ = announce_once_to_trackers(
            &metainfo.announce_list,
            metainfo.info_hash,
            peer_id,
            6881,
            0,
            verified_bytes,
            0,
            Some("completed"),
            args.verbose,
        )
        .await;
    }

    log_stdout(&format!(
        "Finished run: {verified_bytes}/{} bytes verified",
        metainfo.total_length
    ));

    Ok(())
}