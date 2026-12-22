use bytes::{Buf, BufMut, BytesMut};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;
use thiserror::Error;
use tokio::net::UdpSocket;

pub const UDP_CONNECT_PROTOCOL_ID: u64 = 0x41727101980;
pub const ACTION_CONNECT: u32 = 0;
pub const ACTION_ANNOUNCE: u32 = 1;
pub const ACTION_ERROR: u32 = 3;

#[derive(Debug, Error)]
pub enum UdpTrackerError {
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid tracker host/port: {0}")]
    InvalidUrl(String),
    #[error("short udp packet ({0} bytes)")]
    ShortPacket(usize),
    #[error("transaction id mismatch")]
    TransactionMismatch,
    #[error("unexpected action {0}")]
    UnexpectedAction(u32),
    #[error("tracker error: {0}")]
    TrackerError(String),
}

pub struct UdpAnnounceParams<'a> {
    pub tracker_url: &'a str,
    pub info_hash: &'a [u8; 20],
    pub peer_id: &'a [u8; 20],
    pub downloaded: u64,
    pub left: u64,
    pub uploaded: u64,
    pub event: u32,
    pub port: u16,
}

pub struct UdpAnnounceResult {
    pub interval: u32,
    pub leechers: u32,
    pub seeders: u32,
    pub peers: Vec<SocketAddr>,
}

fn parse_udp_host_port(url: &str) -> Result<(String, u16), UdpTrackerError> {
    let rest = url
        .strip_prefix("udp://")
        .ok_or_else(|| UdpTrackerError::InvalidUrl(url.to_string()))?;
    let host_port = rest.split('/').next().unwrap_or(rest);

    if let Some((host, port_str)) = host_port.rsplit_once(':') {
        let port: u16 = port_str
            .parse()
            .map_err(|_| UdpTrackerError::InvalidUrl(url.to_string()))?;
        let clean_host = host.trim_start_matches('[').trim_end_matches(']');
        Ok((clean_host.to_string(), port))
    } else {
        Ok((host_port.to_string(), 80))
    }
}

fn next_tx_id() -> u32 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(1);
    ((nanos ^ (nanos >> 32)) as u32) | 1
}

async fn send_and_recv_with_retry(
    sock: &UdpSocket,
    pkt: &[u8],
    expected_tx: u32,
    base_timeout: Duration,
    retries: usize,
) -> Result<Vec<u8>, UdpTrackerError> {
    let mut buf = [0u8; 1500];
    let mut last_err: Option<UdpTrackerError> = None;

    for attempt in 0..=retries {
        sock.send(pkt).await?;
        let wait = base_timeout * (1u32 << attempt.min(3));

        match tokio::time::timeout(wait, sock.recv(&mut buf)).await {
            Ok(Ok(n)) => {
                if n < 8 {
                    last_err = Some(UdpTrackerError::ShortPacket(n));
                    continue;
                }
                let mut hdr = &buf[..8];
                let _action = hdr.get_u32();
                let resp_tx = hdr.get_u32();
                if resp_tx != expected_tx {
                    last_err = Some(UdpTrackerError::TransactionMismatch);
                    continue;
                }
                return Ok(buf[..n].to_vec());
            }
            Ok(Err(e)) => last_err = Some(UdpTrackerError::Io(e)),
            Err(_) => {
                last_err = Some(UdpTrackerError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "udp packet timeout",
                )));
            }
        }
    }

    Err(last_err.unwrap_or_else(|| {
        UdpTrackerError::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "udp retries exhausted",
        ))
    }))
}

pub async fn announce_udp(
    params: &UdpAnnounceParams<'_>,
    timeout: Duration,
) -> Result<UdpAnnounceResult, UdpTrackerError> {
    let (host, port) = parse_udp_host_port(params.tracker_url)?;
    let addrs: Vec<SocketAddr> = tokio::time::timeout(
        timeout,
        tokio::net::lookup_host((host.as_str(), port)),
    )
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "dns timeout"))??
    .collect();

    let target = addrs
        .iter()
        .copied()
        .find(|a| a.is_ipv4())
        .or_else(|| addrs.into_iter().next())
        .ok_or_else(|| UdpTrackerError::InvalidUrl(params.tracker_url.to_string()))?;

    let sock = match target {
        SocketAddr::V4(_) => UdpSocket::bind("0.0.0.0:0").await?,
        SocketAddr::V6(_) => UdpSocket::bind("[::]:0").await?,
    };
    sock.connect(target).await?;

    // 1. Connect
    let connect_tx = next_tx_id();
    let mut connect_pkt = BytesMut::with_capacity(16);
    connect_pkt.put_u64(UDP_CONNECT_PROTOCOL_ID);
    connect_pkt.put_u32(ACTION_CONNECT);
    connect_pkt.put_u32(connect_tx);

    let connect_raw = send_and_recv_with_retry(&sock, &connect_pkt, connect_tx, timeout, 2).await?;
    if connect_raw.len() < 16 {
        return Err(UdpTrackerError::ShortPacket(connect_raw.len()));
    }

    let mut resp = &connect_raw[..];
    let resp_action = resp.get_u32();
    let _resp_tx = resp.get_u32();
    if resp_action == ACTION_ERROR {
        return Err(UdpTrackerError::TrackerError(
            String::from_utf8_lossy(resp).into_owned(),
        ));
    }
    if resp_action != ACTION_CONNECT {
        return Err(UdpTrackerError::UnexpectedAction(resp_action));
    }
    let connection_id = resp.get_u64();

    // 2. Announce
    let announce_tx = next_tx_id();
    let key: u32 = announce_tx.rotate_left(7);
    let mut req = BytesMut::with_capacity(98);
    req.put_u64(connection_id);
    req.put_u32(ACTION_ANNOUNCE);
    req.put_u32(announce_tx);
    req.put_slice(params.info_hash);
    req.put_slice(params.peer_id);
    req.put_u64(params.downloaded);
    req.put_u64(params.left);
    req.put_u64(params.uploaded);
    req.put_u32(params.event);
    req.put_u32(0);
    req.put_u32(key);
    req.put_i32(-1);
    req.put_u16(params.port);

    let announce_raw = send_and_recv_with_retry(&sock, &req, announce_tx, timeout, 2).await?;
    if announce_raw.len() < 20 {
        return Err(UdpTrackerError::ShortPacket(announce_raw.len()));
    }

    let mut resp = &announce_raw[..];
    let resp_action = resp.get_u32();
    let _resp_tx = resp.get_u32();
    if resp_action == ACTION_ERROR {
        return Err(UdpTrackerError::TrackerError(
            String::from_utf8_lossy(resp).into_owned(),
        ));
    }
    if resp_action != ACTION_ANNOUNCE {
        return Err(UdpTrackerError::UnexpectedAction(resp_action));
    }

    let interval = resp.get_u32();
    let leechers = resp.get_u32();
    let seeders = resp.get_u32();

    let mut peers = Vec::new();
    while resp.remaining() >= 6 {
        let ip = Ipv4Addr::new(resp.get_u8(), resp.get_u8(), resp.get_u8(), resp.get_u8());
        let p = resp.get_u16();
        if p != 0 {
            peers.push(SocketAddr::V4(SocketAddrV4::new(ip, p)));
        }
    }

    Ok(UdpAnnounceResult {
        interval,
        leechers,
        seeders,
        peers,
    })
}