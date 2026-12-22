use crate::bencode::{parse_torrent_bencode, BValue};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TrackerError {
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("bencode error: {0}")]
    Bencode(#[from] crate::bencode::BencodeError),
    #[error("tracker response must be a bencoded dictionary")]
    ResponseNotDict,
    #[error("tracker rejected announce: {0}")]
    FailureReason(String),
    #[error("missing interval in tracker response")]
    MissingInterval,
    #[error("invalid peers format in tracker response")]
    InvalidPeers,
}

#[derive(Debug, Clone)]
pub struct AnnounceRequest<'a> {
    pub announce_url: &'a str,
    pub info_hash: &'a [u8; 20],
    pub peer_id: &'a [u8; 20],
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub compact: bool,
    pub event: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct AnnounceResponse {
    pub interval: u64,
    #[allow(dead_code)]
    pub min_interval: Option<u64>,
    #[allow(dead_code)]
    pub complete: Option<u64>,
    #[allow(dead_code)]
    pub incomplete: Option<u64>,
    pub peers: Vec<SocketAddr>,
}

pub fn urlencode_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
        let is_unreserved = b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'.' | b'_' | b'~');
        if is_unreserved {
            out.push(b as char);
        } else {
            let _ = write!(out, "%{:02X}", b);
        }
    }
    out
}

pub fn build_announce_url(req: &AnnounceRequest<'_>) -> String {
    let sep = if req.announce_url.contains('?') { '&' } else { '?' };
    let mut url = format!(
        "{}{}info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact={}",
        req.announce_url,
        sep,
        urlencode_bytes(req.info_hash),
        urlencode_bytes(req.peer_id),
        req.port,
        req.uploaded,
        req.downloaded,
        req.left,
        if req.compact { 1 } else { 0 },
    );

    if let Some(ev) = req.event {
        let _ = write!(url, "&event={}", urlencode_bytes(ev.as_bytes()));
    }

    url
}

pub async fn announce_http(
    client: &reqwest::Client,
    req: &AnnounceRequest<'_>,
) -> Result<AnnounceResponse, TrackerError> {
    let url = build_announce_url(req);
    let body = client.get(&url).send().await?.error_for_status()?.bytes().await?;
    parse_announce_response(&body)
}

pub fn parse_announce_response(raw: &[u8]) -> Result<AnnounceResponse, TrackerError> {
    let parsed = parse_torrent_bencode(raw)?;
    let dict = match &parsed.root {
        BValue::Dict(d) => d,
        _ => return Err(TrackerError::ResponseNotDict),
    };

    if let Some(BValue::Bytes(reason)) = dict.get(b"failure reason".as_slice()) {
        let msg = String::from_utf8_lossy(reason).into_owned();
        return Err(TrackerError::FailureReason(msg));
    }

    let interval = match dict.get(b"interval".as_slice()) {
        Some(BValue::Int(i)) if *i > 0 => *i as u64,
        _ => return Err(TrackerError::MissingInterval),
    };

    let min_interval = match dict.get(b"min interval".as_slice()) {
        Some(BValue::Int(i)) if *i >= 0 => Some(*i as u64),
        _ => None,
    };

    let complete = match dict.get(b"complete".as_slice()) {
        Some(BValue::Int(i)) if *i >= 0 => Some(*i as u64),
        _ => None,
    };

    let incomplete = match dict.get(b"incomplete".as_slice()) {
        Some(BValue::Int(i)) if *i >= 0 => Some(*i as u64),
        _ => None,
    };

    let peers = match dict.get(b"peers".as_slice()) {
        Some(BValue::Bytes(compact_bytes)) => parse_compact_peers(compact_bytes)?,
        Some(BValue::List(peer_dicts)) => parse_dict_peers(peer_dicts)?,
        _ => return Err(TrackerError::InvalidPeers),
    };

    Ok(AnnounceResponse {
        interval,
        min_interval,
        complete,
        incomplete,
        peers,
    })
}

fn parse_compact_peers(bytes: &[u8]) -> Result<Vec<SocketAddr>, TrackerError> {
    if bytes.len() % 6 != 0 {
        return Err(TrackerError::InvalidPeers);
    }

    let mut addrs = Vec::with_capacity(bytes.len() / 6);
    for chunk in bytes.chunks_exact(6) {
        let ip = Ipv4Addr::new(chunk[0], chunk[1], chunk[2], chunk[3]);
        let port = u16::from_be_bytes([chunk[4], chunk[5]]);
        if port == 0 {
            continue;
        }
        addrs.push(SocketAddr::V4(SocketAddrV4::new(ip, port)));
    }
    Ok(addrs)
}

fn parse_dict_peers(items: &[BValue<'_>]) -> Result<Vec<SocketAddr>, TrackerError> {
    let mut addrs = Vec::with_capacity(items.len());
    for item in items {
        let pdict = match item {
            BValue::Dict(d) => d,
            _ => continue,
        };

        let ip_str = match pdict.get(b"ip".as_slice()) {
            Some(BValue::Bytes(b)) => std::str::from_utf8(b).ok(),
            _ => None,
        };
        let port = match pdict.get(b"port".as_slice()) {
            Some(BValue::Int(p)) if *p > 0 && *p <= u16::MAX as i64 => Some(*p as u16),
            _ => None,
        };

        if let (Some(ip_s), Some(p)) = (ip_str, port) {
            if let Ok(ip) = ip_s.parse::<std::net::IpAddr>() {
                addrs.push(SocketAddr::new(ip, p));
            }
        }
    }
    Ok(addrs)
}

#[allow(dead_code)]
fn _get_opt_int(dict: &BTreeMap<&[u8], BValue<'_>>, key: &[u8]) -> Option<i64> {
    match dict.get(key) {
        Some(BValue::Int(v)) => Some(*v),
        _ => None,
    }
}