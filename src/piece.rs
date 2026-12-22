use crate::metainfo::Metainfo;
use crate::peer::{BlockRequest, PieceBlock, BLOCK_SIZE};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::fs::{self, OpenOptions};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

const IN_FLIGHT_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Error)]
pub enum PieceError {
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("piece index {0} out of range")]
    InvalidPieceIndex(usize),
    #[error("block offset/length out of bounds for piece {0}")]
    InvalidBlockBounds(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PieceStatus {
    Missing,
    InProgress,
    Writing,
    Verified,
}

#[derive(Debug, Clone)]
struct ActivePiece {
    buf: Vec<u8>,
    received_blocks: HashSet<u32>,
    in_flight: HashMap<u32, Instant>,
    total_blocks: usize,
}

pub struct PieceManager {
    metainfo: Metainfo,
    statuses: Vec<PieceStatus>,
    active: Vec<Option<ActivePiece>>,
}

impl PieceManager {
    pub fn new(metainfo: Metainfo) -> Self {
        let num_pieces = metainfo.piece_hashes.len();
        Self {
            metainfo,
            statuses: vec![PieceStatus::Missing; num_pieces],
            active: vec![None; num_pieces],
        }
    }

    pub fn num_pieces(&self) -> usize {
        self.metainfo.piece_hashes.len()
    }

    pub fn is_complete(&self) -> bool {
        self.statuses.iter().all(|s| *s == PieceStatus::Verified)
    }

    pub fn verified_bytes(&self) -> u64 {
        self.statuses
            .iter()
            .enumerate()
            .filter(|(_, s)| **s == PieceStatus::Verified)
            .filter_map(|(idx, _)| self.metainfo.piece_size(idx))
            .sum()
    }

    pub fn bytes_left(&self) -> u64 {
        self.metainfo.total_length.saturating_sub(self.verified_bytes())
    }

    pub fn peer_has_piece(bitfield: &[u8], piece_index: usize) -> bool {
        let byte_idx = piece_index / 8;
        let bit_idx = 7 - (piece_index % 8);
        bitfield
            .get(byte_idx)
            .map(|b| (b & (1 << bit_idx)) != 0)
            .unwrap_or(false)
    }

    pub fn next_requests_for_peer(
        &mut self,
        peer_bitfield: &[u8],
        max_requests: usize,
    ) -> Vec<BlockRequest> {
        let mut out = Vec::with_capacity(max_requests);
        if max_requests == 0 {
            return out;
        }
        let now = Instant::now();

        for piece_idx in 0..self.num_pieces() {
            if out.len() >= max_requests {
                return out;
            }
            if self.statuses[piece_idx] == PieceStatus::InProgress
                && Self::peer_has_piece(peer_bitfield, piece_idx)
            {
                self.collect_missing_blocks(piece_idx, max_requests - out.len(), now, &mut out);
            }
        }

        for piece_idx in 0..self.num_pieces() {
            if out.len() >= max_requests {
                break;
            }
            if self.statuses[piece_idx] == PieceStatus::Missing
                && Self::peer_has_piece(peer_bitfield, piece_idx)
            {
                let Some(p_size) = self.metainfo.piece_size(piece_idx) else {
                    continue;
                };
                let p_len = p_size as usize;
                let total_blocks = p_len.div_ceil(BLOCK_SIZE as usize);
                self.statuses[piece_idx] = PieceStatus::InProgress;
                self.active[piece_idx] = Some(ActivePiece {
                    buf: vec![0u8; p_len],
                    received_blocks: HashSet::with_capacity(total_blocks),
                    in_flight: HashMap::with_capacity(total_blocks),
                    total_blocks,
                });
                self.collect_missing_blocks(piece_idx, max_requests - out.len(), now, &mut out);
            }
        }

        out
    }

    fn collect_missing_blocks(
        &mut self,
        piece_idx: usize,
        limit: usize,
        now: Instant,
        out: &mut Vec<BlockRequest>,
    ) {
        let Some(active) = self.active[piece_idx].as_mut() else {
            return;
        };
        let piece_len = active.buf.len() as u32;
        let mut offset: u32 = 0;

        while offset < piece_len && out.len() < limit {
            let remaining = piece_len - offset;
            let req_len = remaining.min(BLOCK_SIZE);

            if !active.received_blocks.contains(&offset) {
                let is_expired = active
                    .in_flight
                    .get(&offset)
                    .map(|sent_at| now.duration_since(*sent_at) >= IN_FLIGHT_TIMEOUT)
                    .unwrap_or(true);

                if is_expired {
                    active.in_flight.insert(offset, now);
                    out.push(BlockRequest {
                        index: piece_idx as u32,
                        begin: offset,
                        length: req_len,
                    });
                }
            }
            offset += req_len;
        }
    }

    /// Ingests a block and, once all blocks pass SHA-1 verification, returns the piece buffer
    /// so the caller can write it to disk without holding the `PieceManager` mutex.
    pub fn ingest_block_for_write(
        &mut self,
        block: PieceBlock,
    ) -> Result<Option<(usize, Vec<u8>)>, PieceError> {
        let piece_idx = block.index as usize;
        if piece_idx >= self.num_pieces() {
            return Err(PieceError::InvalidPieceIndex(piece_idx));
        }
        if matches!(
            self.statuses[piece_idx],
            PieceStatus::Verified | PieceStatus::Writing
        ) {
            return Ok(None);
        }

        let Some(active) = self.active[piece_idx].as_mut() else {
            return Ok(None);
        };

        let begin = block.begin as usize;
        let end = begin
            .checked_add(block.data.len())
            .ok_or(PieceError::InvalidBlockBounds(piece_idx))?;

        if end > active.buf.len() {
            return Err(PieceError::InvalidBlockBounds(piece_idx));
        }

        active.buf[begin..end].copy_from_slice(&block.data);
        active.received_blocks.insert(block.begin);
        active.in_flight.remove(&block.begin);

        if active.received_blocks.len() < active.total_blocks {
            return Ok(None);
        }

        let digest: [u8; 20] = Sha1::digest(&active.buf).into();
        let expected = self.metainfo.piece_hashes[piece_idx];

        if digest != expected {
            self.active[piece_idx] = None;
            self.statuses[piece_idx] = PieceStatus::Missing;
            return Ok(None);
        }

        let verified_buf = self.active[piece_idx]
            .take()
            .map(|a| a.buf)
            .unwrap_or_default();
        self.statuses[piece_idx] = PieceStatus::Writing;
        Ok(Some((piece_idx, verified_buf)))
    }

    pub fn mark_piece_verified(&mut self, piece_idx: usize) {
        if piece_idx < self.num_pieces() {
            self.statuses[piece_idx] = PieceStatus::Verified;
        }
    }

    pub fn reset_piece_after_io_error(&mut self, piece_idx: usize) {
        if piece_idx < self.num_pieces() {
            self.active[piece_idx] = None;
            self.statuses[piece_idx] = PieceStatus::Missing;
        }
    }

    pub async fn write_piece_to_files(
        metainfo: &Metainfo,
        piece_idx: usize,
        data: &[u8],
        out_dir: &Path,
    ) -> Result<(), PieceError> {
        let mut piece_global_start = (piece_idx as u64) * metainfo.piece_length;
        let mut data_cursor: usize = 0;

        while data_cursor < data.len() {
            let file = metainfo
                .files
                .iter()
                .find(|f| {
                    let file_end = f.offset.saturating_add(f.length);
                    piece_global_start >= f.offset && piece_global_start < file_end
                })
                .ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "piece offset outside torrent files",
                    )
                })?;

            let file_end = file.offset + file.length;
            let max_in_file = (file_end - piece_global_start) as usize;
            let chunk_len = (data.len() - data_cursor).min(max_in_file);

            let full_path = out_dir.join(&file.path);
            if let Some(parent) = full_path.parent() {
                fs::create_dir_all(parent).await?;
            }

            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&full_path)
                .await?;

            let local_offset = piece_global_start - file.offset;
            f.seek(std::io::SeekFrom::Start(local_offset)).await?;
            f.write_all(&data[data_cursor..data_cursor + chunk_len])
                .await?;
            f.flush().await?;

            piece_global_start += chunk_len as u64;
            data_cursor += chunk_len;
        }

        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::FileEntry;
    use bytes::Bytes;

    fn sample_metainfo(data: &[u8], piece_length: u64) -> Metainfo {
        let mut piece_hashes = Vec::new();
        for chunk in data.chunks(piece_length as usize) {
            piece_hashes.push(Sha1::digest(chunk).into());
        }
        Metainfo {
            info_hash: [7u8; 20],
            announce: None,
            announce_list: Vec::new(),
            name: "sample.bin".to_string(),
            piece_length,
            piece_hashes,
            files: vec![FileEntry {
                path: PathBuf::from("sample.bin"),
                length: data.len() as u64,
                offset: 0,
            }],
            total_length: data.len() as u64,
        }
    }

    #[test]
    fn ingests_blocks_and_verifies_piece_hash() {
        let payload = vec![0xABu8; 24 * 1024];
        let meta = sample_metainfo(&payload, 24 * 1024);
        let mut mgr = PieceManager::new(meta);
        let bf = vec![0b1000_0000];

        let reqs = mgr.next_requests_for_peer(&bf, 8);
        assert_eq!(reqs.len(), 2);

        let b0 = PieceBlock {
            index: 0,
            begin: 0,
            data: Bytes::copy_from_slice(&payload[..16 * 1024]),
        };
        assert!(mgr.ingest_block_for_write(b0).unwrap().is_none());

        let b1 = PieceBlock {
            index: 0,
            begin: 16 * 1024,
            data: Bytes::copy_from_slice(&payload[16 * 1024..]),
        };
        let written = mgr.ingest_block_for_write(b1).unwrap();
        assert!(written.is_some());
        let (idx, buf) = written.unwrap();
        assert_eq!(idx, 0);
        assert_eq!(buf, payload);
    }
}