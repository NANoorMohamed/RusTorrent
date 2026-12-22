use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::net::SocketAddr;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub const PROTOCOL_STR: &[u8; 19] = b"BitTorrent protocol";
pub const HANDSHAKE_LEN: usize = 68;
pub const MAX_MESSAGE_LEN: usize = 1 << 20;
pub const BLOCK_SIZE: u32 = 16 * 1024;

#[derive(Debug, Error)]
pub enum PeerError {
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid handshake protocol header")]
    InvalidProtocol,
    #[error("info_hash mismatch from peer")]
    InfoHashMismatch,
    #[error("frame length {0} exceeds maximum allowed")]
    FrameTooLarge(usize),
    #[error("truncated frame payload")]
    TruncatedPayload,
    #[error("unknown peer message id: {0}")]
    UnknownMessageId(u8),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Handshake {
    pub reserved: [u8; 8],
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
}

impl Handshake {
    pub fn new(info_hash: [u8; 20], peer_id: [u8; 20]) -> Self {
        Self {
            reserved: [0u8; 8],
            info_hash,
            peer_id,
        }
    }

    pub fn to_bytes(&self) -> [u8; HANDSHAKE_LEN] {
        let mut buf = [0u8; HANDSHAKE_LEN];
        buf[0] = 19;
        buf[1..20].copy_from_slice(PROTOCOL_STR);
        buf[20..28].copy_from_slice(&self.reserved);
        buf[28..48].copy_from_slice(&self.info_hash);
        buf[48..68].copy_from_slice(&self.peer_id);
        buf
    }

    pub fn from_bytes(buf: &[u8; HANDSHAKE_LEN]) -> Result<Self, PeerError> {
        if buf[0] != 19 || &buf[1..20] != PROTOCOL_STR {
            return Err(PeerError::InvalidProtocol);
        }

        let mut reserved = [0u8; 8];
        reserved.copy_from_slice(&buf[20..28]);

        let mut info_hash = [0u8; 20];
        info_hash.copy_from_slice(&buf[28..48]);

        let mut peer_id = [0u8; 20];
        peer_id.copy_from_slice(&buf[48..68]);

        Ok(Self {
            reserved,
            info_hash,
            peer_id,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockRequest {
    pub index: u32,
    pub begin: u32,
    pub length: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceBlock {
    pub index: u32,
    pub begin: u32,
    pub data: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerMessage {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Bytes),
    Request(BlockRequest),
    Piece(PieceBlock),
    Cancel(BlockRequest),
}

impl PeerMessage {
    pub fn encode(&self) -> BytesMut {
        let mut out = BytesMut::new();
        match self {
            PeerMessage::KeepAlive => out.put_u32(0),
            PeerMessage::Choke => {
                out.put_u32(1);
                out.put_u8(0);
            }
            PeerMessage::Unchoke => {
                out.put_u32(1);
                out.put_u8(1);
            }
            PeerMessage::Interested => {
                out.put_u32(1);
                out.put_u8(2);
            }
            PeerMessage::NotInterested => {
                out.put_u32(1);
                out.put_u8(3);
            }
            PeerMessage::Have(piece_index) => {
                out.put_u32(5);
                out.put_u8(4);
                out.put_u32(*piece_index);
            }
            PeerMessage::Bitfield(bits) => {
                let len = (1 + bits.len()) as u32;
                out.put_u32(len);
                out.put_u8(5);
                out.put_slice(bits);
            }
            PeerMessage::Request(req) => {
                out.put_u32(13);
                out.put_u8(6);
                out.put_u32(req.index);
                out.put_u32(req.begin);
                out.put_u32(req.length);
            }
            PeerMessage::Piece(block) => {
                let len = (9 + block.data.len()) as u32;
                out.put_u32(len);
                out.put_u8(7);
                out.put_u32(block.index);
                out.put_u32(block.begin);
                out.put_slice(&block.data);
            }
            PeerMessage::Cancel(req) => {
                out.put_u32(13);
                out.put_u8(8);
                out.put_u32(req.index);
                out.put_u32(req.begin);
                out.put_u32(req.length);
            }
        }
        out
    }

    pub fn decode_frame(msg_id: u8, mut payload: Bytes) -> Result<Self, PeerError> {
        match msg_id {
            0 => Ok(PeerMessage::Choke),
            1 => Ok(PeerMessage::Unchoke),
            2 => Ok(PeerMessage::Interested),
            3 => Ok(PeerMessage::NotInterested),
            4 => {
                if payload.remaining() != 4 {
                    return Err(PeerError::TruncatedPayload);
                }
                Ok(PeerMessage::Have(payload.get_u32()))
            }
            5 => Ok(PeerMessage::Bitfield(payload)),
            6 => {
                if payload.remaining() != 12 {
                    return Err(PeerError::TruncatedPayload);
                }
                Ok(PeerMessage::Request(BlockRequest {
                    index: payload.get_u32(),
                    begin: payload.get_u32(),
                    length: payload.get_u32(),
                }))
            }
            7 => {
                if payload.remaining() < 8 {
                    return Err(PeerError::TruncatedPayload);
                }
                let index = payload.get_u32();
                let begin = payload.get_u32();
                Ok(PeerMessage::Piece(PieceBlock {
                    index,
                    begin,
                    data: payload,
                }))
            }
            8 => {
                if payload.remaining() != 12 {
                    return Err(PeerError::TruncatedPayload);
                }
                Ok(PeerMessage::Cancel(BlockRequest {
                    index: payload.get_u32(),
                    begin: payload.get_u32(),
                    length: payload.get_u32(),
                }))
            }
            other => Err(PeerError::UnknownMessageId(other)),
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct PeerState {
    #[allow(dead_code)]
    pub am_choking: bool,
    pub am_interested: bool,
    pub peer_choking: bool,
    #[allow(dead_code)]
    pub peer_interested: bool,
}

pub struct PeerConnection {
    pub addr: SocketAddr,
    pub stream: TcpStream,
    pub peer_id: [u8; 20],
    pub state: PeerState,
}

impl PeerConnection {
    pub async fn connect_and_handshake(
        addr: SocketAddr,
        info_hash: [u8; 20],
        local_peer_id: [u8; 20],
        timeout: Duration,
    ) -> Result<Self, PeerError> {
        let mut stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timeout"))??;

        let our_hs = Handshake::new(info_hash, local_peer_id).to_bytes();

        let remote_peer_id = tokio::time::timeout(timeout, async {
            stream.write_all(&our_hs).await?;
            stream.flush().await?;

            let mut their_hs_buf = [0u8; HANDSHAKE_LEN];
            stream.read_exact(&mut their_hs_buf).await?;
            let their_hs = Handshake::from_bytes(&their_hs_buf)?;

            if their_hs.info_hash != info_hash {
                return Err(PeerError::InfoHashMismatch);
            }

            Ok::<[u8; 20], PeerError>(their_hs.peer_id)
        })
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "handshake timeout"))??;

        Ok(Self {
            addr,
            stream,
            peer_id: remote_peer_id,
            state: PeerState {
                am_choking: true,
                am_interested: false,
                peer_choking: true,
                peer_interested: false,
            },
        })
    }

    pub async fn send_message(&mut self, msg: &PeerMessage) -> Result<(), PeerError> {
        let frame = msg.encode();
        self.stream.write_all(&frame).await?;
        self.stream.flush().await?;
        Ok(())
    }

    pub async fn read_message(&mut self) -> Result<PeerMessage, PeerError> {
        let len = self.stream.read_u32().await? as usize;

        if len == 0 {
            return Ok(PeerMessage::KeepAlive);
        }

        if len > MAX_MESSAGE_LEN {
            return Err(PeerError::FrameTooLarge(len));
        }

        let mut buf = vec![0u8; len];
        self.stream.read_exact(&mut buf).await?;

        let mut bytes = Bytes::from(buf);
        let msg_id = bytes.get_u8();
        PeerMessage::decode_frame(msg_id, bytes)
    }

    pub fn apply_state_from_message(&mut self, msg: &PeerMessage) {
        match msg {
            PeerMessage::Choke => self.state.peer_choking = true,
            PeerMessage::Unchoke => self.state.peer_choking = false,
            PeerMessage::Interested => self.state.peer_interested = true,
            PeerMessage::NotInterested => self.state.peer_interested = false,
            _ => {}
        }
    }
}