use crate::bencode::{parse_torrent_bencode, BValue};
use sha1::{Digest, Sha1};
use std::collections::BTreeMap;
use std::path::PathBuf;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MetainfoError {
    #[error("bencode error: {0}")]
    Bencode(#[from] crate::bencode::BencodeError),
    #[error("top-level bencode value must be a dictionary")]
    RootNotDict,
    #[error("missing or invalid info dictionary")]
    MissingInfo,
    #[error("missing required field: {0}")]
    MissingField(&'static str),
    #[error("invalid field type or value: {0}")]
    InvalidField(&'static str),
    #[error("invalid pieces hash length: {0}")]
    InvalidPiecesLength(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    pub path: PathBuf,
    pub length: u64,
    pub offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Metainfo {
    pub info_hash: [u8; 20],
    pub announce: Option<String>,
    pub announce_list: Vec<String>,
    pub name: String,
    pub piece_length: u64,
    pub piece_hashes: Vec<[u8; 20]>,
    pub files: Vec<FileEntry>,
    pub total_length: u64,
}

impl Metainfo {
    pub fn from_bytes(data: &[u8]) -> Result<Self, MetainfoError> {
        let parsed = parse_torrent_bencode(data)?;

        let raw_info = parsed.raw_info.ok_or(MetainfoError::MissingInfo)?;
        let info_hash: [u8; 20] = Sha1::digest(raw_info).into();

        let root_dict = match &parsed.root {
            BValue::Dict(d) => d,
            _ => return Err(MetainfoError::RootNotDict),
        };

        let announce = get_opt_bytes(root_dict, b"announce")?
            .map(|b| {
                std::str::from_utf8(b)
                    .map(|s| s.to_string())
                    .map_err(|_| MetainfoError::InvalidField("announce"))
            })
            .transpose()?;

        let mut announce_list = Vec::new();
        if let Some(BValue::List(tiers)) = root_dict.get(b"announce-list".as_slice()) {
            for tier in tiers {
                if let BValue::List(urls) = tier {
                    for url_val in urls {
                        if let BValue::Bytes(url_bytes) = url_val {
                            if let Ok(s) = std::str::from_utf8(url_bytes) {
                                if !announce_list.iter().any(|existing| existing == s) {
                                    announce_list.push(s.to_string());
                                }
                            }
                        }
                    }
                }
            }
        }
        if let Some(ref primary) = announce {
            if !announce_list.iter().any(|u| u == primary) {
                announce_list.insert(0, primary.clone());
            }
        }

        let info_dict = match root_dict.get(b"info".as_slice()) {
            Some(BValue::Dict(d)) => d,
            _ => return Err(MetainfoError::MissingInfo),
        };

        let name_bytes = get_bytes(info_dict, b"name")?;
        let name = std::str::from_utf8(name_bytes)
            .map_err(|_| MetainfoError::InvalidField("info.name"))?
            .to_string();

        let piece_length_i64 = get_int(info_dict, b"piece length")?;
        if piece_length_i64 <= 0 {
            return Err(MetainfoError::InvalidField("info.piece length"));
        }
        let piece_length = piece_length_i64 as u64;

        let pieces_bytes = get_bytes(info_dict, b"pieces")?;
        if pieces_bytes.len() % 20 != 0 {
            return Err(MetainfoError::InvalidPiecesLength(pieces_bytes.len()));
        }

        let piece_hashes: Vec<[u8; 20]> = pieces_bytes
            .chunks_exact(20)
            .map(|chunk| {
                let mut arr = [0u8; 20];
                arr.copy_from_slice(chunk);
                arr
            })
            .collect();

        let (files, total_length) = parse_files(info_dict, &name)?;

        Ok(Self {
            info_hash,
            announce,
            announce_list,
            name,
            piece_length,
            piece_hashes,
            files,
            total_length,
        })
    }

    pub fn piece_size(&self, index: usize) -> Option<u64> {
        if index >= self.piece_hashes.len() {
            return None;
        }
        let start = (index as u64).saturating_mul(self.piece_length);
        let remaining = self.total_length.saturating_sub(start);
        Some(remaining.min(self.piece_length))
    }
}

fn parse_files(
    info_dict: &BTreeMap<&[u8], BValue<'_>>,
    root_name: &str,
) -> Result<(Vec<FileEntry>, u64), MetainfoError> {
    let mut files = Vec::new();
    let mut running_offset: u64 = 0;

    if let Some(BValue::List(file_list)) = info_dict.get(b"files".as_slice()) {
        let root_path = PathBuf::from(root_name);
        for entry_val in file_list {
            let entry_dict = match entry_val {
                BValue::Dict(d) => d,
                _ => return Err(MetainfoError::InvalidField("info.files entry")),
            };

            let len_i64 = get_int(entry_dict, b"length")?;
            if len_i64 < 0 {
                return Err(MetainfoError::InvalidField("file length"));
            }
            let length = len_i64 as u64;

            let path_list = match entry_dict.get(b"path".as_slice()) {
                Some(BValue::List(p)) if !p.is_empty() => p,
                _ => return Err(MetainfoError::InvalidField("file path")),
            };

            let mut rel_path = root_path.clone();
            for seg_val in path_list {
                let seg_bytes = match seg_val {
                    BValue::Bytes(b) => b,
                    _ => return Err(MetainfoError::InvalidField("path segment")),
                };
                let seg_str = std::str::from_utf8(seg_bytes)
                    .map_err(|_| MetainfoError::InvalidField("path segment utf8"))?;
                if seg_str == ".." {
                    return Err(MetainfoError::InvalidField("path traversal"));
                }
                rel_path.push(seg_str);
            }

            files.push(FileEntry {
                path: rel_path,
                length,
                offset: running_offset,
            });
            running_offset = running_offset
                .checked_add(length)
                .ok_or(MetainfoError::InvalidField("total length overflow"))?;
        }

        Ok((files, running_offset))
    } else {
        let len_i64 = get_int(info_dict, b"length")?;
        if len_i64 < 0 {
            return Err(MetainfoError::InvalidField("info.length"));
        }
        let length = len_i64 as u64;
        files.push(FileEntry {
            path: PathBuf::from(root_name),
            length,
            offset: 0,
        });
        Ok((files, length))
    }
}

fn get_bytes<'a>(
    dict: &BTreeMap<&'a [u8], BValue<'a>>,
    key: &'static [u8],
) -> Result<&'a [u8], MetainfoError> {
    match dict.get(key) {
        Some(BValue::Bytes(b)) => Ok(b),
        Some(_) => Err(MetainfoError::InvalidField(
            std::str::from_utf8(key).unwrap_or("field"),
        )),
        None => Err(MetainfoError::MissingField(
            std::str::from_utf8(key).unwrap_or("field"),
        )),
    }
}

fn get_opt_bytes<'a>(
    dict: &BTreeMap<&'a [u8], BValue<'a>>,
    key: &[u8],
) -> Result<Option<&'a [u8]>, MetainfoError> {
    match dict.get(key) {
        None => Ok(None),
        Some(BValue::Bytes(b)) => Ok(Some(b)),
        Some(_) => Err(MetainfoError::InvalidField("optional bytes field")),
    }
}

fn get_int<'a>(
    dict: &BTreeMap<&'a [u8], BValue<'a>>,
    key: &'static [u8],
) -> Result<i64, MetainfoError> {
    match dict.get(key) {
        Some(BValue::Int(i)) => Ok(*i),
        Some(_) => Err(MetainfoError::InvalidField(
            std::str::from_utf8(key).unwrap_or("int field"),
        )),
        None => Err(MetainfoError::MissingField(
            std::str::from_utf8(key).unwrap_or("int field"),
        )),
    }
}