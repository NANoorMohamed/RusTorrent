use std::collections::BTreeMap;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum BencodeError {
    #[error("unexpected end of input")]
    UnexpectedEof,
    #[error("invalid integer encoding")]
    InvalidInt,
    #[error("invalid byte string length")]
    InvalidLength,
    #[error("dictionary keys must be strictly increasing")]
    UnsortedKeys,
    #[error("trailing bytes after top-level value")]
    TrailingBytes,
    #[error("invalid syntax at byte {0}")]
    Syntax(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BValue<'a> {
    Int(i64),
    Bytes(&'a [u8]),
    List(Vec<BValue<'a>>),
    Dict(BTreeMap<&'a [u8], BValue<'a>>),
}

#[derive(Debug, Clone)]
pub struct ParsedTorrent<'a> {
    pub root: BValue<'a>,
    pub raw_info: Option<&'a [u8]>,
}

struct Parser<'a> {
    data: &'a [u8],
    pos: usize,
    raw_info: Option<&'a [u8]>,
}

impl<'a> Parser<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self {
            data,
            pos: 0,
            raw_info: None,
        }
    }

    fn peek(&self) -> Result<u8, BencodeError> {
        self.data
            .get(self.pos)
            .copied()
            .ok_or(BencodeError::UnexpectedEof)
    }

    fn next_byte(&mut self) -> Result<u8, BencodeError> {
        let b = self.peek()?;
        self.pos += 1;
        Ok(b)
    }

    fn parse_value(&mut self, capture_info_if_dict: bool) -> Result<BValue<'a>, BencodeError> {
        match self.peek()? {
            b'i' => self.parse_int().map(BValue::Int),
            b'l' => self.parse_list().map(BValue::List),
            b'd' => self.parse_dict(capture_info_if_dict).map(BValue::Dict),
            b'0'..=b'9' => self.parse_bytes().map(BValue::Bytes),
            _ => Err(BencodeError::Syntax(self.pos)),
        }
    }

    fn parse_int(&mut self) -> Result<i64, BencodeError> {
        self.next_byte()?;
        let start = self.pos;

        while self.next_byte()? != b'e' {}
        let end = self.pos - 1;

        let raw_str = std::str::from_utf8(&self.data[start..end])
            .map_err(|_| BencodeError::InvalidInt)?;

        if raw_str.is_empty() || raw_str == "-0" || raw_str.starts_with('+') {
            return Err(BencodeError::InvalidInt);
        }
        let digits = raw_str.strip_prefix('-').unwrap_or(raw_str);
        if digits.len() > 1 && digits.starts_with('0') {
            return Err(BencodeError::InvalidInt);
        }

        raw_str.parse::<i64>().map_err(|_| BencodeError::InvalidInt)
    }

    fn parse_bytes(&mut self) -> Result<&'a [u8], BencodeError> {
        let len_start = self.pos;
        while self.next_byte()? != b':' {}
        let len_end = self.pos - 1;

        let len_str = std::str::from_utf8(&self.data[len_start..len_end])
            .map_err(|_| BencodeError::InvalidLength)?;

        if len_str.is_empty() || (len_str.len() > 1 && len_str.starts_with('0')) {
            return Err(BencodeError::InvalidLength);
        }

        let len = len_str
            .parse::<usize>()
            .map_err(|_| BencodeError::InvalidLength)?;

        let data_end = self
            .pos
            .checked_add(len)
            .ok_or(BencodeError::InvalidLength)?;

        if data_end > self.data.len() {
            return Err(BencodeError::UnexpectedEof);
        }

        let slice = &self.data[self.pos..data_end];
        self.pos = data_end;
        Ok(slice)
    }

    fn parse_list(&mut self) -> Result<Vec<BValue<'a>>, BencodeError> {
        self.next_byte()?;
        let mut items = Vec::new();

        while self.peek()? != b'e' {
            items.push(self.parse_value(false)?);
        }

        self.next_byte()?;
        Ok(items)
    }

    fn parse_dict(
        &mut self,
        is_root: bool,
    ) -> Result<BTreeMap<&'a [u8], BValue<'a>>, BencodeError> {
        self.next_byte()?;
        let mut map = BTreeMap::new();
        let mut prev_key: Option<&'a [u8]> = None;

        while self.peek()? != b'e' {
            let key = self.parse_bytes()?;

            if let Some(prev) = prev_key {
                if key <= prev {
                    return Err(BencodeError::UnsortedKeys);
                }
            }
            prev_key = Some(key);

            let val_start = self.pos;
            let is_info_key = is_root && key == b"info";
            let val = self.parse_value(false)?;
            let val_end = self.pos;

            if is_info_key {
                self.raw_info = Some(&self.data[val_start..val_end]);
            }

            map.insert(key, val);
        }

        self.next_byte()?;
        Ok(map)
    }
}

pub fn parse_torrent_bencode<'a>(data: &'a [u8]) -> Result<ParsedTorrent<'a>, BencodeError> {
    let mut parser = Parser::new(data);
    let root = parser.parse_value(true)?;
    if parser.pos != data.len() {
        return Err(BencodeError::TrailingBytes);
    }
    Ok(ParsedTorrent {
        root,
        raw_info: parser.raw_info,
    })
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_int_and_rejects_leading_zero() {
        assert_eq!(
            parse_torrent_bencode(b"i42e").unwrap().root,
            BValue::Int(42)
        );
        assert!(matches!(
            parse_torrent_bencode(b"i03e"),
            Err(BencodeError::InvalidInt)
        ));
    }

    #[test]
    fn captures_raw_info_slice_for_info_hash() {
        let raw = b"d8:announce10:http://a.io4:infod4:name4:testee";
        let parsed = parse_torrent_bencode(raw).unwrap();
        assert_eq!(parsed.raw_info, Some(b"d4:name4:teste".as_slice()));
    }
}