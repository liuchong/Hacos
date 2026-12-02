use std::collections::HashMap;
use std::time::{Duration, Instant};
use thiserror::Error;

pub const PBBP2_METHOD_CONTROL: i32 = 0;
pub const PBBP2_METHOD_DATA: i32 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pbbp2Header {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pbbp2Frame {
    pub seq_id: u64,
    pub log_id: u64,
    pub service: i32,
    pub method: i32,
    pub headers: Vec<Pbbp2Header>,
    pub payload_encoding: Option<String>,
    pub payload_type: Option<String>,
    pub payload: Option<Vec<u8>>,
    pub log_id_new: Option<String>,
}

#[derive(Debug, Error)]
pub enum Pbbp2Error {
    #[error("truncated protobuf varint")]
    TruncatedVarint,
    #[error("protobuf varint overflow")]
    VarintOverflow,
    #[error("truncated protobuf length-delimited field")]
    TruncatedField,
    #[error("unsupported protobuf wire type: {0}")]
    UnsupportedWireType(u8),
}

fn encode_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(((value & 0x7f) as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn decode_varint(buf: &[u8], offset: usize) -> Result<(u64, usize), Pbbp2Error> {
    let mut result = 0u64;
    let mut shift = 0u32;
    let mut pos = offset;
    while pos < buf.len() {
        let byte = buf[pos];
        pos += 1;
        result |= u64::from(byte & 0x7f) << shift;
        if (byte & 0x80) == 0 {
            return Ok((result, pos));
        }
        shift += 7;
        if shift > 63 {
            return Err(Pbbp2Error::VarintOverflow);
        }
    }
    Err(Pbbp2Error::TruncatedVarint)
}

fn push_length_delimited(out: &mut Vec<u8>, field_number: u64, bytes: &[u8]) {
    encode_varint(out, (field_number << 3) | 2);
    encode_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn push_string(out: &mut Vec<u8>, field_number: u64, text: &str) {
    if text.is_empty() {
        return;
    }
    push_length_delimited(out, field_number, text.as_bytes());
}

fn skip_field(buf: &[u8], offset: usize, wire_type: u8) -> Result<usize, Pbbp2Error> {
    match wire_type {
        0 => Ok(decode_varint(buf, offset)?.1),
        1 => offset
            .checked_add(8)
            .filter(|&end| end <= buf.len())
            .ok_or(Pbbp2Error::TruncatedField),
        2 => {
            let (len, start) = decode_varint(buf, offset)?;
            let len_usize = usize::try_from(len).map_err(|_| Pbbp2Error::VarintOverflow)?;
            start
                .checked_add(len_usize)
                .filter(|&end| end <= buf.len())
                .ok_or(Pbbp2Error::TruncatedField)
        }
        5 => offset
            .checked_add(4)
            .filter(|&end| end <= buf.len())
            .ok_or(Pbbp2Error::TruncatedField),
        other => Err(Pbbp2Error::UnsupportedWireType(other)),
    }
}

fn decode_header(buf: &[u8]) -> Result<Pbbp2Header, Pbbp2Error> {
    let mut pos = 0usize;
    let mut key = String::new();
    let mut value = String::new();
    while pos < buf.len() {
        let (tag, next) = decode_varint(buf, pos)?;
        pos = next;
        let field_number = tag >> 3;
        let wire_type = (tag & 7) as u8;
        if wire_type == 2 && (field_number == 1 || field_number == 2) {
            let (len, start) = decode_varint(buf, pos)?;
            let len_usize = usize::try_from(len).map_err(|_| Pbbp2Error::VarintOverflow)?;
            let end = start
                .checked_add(len_usize)
                .filter(|&end| end <= buf.len())
                .ok_or(Pbbp2Error::TruncatedField)?;
            let s = String::from_utf8_lossy(&buf[start..end]).into_owned();
            pos = end;
            if field_number == 1 {
                key = s;
            } else {
                value = s;
            }
        } else {
            pos = skip_field(buf, pos, wire_type)?;
        }
    }
    Ok(Pbbp2Header { key, value })
}

pub fn encode_pbbp2_frame(frame: &Pbbp2Frame) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    // Field 1: seq_id (uint64)
    encode_varint(&mut out, 1 << 3);
    encode_varint(&mut out, frame.seq_id);
    // Field 2: log_id (uint64)
    encode_varint(&mut out, 2 << 3);
    encode_varint(&mut out, frame.log_id);
    // Field 3: service (int32)
    encode_varint(&mut out, 3 << 3);
    encode_varint(&mut out, u64::from(frame.service as u32));
    // Field 4: method (int32)
    encode_varint(&mut out, 4 << 3);
    encode_varint(&mut out, u64::from(frame.method as u32));
    // Field 5: repeated Header
    for header in &frame.headers {
        let mut inner = Vec::new();
        push_string(&mut inner, 1, &header.key);
        push_string(&mut inner, 2, &header.value);
        push_length_delimited(&mut out, 5, &inner);
    }
    if let Some(enc) = &frame.payload_encoding {
        push_string(&mut out, 6, enc);
    }
    if let Some(pt) = &frame.payload_type {
        push_string(&mut out, 7, pt);
    }
    if let Some(payload) = &frame.payload
        && !payload.is_empty() {
            push_length_delimited(&mut out, 8, payload);
        }
    if let Some(log_id_new) = &frame.log_id_new {
        push_string(&mut out, 9, log_id_new);
    }
    out
}

pub fn decode_pbbp2_frame(buf: &[u8]) -> Result<Pbbp2Frame, Pbbp2Error> {
    let mut frame = Pbbp2Frame {
        seq_id: 0,
        log_id: 0,
        service: 0,
        method: 0,
        headers: Vec::new(),
        payload_encoding: None,
        payload_type: None,
        payload: None,
        log_id_new: None,
    };
    let mut pos = 0usize;
    while pos < buf.len() {
        let (tag, next) = decode_varint(buf, pos)?;
        pos = next;
        let field_number = tag >> 3;
        let wire_type = (tag & 7) as u8;
        if wire_type == 0 {
            let (val, val_next) = decode_varint(buf, pos)?;
            pos = val_next;
            match field_number {
                1 => frame.seq_id = val,
                2 => frame.log_id = val,
                3 => frame.service = (val as u32) as i32,
                4 => frame.method = (val as u32) as i32,
                _ => {}
            }
            continue;
        }
        if wire_type == 2 {
            let (len, start) = decode_varint(buf, pos)?;
            let len_usize = usize::try_from(len).map_err(|_| Pbbp2Error::VarintOverflow)?;
            let end = start
                .checked_add(len_usize)
                .filter(|&end| end <= buf.len())
                .ok_or(Pbbp2Error::TruncatedField)?;
            let slice = &buf[start..end];
            pos = end;
            match field_number {
                5 => frame.headers.push(decode_header(slice)?),
                6 => frame.payload_encoding = Some(String::from_utf8_lossy(slice).into_owned()),
                7 => frame.payload_type = Some(String::from_utf8_lossy(slice).into_owned()),
                8 => frame.payload = Some(slice.to_vec()),
                9 => frame.log_id_new = Some(String::from_utf8_lossy(slice).into_owned()),
                _ => {}
            }
            continue;
        }
        pos = skip_field(buf, pos, wire_type)?;
    }
    Ok(frame)
}

#[derive(Debug)]
struct ChunkBucket {
    parts: Vec<Option<Vec<u8>>>,
    created_at: Instant,
}

#[derive(Debug, Default)]
pub struct ChunkAssembler {
    buckets: HashMap<String, ChunkBucket>,
    ttl: Duration,
}

impl ChunkAssembler {
    pub fn new(ttl: Duration) -> Self {
        Self {
            buckets: HashMap::new(),
            ttl,
        }
    }

    pub fn push(
        &mut self,
        message_id: &str,
        total: usize,
        seq: usize,
        chunk: Vec<u8>,
    ) -> Option<Vec<u8>> {
        self.evict_expired();
        if total <= 1 {
            return Some(chunk);
        }
        if message_id.is_empty() || seq >= total || total > 256 {
            return None;
        }
        let bucket = self
            .buckets
            .entry(message_id.to_string())
            .or_insert_with(|| ChunkBucket {
                parts: vec![None; total],
                created_at: Instant::now(),
            });
        if bucket.parts.len() != total {
            return None;
        }
        bucket.parts[seq] = Some(chunk);
        if bucket.parts.iter().any(Option::is_none) {
            return None;
        }
        let completed = self.buckets.remove(message_id)?;
        let total_len: usize = completed
            .parts
            .iter()
            .filter_map(|part| part.as_ref().map(Vec::len))
            .sum();
        let mut combined = Vec::with_capacity(total_len);
        for part in completed.parts.into_iter().flatten() {
            combined.extend_from_slice(&part);
        }
        Some(combined)
    }

    fn evict_expired(&mut self) {
        let now = Instant::now();
        self.buckets
            .retain(|_, bucket| now.saturating_duration_since(bucket.created_at) < self.ttl);
    }
}
