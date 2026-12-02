//! Bounded scrollback ring buffer for PTY and pipe output replay.

use std::collections::VecDeque;

/// Default scrollback retention per PTY session (2 MiB).
pub const DEFAULT_RING_CAPACITY: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct RingSnapshot {
    pub data: Vec<u8>,
    pub head: u64,
    pub tail: u64,
}

#[derive(Debug)]
pub struct RingBuffer {
    cap: usize,
    buf: VecDeque<u8>,
    head: u64,
    tail: u64,
}

impl RingBuffer {
    pub fn new(cap: usize) -> Self {
        let bounded = cap.max(1024);
        Self {
            cap: bounded,
            buf: VecDeque::with_capacity(bounded.min(64 * 1024)),
            head: 0,
            tail: 0,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        if bytes.len() >= self.cap {
            self.buf.clear();
            let start = bytes.len() - self.cap;
            self.buf.extend(&bytes[start..]);
            self.tail += bytes.len() as u64;
            self.head = self.tail - self.cap as u64;
            return;
        }
        let overflow = (self.buf.len() + bytes.len()).saturating_sub(self.cap);
        for _ in 0..overflow {
            let _ = self.buf.pop_front();
        }
        self.head += overflow as u64;
        self.buf.extend(bytes);
        self.tail += bytes.len() as u64;
    }

    pub fn head(&self) -> u64 {
        self.head
    }

    pub fn tail(&self) -> u64 {
        self.tail
    }

    pub fn snapshot(&self, since_offset: Option<u64>) -> RingSnapshot {
        let start_abs = since_offset.unwrap_or(self.head).clamp(self.head, self.tail);
        let skip = (start_abs - self.head) as usize;
        let data: Vec<u8> = self.buf.iter().skip(skip).copied().collect();
        RingSnapshot {
            data,
            head: start_abs,
            tail: self.tail,
        }
    }

    pub fn snapshot_utf8(&self, since_offset: Option<u64>) -> (String, u64, u64) {
        let snap = self.snapshot(since_offset);
        (
            String::from_utf8_lossy(&snap.data).into_owned(),
            snap.head,
            snap.tail,
        )
    }
}
