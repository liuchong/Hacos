//! Pure-Rust persistent PTY & pipe daemon library for Hacos.

pub mod buffer;
pub mod service;
pub mod uds;

pub use buffer::{DEFAULT_RING_CAPACITY, RingBuffer, RingSnapshot};
pub use service::{
    ProcessLifecycle, ProcessMode, PtyError, PtyManager, PtyOutputChunk, PtySessionSummary,
    PtySnapshot, PtySpawnSpec,
};
pub use uds::{PtyRpcRequest, PtyRpcResponse, PtyUdsHandle, serve_unix};
