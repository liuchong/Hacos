use std::{
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

use tokio::{
    io::{AsyncRead, ReadBuf},
    process::Child,
};

pub struct BoundedReader<T> {
    inner: T,
    bytes: usize,
    limit: usize,
    overflowed: Arc<AtomicBool>,
}

impl<T> BoundedReader<T> {
    pub fn new(inner: T, limit: usize, overflowed: Arc<AtomicBool>) -> Self {
        Self {
            inner,
            bytes: 0,
            limit,
            overflowed,
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for BoundedReader<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut scratch = [0; 4096];
        let capacity = out.remaining().min(scratch.len());
        let mut next = ReadBuf::new(&mut scratch[..capacity]);
        match Pin::new(&mut self.inner).poll_read(cx, &mut next) {
            Poll::Ready(Ok(())) => {
                for byte in next.filled() {
                    self.bytes = if *byte == b'\n' {
                        0
                    } else {
                        self.bytes.saturating_add(1)
                    };
                    if self.bytes > self.limit {
                        self.overflowed.store(true, Ordering::Release);
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "MCP stdio frame exceeded its limit",
                        )));
                    }
                }
                out.put_slice(next.filled());
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

pub struct ChildGuard {
    child: Child,
    #[cfg(unix)]
    group: Option<nix::unistd::Pid>,
}

impl ChildGuard {
    pub fn new(child: Child) -> Self {
        #[cfg(unix)]
        let group = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .map(nix::unistd::Pid::from_raw);
        Self {
            child,
            #[cfg(unix)]
            group,
        }
    }

    pub async fn terminate(mut self) {
        self.kill();
        let _ = self.child.wait().await;
    }

    fn kill(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.group.take() {
            let _ = nix::sys::signal::killpg(pid, nix::sys::signal::Signal::SIGKILL);
        }
        let _ = self.child.start_kill();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.kill();
    }
}
