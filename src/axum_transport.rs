//! [`axum_ureq::Transport`] over a [`MultiRing`], for serving axum Routers
//! with registered buffers and zero-copy sends.

use std::future::Future;
use std::io;
use std::net::{Shutdown, SocketAddr};
use std::os::fd::OwnedFd;
use std::sync::Arc;

use axum_ureq::{IoBuf, Transport};
use bytes::Bytes;

use crate::{BufferPool, FixedBuf, MultiRing, Reclaim, Release, Segment};

/// Serves `axum-ureq` connections on a runtime driven by a [`MultiRing`].
#[derive(Clone)]
pub struct MultiRingTransport {
    multiring: MultiRing,
    worker_local_connections: bool,
}

impl MultiRingTransport {
    /// Runs an accept loop on every worker. With `worker_local_connections`,
    /// each connection stays on the worker it is spawned on, and so on that
    /// worker's ring; otherwise connections are ordinary work-stealing tasks.
    pub fn new(multiring: MultiRing, worker_local_connections: bool) -> Self {
        Self {
            multiring,
            worker_local_connections,
        }
    }
}

impl IoBuf for FixedBuf {
    fn capacity(&self) -> usize {
        FixedBuf::capacity(self)
    }

    fn spare_capacity_mut(&mut self) -> &mut [u8] {
        FixedBuf::spare_capacity_mut(self)
    }

    fn grow(&mut self, count: usize) {
        FixedBuf::grow(self, count);
    }

    fn truncate(&mut self, len: usize) {
        FixedBuf::truncate(self, len);
    }

    fn clear(&mut self) {
        FixedBuf::clear(self);
    }

    fn extend_from_slice(&mut self, bytes: &[u8]) -> usize {
        FixedBuf::extend_from_slice(self, bytes)
    }
}

impl From<axum_ureq::Segment> for Segment {
    fn from(segment: axum_ureq::Segment) -> Self {
        Self {
            buf: segment.buf,
            start: segment.start,
            len: segment.len,
        }
    }
}

impl From<Segment> for axum_ureq::Segment {
    fn from(segment: Segment) -> Self {
        Self {
            buf: segment.buf,
            start: segment.start,
            len: segment.len,
        }
    }
}

impl Transport for MultiRingTransport {
    type Listener = OwnedFd;
    type Stream = OwnedFd;
    type Buf = FixedBuf;
    type Segment = Segment;
    type HeadPool = BufferPool;
    type Reclaim = Reclaim;
    type Release = Release;

    const ZERO_COPY: bool = true;

    /// Puts `listener` into blocking mode, as `io_uring` accept requires.
    fn listener(&self, listener: std::net::TcpListener) -> io::Result<OwnedFd> {
        listener.set_nonblocking(false)?;
        Ok(listener.into())
    }

    /// Runs an accept loop on every worker of the current multi-threaded
    /// runtime, each on its worker's ring.
    fn spawn_acceptors<F, Fut>(&self, mut accept_loop: F)
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        tokio::task::run_on_each_worker(|_| {
            let accept_loop = accept_loop();
            move || {
                tokio::task::spawn_worker_local(accept_loop);
            }
        });
    }

    fn spawn_connection<Fut>(&self, connection: Fut)
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        if self.worker_local_connections {
            tokio::task::run_on_any_worker(move || {
                tokio::task::spawn_worker_local(connection);
            });
        } else {
            tokio::spawn(connection);
        }
    }

    async fn accept(&self, listener: &Arc<OwnedFd>) -> io::Result<(OwnedFd, SocketAddr)> {
        let socket = std::net::TcpStream::from(self.multiring.accept(listener.clone()).await?);
        if let Err(error) = socket.set_nodelay(true) {
            log::debug!("could not disable Nagle's algorithm: {error}");
        }
        let peer = socket.peer_addr()?;
        Ok((socket.into(), peer))
    }

    /// `buf_size` must be a multiple of 4096.
    fn head_pool(&self, buf_size: usize, count: usize) -> io::Result<BufferPool> {
        BufferPool::new(buf_size, count)
    }

    async fn acquire_head_buffers(&self, pool: &BufferPool) -> (FixedBuf, FixedBuf) {
        let mut heads = pool.acquire_many(2).await;
        let output = heads.pop().expect("acquired two buffers");
        let input = heads.pop().expect("acquired two buffers");
        (input, output)
    }

    fn recv(
        &self,
        stream: &Arc<OwnedFd>,
        buf: FixedBuf,
    ) -> impl Future<Output = (io::Result<usize>, FixedBuf)> + Send {
        self.multiring.recv(stream.clone(), buf, usize::MAX)
    }

    fn recv_vectored(
        &self,
        stream: &Arc<OwnedFd>,
        bufs: Vec<FixedBuf>,
        segments: &[Segment],
    ) -> impl Future<Output = (io::Result<usize>, Vec<FixedBuf>)> + Send {
        self.multiring.recv_vectored(stream.clone(), bufs, segments)
    }

    fn send(
        &self,
        stream: &Arc<OwnedFd>,
        buf: FixedBuf,
        start: usize,
    ) -> impl Future<Output = (io::Result<usize>, FixedBuf)> + Send {
        self.multiring.send(stream.clone(), buf, start)
    }

    fn send_vectored(
        &self,
        stream: &Arc<OwnedFd>,
        bufs: Vec<FixedBuf>,
        segments: &[Segment],
    ) -> impl Future<Output = (io::Result<usize>, Vec<FixedBuf>)> + Send {
        self.multiring.send_vectored(stream.clone(), bufs, segments)
    }

    fn send_zc_vectored(
        &self,
        stream: &Arc<OwnedFd>,
        bufs: Vec<FixedBuf>,
        segments: &[Segment],
    ) -> impl Future<Output = (io::Result<usize>, Reclaim)> + Send {
        self.multiring
            .send_zc_vectored(stream.clone(), bufs, segments)
    }

    fn send_bytes(
        &self,
        stream: &Arc<OwnedFd>,
        bytes: Bytes,
    ) -> impl Future<Output = io::Result<usize>> + Send {
        self.multiring.send_bytes(stream.clone(), bytes)
    }

    fn send_bytes_zc(
        &self,
        stream: &Arc<OwnedFd>,
        bytes: Bytes,
    ) -> impl Future<Output = (io::Result<usize>, Release)> + Send {
        self.multiring.send_bytes_zc(stream.clone(), bytes)
    }

    fn shutdown(
        &self,
        stream: &Arc<OwnedFd>,
        how: Shutdown,
    ) -> impl Future<Output = io::Result<()>> + Send {
        self.multiring.shutdown(stream.clone(), how)
    }
}
