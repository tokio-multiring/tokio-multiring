//! Per-worker io_uring rings for a multi-threaded tokio runtime, driven in
//! one of two ways.
//!
//! With [`MultiRing::install`] the rings are the runtime's I/O driver, and
//! tokio's own is not used. A worker with nothing to run sleeps in its ring,
//! the sockets and other I/O resources of tokio are watched by the rings,
//! and the operations of a [`MultiRing`] go straight onto the ring of the
//! worker that starts them. Timers stay with tokio.
//!
//! With [`MultiRing::sidecar`] the rings run beside tokio's own I/O driver,
//! which keeps doing all it does on any runtime. Only the operations of the
//! [`MultiRing`] use io_uring. A worker-local task on each worker submits
//! what the worker's tasks have queued, and takes the ring's completions in
//! when tokio's driver finds the ring readable.
//!
//! The operations are the same in both.
//!
//! A [`Plan`] pins every thread of the runtime to a CPU as it starts. With
//! [`Config::disk`], each worker also gets a polled ring for `O_DIRECT` file
//! I/O, driven by a kernel thread that it shares with the other workers of
//! its domain in the plan.
//!
//! Operation futures are `Send`. A future submits to the ring of the worker
//! that first polls it, and may then be polled, completed or dropped on any
//! thread. Buffers and file descriptors are moved into the operation and
//! handed back with the result, so the kernel never holds a pointer into
//! memory the caller can free.
//!
//! ```
//! # fn main() -> std::io::Result<()> {
//! let mut builder = tokio::runtime::Builder::new_multi_thread();
//! let multiring = tokio_multiring::MultiRing::install(&mut builder, Default::default());
//! let runtime = builder.build()?;
//! runtime.block_on(async { tokio::spawn(async move { multiring.nop().await }).await? })
//! # }
//! ```
//!
//! As a sidecar:
//!
//! ```
//! # fn main() -> std::io::Result<()> {
//! let runtime = tokio::runtime::Builder::new_multi_thread()
//!     .enable_all()
//!     .build()?;
//! runtime.block_on(async {
//!     let multiring = tokio_multiring::MultiRing::sidecar(Default::default()).await?;
//!     tokio::spawn(async move { multiring.nop().await }).await?
//! })
//! # }
//! ```
//!
//! Requires the `io-reactor-wl` tokio fork (`tokio-multiring/tokio`) and
//! `--cfg tokio_unstable`. The sidecar uses only that fork's worker-local
//! tasks, not its reactor seam.

#[cfg(feature = "axum-ureq")]
mod axum_transport;
mod buffers;
mod landing;
mod multiring;
mod net;
mod op;
mod ops;
mod plan;

#[cfg(feature = "axum-ureq")]
pub use axum_transport::MultiRingTransport;
pub use buffers::{BufferPool, FixedBuf};
pub use multiring::{Config, DiskConfig, MultiRing};
pub use net::{TcpListener, TcpStream};
pub use ops::{FileStat, Reclaim, Reclaimed, Release, Segment};
pub use plan::{Domain, Hyperthreads, Plan};
