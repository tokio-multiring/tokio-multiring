//! Sidecar mode: the rings run beside tokio's own I/O driver. Workers sleep
//! in that driver as on any runtime. Each has a worker-local task that
//! drives its ring: the task is woken when the worker's tasks have queued
//! operations and when tokio's driver finds completions on the ring.
//!
//! Tokio runs a worker's worker-local tasks when the worker has run out of
//! other work, and every so many tasks while it has not. So a batch of
//! operations is submitted once the tasks that queued it have had their go,
//! and a worker that stays busy still gets to its ring.

use std::future::Future;
use std::os::fd::RawFd;
use std::pin::pin;
use std::task::Poll;

use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::mpsc;

use super::*;

/// What a worker has, besides its rings, when a task of its own drives them.
#[derive(Default)]
pub(super) struct Seat {
    /// Whether the driver task has been woken since it last began a turn.
    notified: Cell<bool>,
    /// Set to have the driver task end.
    stopped: Cell<bool>,
}

impl Seat {
    /// Wakes the driver task, which takes a turn when it runs. A task that
    /// queues something on the ring calls this, once per batch as it turns
    /// out: nothing else gets it to the kernel.
    pub(super) fn notify(&self, shared: &Shared) {
        if self.notified.replace(true) {
            return;
        }
        if let Wakeup::Driver(driver) = &shared.wakeup {
            driver.notify_one();
        }
    }
}

impl MultiRing {
    /// Gives every worker of the current runtime a ring that runs beside
    /// tokio's own I/O driver, and returns the handle that operations are
    /// started on.
    ///
    /// Nothing in the runtime is replaced: its sockets, timers and
    /// everything else built on its driver work as they always do, and
    /// io_uring is used only for the operations started on the handle. On
    /// each worker, a worker-local task submits what the worker's tasks have
    /// queued and takes completions in, woken for the latter by tokio's
    /// driver through the ring's descriptor.
    ///
    /// The runtime has to be a multi-threaded one with its I/O driver
    /// enabled. Its workers keep a task of the multiring's for as long as
    /// they run, so [`block_in_place`](tokio::task::block_in_place) panics
    /// on them. A runtime has one set of rings: a second call fails with
    /// [`io::ErrorKind::AlreadyExists`], as does a call on a runtime that
    /// [`MultiRing::install`] was used on.
    ///
    /// Runtime shutdown is as described for [`MultiRing::install`]. The
    /// rings last until the runtime's worker threads exit.
    ///
    /// # Panics
    ///
    /// Panics if called from outside a runtime, or on a runtime whose I/O
    /// driver is not enabled.
    pub async fn sidecar(config: Config) -> io::Result<MultiRing> {
        let handle = Handle::current();
        if handle.runtime_flavor() != RuntimeFlavor::MultiThread {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a multiring needs a multi-threaded runtime",
            ));
        }
        let workers = handle.metrics().num_workers();
        let inner = Inner::new(config);
        inner.start(workers, Some(handle.id()), || {
            Ok(Wakeup::Driver(Notify::new()))
        })?;
        {
            // A runtime without an I/O driver is found out here, in the
            // caller, where tokio's panic says what is missing.
            let rings = inner.workers()[0].rings.lock();
            let rings = rings.unwrap_or_else(PoisonError::into_inner);
            let ring = &rings.as_ref().expect("no worker has joined yet").ring;
            // SAFETY: the ring stays where it is while `rings` is locked.
            drop(unsafe { watch(ring) }?);
        }

        // Roll back any workers that joined if startup fails OR if this future
        // is cancelled while waiting for every worker to reply.
        struct Rollback<'a> {
            handle: &'a Handle,
            multiring: Arc<Inner>,
            armed: bool,
        }
        impl Drop for Rollback<'_> {
            fn drop(&mut self) {
                if !self.armed {
                    return;
                }
                if let Some(disk) = &self.multiring.disk {
                    disk.plan.release_disk_claim();
                }
                let multiring = self.multiring.clone();
                self.handle.run_on_each_worker(move |_| {
                    let multiring = multiring.clone();
                    move || Worker::leave(&multiring)
                });
            }
        }
        let mut rollback = Rollback {
            handle: &handle,
            multiring: inner.clone(),
            armed: true,
        };

        let (joined, mut results) = mpsc::unbounded_channel();
        let multiring = inner.clone();
        handle.run_on_each_worker(move |index| {
            let (multiring, joined) = (multiring.clone(), joined.clone());
            move || drop(joined.send(Worker::join(multiring, index)))
        });

        let mut result = Ok(());
        for _ in 0..workers {
            match results.recv().await {
                Some(joined) => result = result.and(joined),
                None => {
                    let gone = "the runtime shut down while its rings were starting";
                    result = Err(io::Error::other(gone));
                    break;
                }
            }
        }
        result?;
        rollback.armed = false;
        Ok(MultiRing { inner })
    }
}

impl Worker {
    /// Takes a turn, and then submits what the turn itself queued, such as
    /// the disk ring's poll when the kernel has ended it. The worker may go
    /// on to sleep in tokio's driver, where nothing would submit it, and
    /// the completions it is there to announce would never wake the worker.
    fn turn_and_flush(&self) {
        self.turn();
        self.enter();
    }

    /// Makes the calling thread, which runs the worker with index `index`,
    /// the only one to use that worker's rings, and starts the task that
    /// drives them.
    fn join(multiring: Arc<Inner>, index: usize) -> io::Result<()> {
        CURRENT.with(|current| {
            let mut current = current.borrow_mut();
            if current.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "this runtime's workers already have rings",
                ));
            }
            let rings = multiring.workers()[index].rings.lock();
            let rings = rings.unwrap_or_else(PoisonError::into_inner).take();
            let rings = rings.expect("a worker joins its multiring once");
            rings.ring.submitter().register_enable_rings()?;
            // SAFETY: the ring goes into the worker, and the driver task
            // that gets `readable` holds on to the worker until after it
            // has dropped `readable`.
            let readable = unsafe { watch(&rings.ring) }?;

            let driver = Driver::Sidecar(Seat::default());
            let worker = Rc::new(Worker::new(multiring, index, rings, driver));
            worker.listen_for_disk();
            let handle = DriverHandle {
                readable,
                worker: worker.clone(),
            };
            tokio::task::spawn_worker_local(drive(handle));
            *current = Some(worker);
            Ok(())
        })
    }

    /// Takes the calling thread's worker away again if it belongs to
    /// `multiring`, for when not every worker could join.
    fn leave(multiring: &Arc<Inner>) {
        let worker = CURRENT.with(|current| {
            let mut current = current.borrow_mut();
            match current.as_ref() {
                Some(worker) if Arc::ptr_eq(&worker.multiring, multiring) => current.take(),
                _ => None,
            }
        });
        let Some(worker) = worker else {
            return;
        };
        if let Driver::Sidecar(seat) = &worker.driver {
            seat.stopped.set(true);
            seat.notify(worker.shared());
        }
    }
}

/// A ring's descriptor, borrowed for tokio's driver to watch. The ring
/// itself belongs to the [`Worker`].
struct RingFd(RawFd);

/// Has tokio's driver watch `ring` for completions.
///
/// # Safety
///
/// `ring` must stay open for as long as what this returns is alive.
unsafe fn watch(ring: &IoUring) -> io::Result<AsyncFd<RingFd>> {
    let fd = RingFd(ring.as_raw_fd());
    // SAFETY: the descriptor is that of `ring`, which the caller keeps open.
    let watched = unsafe { AsyncFd::register_with_interest(fd, Interest::READABLE) };
    watched.map_err(io::Error::from)
}

impl AsRawFd for RingFd {
    fn as_raw_fd(&self) -> RawFd {
        self.0
    }
}

/// Owns the ring's `AsyncFd` watch ahead of the `Worker` so dropping it
/// (whether on normal exit, cancellation, or before first poll) always:
/// 1. clears `CURRENT` while still on the live worker thread (avoiding
///    `Worker::drop` inside OS thread TLS teardown),
/// 2. drops `readable` to deregister the ring fd from Tokio's driver while the
///    ring is still open, and
/// 3. drops `worker` last.
struct DriverHandle {
    readable: AsyncFd<RingFd>,
    worker: Rc<Worker>,
}

impl Drop for DriverHandle {
    fn drop(&mut self) {
        let _ = CURRENT.try_with(|current| {
            let mut current = current.borrow_mut();
            if current
                .as_ref()
                .is_some_and(|worker| Rc::ptr_eq(worker, &self.worker))
            {
                current.take();
            }
        });
    }
}

/// The task that drives a worker's rings: it takes a turn whenever tokio's
/// driver finds the ring readable, which completions make it, and whenever
/// the worker is given something to submit.
async fn drive(handle: DriverHandle) {
    let DriverHandle {
        ref readable,
        ref worker,
    } = handle;
    let Driver::Sidecar(seat) = &worker.driver else {
        unreachable!("only a sidecar's worker has a driver task")
    };
    let Wakeup::Driver(notify) = &worker.shared().wakeup else {
        unreachable!("only a sidecar's worker has a driver task")
    };
    while !seat.stopped.get() {
        seat.notified.set(false);
        worker.turn_and_flush();

        let mut notified = pin!(notify.notified());
        std::future::poll_fn(|cx| {
            if notified.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            match readable.poll_read_ready(cx) {
                // Cleared before the next turn reaps, so a completion that
                // lands in between makes the ring readable again.
                Poll::Ready(Ok(mut guard)) => {
                    guard.clear_ready();
                    Poll::Ready(())
                }
                Poll::Ready(Err(error)) => panic!("tokio stopped watching a ring: {error}"),
                Poll::Pending => Poll::Pending,
            }
        })
        .await;
    }
}
