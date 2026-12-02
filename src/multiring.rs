use std::cell::{Cell, RefCell};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::ptr::NonNull;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::task::Waker;
use std::time::Duration;

use io_uring::{IoUring, cqueue, opcode, squeue, types};
use tokio::runtime::Id as RuntimeId;
use tokio::runtime::reactor::Readiness;
use tokio::sync::Notify;

use crate::buffers::BufferPool;
use crate::landing::{Arbiter, CellRef, Claim, TaskRef};
use crate::op::{Completion, Operation};
use crate::plan::Plan;

mod reactor;
mod sidecar;

// What a submission is for is in bits 30 and 31 of its `user_data`. The bits
// below index the worker's table for that kind, and the upper half is the
// generation of the entry there.

/// The bits of a token that index a table.
const INDEX: u64 = (1 << 30) - 1;
/// The bits of a token that say what it is for.
const KIND: u64 = 0b11 << 30;
/// An operation, whose completion goes to a future.
const OPERATION: u64 = 0;
/// A poll that watches a file registered by the runtime.
const WATCH: u64 = 0b01 << 30;
/// The read that completes when another thread wakes the worker.
const WAKE: u64 = 0b10 << 30;
/// The poll that reports completions on the worker's disk ring.
const DISK: u64 = WAKE | 1;
/// Submissions whose completion nobody waits for.
const DETACHED: u64 = u64::MAX;

/// Arbiters are allocated this many at a time.
const CHUNK: usize = 64;

/// How many leases a worker moves between its own free list and its pool at
/// a time.
const BATCH: usize = 32;

thread_local! {
    static CURRENT: RefCell<Option<Rc<Worker>>> = const { RefCell::new(None) };
}

/// The right to start an operation in slot `index` of a reactor, with the
/// arbiter that goes with the slot.
#[derive(Clone, Copy)]
struct Lease {
    index: u32,
    cell: CellRef,
}

/// Work handed to a worker by a thread that does not own its ring.
enum Remote {
    Submit {
        lease: Lease,
        generation: u32,
        task: TaskRef,
        operation: Operation,
    },
    Cancel(u64),
    Watch {
        remote_id: u64,
        file: OwnedFd,
        events: u32,
        readiness: Readiness,
    },
    Unwatch(u64),
    UnwatchById(u64),
}

/// What other threads share with a worker: the arbiters, and the way in for
/// threads that have no ring of their own.
#[derive(Default)]
struct Pool {
    chunks: Vec<NonNull<[Arbiter]>>,
    /// Leases not held by the worker's own free list.
    free: Vec<Lease>,
    queue: Vec<Remote>,
    /// Set when the worker has stopped. Nothing is accepted after that.
    closed: bool,
}

// SAFETY: the chunks are plain heap allocations of atomics, owned by the
// pool.
unsafe impl Send for Pool {}

impl Pool {
    fn lease(&mut self) -> Lease {
        if self.free.is_empty() {
            self.grow();
        }
        self.free.pop().expect("pool was just grown")
    }

    fn grow(&mut self) {
        let chunk: Box<[Arbiter]> = (0..CHUNK).map(|_| Arbiter::new()).collect();
        // Held as a raw pointer: the arbiters are referred to from futures
        // and from the reactor for as long as the pool lives.
        let chunk = NonNull::from(Box::leak(chunk));
        let base = self.chunks.len() * CHUNK;
        self.chunks.push(chunk);
        let first = chunk.cast::<Arbiter>();
        self.free.extend((0..CHUNK).map(|offset| {
            Lease {
                index: u32::try_from(base + offset)
                    .ok()
                    .filter(|&index| u64::from(index) <= INDEX)
                    .expect("more operations in flight than a token can number"),
                // SAFETY: `offset` is within the chunk.
                cell: CellRef::new(unsafe { first.add(offset) }),
            }
        }));
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        for chunk in self.chunks.drain(..) {
            // SAFETY: allocated as a `Box` in `grow`. The pool is dropped
            // with the multiring's last handle, when no future and no reactor
            // is left to use an arbiter.
            drop(unsafe { Box::from_raw(chunk.as_ptr()) });
        }
    }
}

/// The part of a worker that other threads can reach.
struct Shared {
    pool: Mutex<Pool>,
    in_flight: AtomicUsize,
    wakeup: Wakeup,
    /// The worker's rings, from when they are created until the worker's
    /// thread takes them.
    rings: Mutex<Option<Rings>>,
}

/// How another thread gets a worker to look at its ring.
enum Wakeup {
    /// Reactor mode: the worker may be asleep in its ring.
    Sleeper(reactor::Sleeper),
    /// Sidecar mode: the worker's driver task is woken.
    Driver(Notify),
}

impl Shared {
    fn pool(&self) -> MutexGuard<'_, Pool> {
        self.pool.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct Rings {
    ring: IoUring,
    disk: Option<IoUring>,
}

/// What a multiring has once its rings are created.
struct Started {
    workers: Box<[Shared]>,
    /// Keeps the kernel submission threads of the disk rings alive.
    _disk: Option<Disk>,
}

struct Inner {
    me: Weak<Inner>,
    sq_entries: u32,
    buffers: Option<BufferPool>,
    disk: Option<DiskConfig>,
    started: OnceLock<Started>,
    next_remote: AtomicUsize,
    /// Numbers the watches that threads without a ring ask for. Reactor
    /// mode only.
    next_remote_watch: AtomicU64,
    /// One more than the index of the sleeping worker that wakes for the
    /// runtime's timers. Zero when no worker does, which is never the case
    /// while all of them sleep. Reactor mode only.
    timekeeper: AtomicUsize,
    /// Set by `Reactor::shutdown` once runtime teardown begins. Reactor mode
    /// only.
    shutdown: AtomicBool,
}

/// Names an in-flight operation: the worker whose ring runs it, its token
/// there, and its arbiter.
#[derive(Clone, Copy)]
pub(crate) struct Ticket {
    worker: usize,
    token: u64,
    cell: CellRef,
}

impl Ticket {
    pub(crate) fn generation(&self) -> u32 {
        generation_of(self.token)
    }
}

/// Settings for the per-worker rings.
#[derive(Clone)]
pub struct Config {
    /// Submission queue size of each ring. The completion queue is twice
    /// this.
    pub sq_entries: u32,
    /// Buffers to register on every ring, for the `*_fixed` and `*_polled`
    /// operations.
    pub buffers: Option<BufferPool>,
    /// Polled rings for `O_DIRECT` file I/O, for the `*_polled` operations.
    /// Needs `buffers`, and a runtime built with [`Plan::build`].
    pub disk: Option<DiskConfig>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            sq_entries: 256,
            buffers: None,
            disk: None,
        }
    }
}

/// Settings for the polled disk rings.
///
/// Every worker gets a second ring that the kernel drives without help from
/// the worker: a kernel thread takes submissions off the ring and busy-polls
/// the device for their completions, so a disk operation costs the worker no
/// system call and the device raises no interrupt. One such thread serves
/// the disk rings of all the workers of a domain of the plan, and spins on
/// its CPU while they are busy.
#[derive(Clone, Debug)]
pub struct DiskConfig {
    /// Submission queue size of each worker's disk ring.
    pub sq_entries: u32,
    /// How long a kernel thread keeps spinning with nothing to do before it
    /// goes to sleep. Waking it again takes a system call.
    pub sq_thread_idle: Duration,
    /// The plan that built the runtime.
    pub plan: Plan,
}

/// The kernel submission threads of a multiring, one per domain of the plan.
/// Each is kept alive by a ring that does no I/O, which the disk rings of
/// the domain's workers attach to.
struct Disk {
    anchors: Vec<IoUring>,
    plan: Plan,
    sq_entries: u32,
    idle_ms: u32,
}

impl Disk {
    fn new(config: &DiskConfig) -> io::Result<Disk> {
        let idle_ms = u32::try_from(config.sq_thread_idle.as_millis()).unwrap_or(u32::MAX);
        let anchors = config
            .plan
            .domains()
            .iter()
            .map(|domain| {
                let mut builder = IoUring::builder();
                builder.setup_iopoll().setup_sqpoll(idle_ms);
                if let Some(cpu) = domain.sq_thread {
                    builder.setup_sqpoll_cpu(cpu);
                }
                builder.build(1)
            })
            .collect::<io::Result<_>>()?;

        Ok(Disk {
            anchors,
            plan: config.plan.clone(),
            sq_entries: config.sq_entries,
            idle_ms,
        })
    }

    /// Creates the disk ring of the worker with index `worker`, served by
    /// the kernel thread of the domain the plan places it in.
    fn ring(&self, worker: usize) -> io::Result<IoUring> {
        let domain = self.plan.domain_of_worker(worker);
        IoUring::builder()
            .setup_iopoll()
            .setup_sqpoll(self.idle_ms)
            .setup_attach_wq(self.anchors[domain].as_raw_fd())
            .build(self.sq_entries)
    }
}

/// Handle to the rings of one runtime. Cheap to clone.
///
/// Made by [`MultiRing::install`], which has the rings drive the runtime in
/// place of tokio's own I/O driver, or by [`MultiRing::sidecar`], which runs
/// them beside it. The operations are the same either way.
#[derive(Clone)]
pub struct MultiRing {
    inner: Arc<Inner>,
}

impl MultiRing {
    /// The pool registered on the rings, if [`Config::buffers`] named one.
    pub fn buffers(&self) -> Option<&BufferPool> {
        self.inner.buffers.as_ref()
    }

    /// Whether the workers have polled disk rings, for the `*_polled`
    /// operations.
    pub fn has_disk_rings(&self) -> bool {
        self.inner.disk.is_some()
    }

    /// Number of operations handed to a ring that the kernel is not done
    /// with, across all workers. A zero-copy send counts until the kernel
    /// has let go of its buffers.
    pub fn in_flight(&self) -> usize {
        self.inner
            .workers()
            .iter()
            .map(|shared| shared.in_flight.load(Ordering::Relaxed))
            .sum()
    }

    /// Hands `operation` to a ring: the current worker's if this thread has
    /// one, otherwise the next in rotation. The result is written to `task`,
    /// whose waker must already be set.
    pub(crate) fn submit(&self, operation: Operation, task: TaskRef) -> Result<Ticket, Operation> {
        match self.inner.local() {
            Some(worker) => {
                let lease = worker.lease();
                // SAFETY: `self` keeps the pool alive.
                let generation = unsafe { lease.cell.get() }.arm();
                let token = worker.start(lease, generation, task, operation);
                if let Driver::Sidecar(seat) = &worker.driver {
                    seat.notify(worker.shared());
                }
                Ok(Ticket {
                    worker: worker.index,
                    token,
                    cell: lease.cell,
                })
            }
            None => {
                let worker = self.inner.next_worker();
                let shared = &self.inner.workers()[worker];

                let mut pool = shared.pool();
                if pool.closed {
                    return Err(operation);
                }
                let lease = pool.lease();
                // SAFETY: `self` keeps the pool alive.
                let generation = unsafe { lease.cell.get() }.arm();
                pool.queue.push(Remote::Submit {
                    lease,
                    generation,
                    task,
                    operation,
                });
                drop(pool);
                self.inner.wake(worker);

                Ok(Ticket {
                    worker,
                    token: token_of(generation, lease.index),
                    cell: lease.cell,
                })
            }
        }
    }

    /// The arbiter of `ticket`'s operation.
    pub(crate) fn arbiter(&self, ticket: &Ticket) -> &Arbiter {
        // SAFETY: the ticket came from this multiring, which keeps the pool
        // alive for as long as it is borrowed.
        unsafe { ticket.cell.get() }
    }

    /// Asks the kernel to cut short an operation whose future is gone.
    pub(crate) fn cancel(&self, ticket: Ticket) {
        match self.inner.local() {
            Some(worker) if worker.index == ticket.worker => {
                worker.cancel(ticket.token);
                if let Driver::Sidecar(seat) = &worker.driver {
                    seat.notify(worker.shared());
                }
            }
            _ => {
                let shared = &self.inner.workers()[ticket.worker];
                let mut pool = shared.pool();
                if !pool.closed {
                    pool.queue.push(Remote::Cancel(ticket.token));
                    drop(pool);
                    self.inner.wake(ticket.worker);
                }
            }
        }
    }
}

impl Inner {
    fn new(config: Config) -> Arc<Inner> {
        Arc::new_cyclic(|me| Inner {
            me: me.clone(),
            sq_entries: config.sq_entries,
            buffers: config.buffers,
            disk: config.disk,
            started: OnceLock::new(),
            next_remote: AtomicUsize::new(0),
            next_remote_watch: AtomicU64::new(1),
            timekeeper: AtomicUsize::new(0),
            shutdown: AtomicBool::new(false),
        })
    }

    /// The workers of the runtime this multiring has rings on.
    ///
    /// # Panics
    ///
    /// Panics if the rings have not been created.
    fn workers(&self) -> &[Shared] {
        let started = self.started.get();
        &started
            .expect("the multiring's rings are not created")
            .workers
    }

    /// Creates the rings of a runtime with this many workers, each to be
    /// woken the way `wakeup` makes for it.
    fn start(
        &self,
        workers: usize,
        runtime: Option<RuntimeId>,
        wakeup: fn() -> io::Result<Wakeup>,
    ) -> io::Result<()> {
        let invalid = |message| io::Error::new(io::ErrorKind::InvalidInput, message);
        if self.started.get().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "this multiring already drives a runtime",
            ));
        }
        let mut claimed_plan = None;
        let disk = match &self.disk {
            Some(_) if self.buffers.is_none() => {
                return Err(invalid("disk rings need a buffer pool"));
            }
            // The disk rings are grouped by the domains of the plan, which
            // only means something if it also places the workers of this
            // exact runtime.
            Some(disk) if disk.plan.worker_count() != workers || !disk.plan.claim_disk(runtime) => {
                return Err(invalid("the disk plan is not the one building the runtime"));
            }
            Some(disk) => {
                claimed_plan = Some(&disk.plan);
                match Disk::new(disk) {
                    Ok(d) => Some(d),
                    Err(error) => {
                        disk.plan.release_disk_claim();
                        return Err(error);
                    }
                }
            }
            None => None,
        };

        let shared = (0..workers)
            .map(|worker| {
                // COOP_TASKRUN, not DEFER_TASKRUN: `turn` relies on any
                // enter bringing in the completions that are due, and a
                // sidecar on the ring's descriptor becoming readable for
                // them, which deferred completions do not make it.
                // TASKRUN_FLAG lets `turn` see without a syscall whether
                // there are any. The ring is made disabled so that the
                // worker's thread, which enables it, becomes its one issuer.
                let ring = IoUring::builder()
                    .setup_single_issuer()
                    .setup_coop_taskrun()
                    .setup_taskrun_flag()
                    .setup_r_disabled()
                    .build(self.sq_entries)?;
                let disk = disk.as_ref().map(|disk| disk.ring(worker)).transpose()?;
                if let Some(buffers) = &self.buffers {
                    buffers.register_on(&ring)?;
                    if let Some(disk) = &disk {
                        buffers.register_on(disk)?;
                    }
                }

                Ok(Shared {
                    pool: Mutex::default(),
                    in_flight: AtomicUsize::new(0),
                    wakeup: wakeup()?,
                    rings: Mutex::new(Some(Rings { ring, disk })),
                })
            })
            .collect::<io::Result<_>>();
        let shared = match shared {
            Ok(shared) => shared,
            Err(error) => {
                if let Some(plan) = claimed_plan {
                    plan.release_disk_claim();
                }
                return Err(error);
            }
        };

        let started = Started {
            workers: shared,
            _disk: disk,
        };
        self.started.set(started).map_err(|_| {
            if let Some(plan) = claimed_plan {
                plan.release_disk_claim();
            }
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "this multiring already drives a runtime",
            )
        })
    }

    /// This thread's worker, if it has one and it belongs to this multiring.
    fn local(&self) -> Option<Rc<Worker>> {
        // The thread-local is gone when a future is dropped during thread
        // teardown; such a thread is treated like any other non-worker.
        CURRENT
            .try_with(|current| current.borrow().clone())
            .ok()
            .flatten()
            .filter(|worker| std::ptr::eq(Arc::as_ptr(&worker.multiring), self))
    }

    /// The worker that takes the next piece of work from a thread without
    /// a ring.
    fn next_worker(&self) -> usize {
        self.next_remote.fetch_add(1, Ordering::Relaxed) % self.workers().len()
    }

    /// Has `worker` take in what other threads have handed it.
    fn wake(&self, worker: usize) {
        match &self.workers()[worker].wakeup {
            Wakeup::Sleeper(sleeper) => sleeper.wake(),
            Wakeup::Driver(driver) => driver.notify_one(),
        }
    }
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MultiRing")
            .field("workers", &self.started.get().map(|s| s.workers.len()))
            .finish_non_exhaustive()
    }
}

/// An operation the kernel has, or is about to get.
struct InFlight {
    token: u64,
    /// Whether it went to the disk ring.
    polled: bool,
    cell: CellRef,
    task: TaskRef,
    operation: Operation,
    /// Set once the result has been delivered while the kernel still refers
    /// to the operation's buffers. The slot is kept until it says it is done
    /// with them.
    lingering: bool,
    /// What the kernel said when it let go of the buffers, if that came
    /// before the result could be delivered.
    let_go: Option<i32>,
}

/// One worker's rings and what is in flight on them. Only ever touched from
/// that worker's thread.
struct Worker {
    ring: RefCell<IoUring>,
    /// The polled ring, if the multiring has them.
    disk: Option<RefCell<IoUring>>,
    /// In-flight operations, by the index in their token.
    slots: RefCell<Vec<Option<InFlight>>>,
    /// Leases for slots that are empty.
    free: RefCell<Vec<Lease>>,
    /// Completions whose future was busy with its waker when they came in:
    /// token, result and flags.
    deferred: RefCell<Vec<(u64, i32, u32)>>,
    /// Completions drained out of the ring inside `push` to relieve CQ
    /// overflow, held until `reap` delivers them.
    pending_cqes: RefCell<Vec<(u64, i32, u32)>>,
    /// Scratch space for `turn` and `reap`, kept to reuse the allocations.
    remote: RefCell<Vec<Remote>>,
    completions: RefCell<Vec<(u64, i32, u32)>>,
    wakers: RefCell<Vec<Waker>>,
    released: RefCell<Vec<Operation>>,
    /// Stops rearming multishot polls while shutdown drains their final
    /// CQEs.
    stopping: Cell<bool>,
    driver: Driver,
    multiring: Arc<Inner>,
    index: usize,
}

/// What drives a worker's rings, with the state only that way needs.
enum Driver {
    /// The runtime itself, through its reactor seam.
    Reactor(reactor::Seat),
    /// A task on the worker, beside tokio's own I/O driver.
    Sidecar(sidecar::Seat),
}

impl Worker {
    /// The worker with index `index`, which the calling thread is to run.
    /// The thread must be the one that enabled the rings.
    fn new(multiring: Arc<Inner>, index: usize, rings: Rings, driver: Driver) -> Worker {
        Worker {
            ring: RefCell::new(rings.ring),
            disk: rings.disk.map(RefCell::new),
            slots: RefCell::new(Vec::new()),
            free: RefCell::new(Vec::new()),
            deferred: RefCell::new(Vec::new()),
            pending_cqes: RefCell::new(Vec::new()),
            remote: RefCell::new(Vec::new()),
            completions: RefCell::new(Vec::new()),
            wakers: RefCell::new(Vec::new()),
            released: RefCell::new(Vec::new()),
            stopping: Cell::new(false),
            driver,
            multiring,
            index,
        }
    }

    /// Has a turn come back soon for something this one had to leave. A
    /// worker does not go to sleep on that.
    fn revisit(&self) {
        match &self.driver {
            Driver::Reactor(seat) => seat.revisit(),
            Driver::Sidecar(seat) => seat.notify(self.shared()),
        }
    }

    fn shared(&self) -> &Shared {
        &self.multiring.workers()[self.index]
    }

    /// Queues the poll that says when the disk ring has completions, which
    /// is what gets a worker that waits on its ring to reap them.
    fn listen_for_disk(&self) {
        let Some(disk) = &self.disk else {
            return;
        };
        let disk = types::Fd(disk.borrow().as_raw_fd());
        let entry = opcode::PollAdd::new(disk, libc::POLLIN as u32)
            .multi(true)
            .build()
            .user_data(DISK);
        if let Err(error) = self.push(&entry) {
            panic!("io_uring_enter failed: {error}");
        }
    }

    fn lease(&self) -> Lease {
        let mut free = self.free.borrow_mut();
        if let Some(lease) = free.pop() {
            return lease;
        }
        let mut pool = self.shared().pool();
        while pool.free.len() < BATCH {
            pool.grow();
        }
        let keep = pool.free.len() - BATCH;
        free.extend(pool.free.drain(keep..));
        free.pop().expect("a batch was just taken")
    }

    fn release(&self, lease: Lease) {
        let mut free = self.free.borrow_mut();
        free.push(lease);
        // Operations submitted by other threads bring their lease from the
        // pool and leave it here, so the surplus goes back.
        if free.len() > 2 * BATCH {
            self.shared().pool().free.extend(free.drain(BATCH..));
        }
    }

    /// Puts an operation with an armed arbiter into its slot and queues it
    /// for the kernel. Returns its token.
    fn start(&self, lease: Lease, generation: u32, task: TaskRef, mut operation: Operation) -> u64 {
        let token = token_of(generation, lease.index);
        let polled = operation.polled();
        let entry = operation.entry().user_data(token);
        {
            let mut slots = self.slots.borrow_mut();
            let index = lease.index as usize;
            if slots.len() <= index {
                slots.resize_with(index + 1, || None);
            }
            debug_assert!(slots[index].is_none());
            slots[index] = Some(InFlight {
                token,
                polled,
                cell: lease.cell,
                task,
                operation,
                lingering: false,
                let_go: None,
            });
        }
        self.shared().in_flight.fetch_add(1, Ordering::Relaxed);

        let pushed = if polled {
            self.push_disk(&entry)
        } else {
            self.push(&entry)
        };
        if let Err(error) = pushed {
            let result = -error.raw_os_error().unwrap_or(libc::EIO);
            let mut wakers = self.wakers.take();
            let mut released = self.released.take();
            if !self.resolve(token, result, 0, &mut wakers, &mut released) {
                self.deferred.borrow_mut().push((token, result, 0));
                self.revisit();
            }
            self.wakers.replace(wakers);
            self.released.replace(released);
            self.deliver();
        }
        token
    }

    /// Handles a completion of the operation `token`: writes its result into
    /// the waiting future, or releases the operation if the future is gone.
    /// Returns `false`, leaving everything in place, if the future is busy.
    ///
    /// An operation that completes twice keeps its slot between the two:
    /// the first completion delivers the result, and the second, flagged as
    /// a notification, says that the kernel no longer refers to the
    /// operation's buffers.
    ///
    /// Waking the future and letting go of an operation are left to the
    /// caller, to be done with no borrow held.
    fn resolve(
        &self,
        token: u64,
        result: i32,
        flags: u32,
        wakers: &mut Vec<Waker>,
        released: &mut Vec<Operation>,
    ) -> bool {
        let generation = generation_of(token);
        let cell = {
            let mut slots = self.slots.borrow_mut();
            let slot = &mut slots[key_of(token)];
            let in_flight = slot
                .as_mut()
                .expect("completion for an operation that is not in flight");
            debug_assert_eq!(in_flight.token, token);

            if cqueue::notif(flags) {
                if !in_flight.lingering {
                    // The result is still waiting for its future.
                    in_flight.let_go = Some(result);
                    return true;
                }
                let mut finished = slot.take().expect("checked above");
                finished.operation.note_release(result);
                released.push(finished.operation);
                finished.cell
            } else {
                // SAFETY: the reactor keeps the pool alive.
                let cell = unsafe { in_flight.cell.get() };
                let deliver = match cell.claim(generation) {
                    Claim::Deliver => true,
                    Claim::Abandoned => false,
                    Claim::Busy => return false,
                };
                let task = in_flight.task;
                let mut deliver = |completion: Completion| {
                    if deliver {
                        // SAFETY: the claim was granted, so the future is
                        // alive and leaves its landing alone until the
                        // delivery is complete.
                        wakers.extend(unsafe { task.get().deliver(completion) });
                        None
                    } else {
                        Some(completion.operation)
                    }
                };

                if !in_flight.operation.completes_twice() {
                    let finished = slot.take().expect("checked above");
                    released.extend(deliver(Completion::new(result, finished.operation)));
                    cell.retire(generation);
                    finished.cell
                } else {
                    // The future gets the result alone. The operation stays
                    // for as long as the kernel refers to its buffers.
                    deliver(Completion::new(result, Operation::Retained));
                    cell.retire(generation);
                    if cqueue::more(flags) && in_flight.let_go.is_none() {
                        in_flight.lingering = true;
                        return true;
                    }
                    let mut finished = slot.take().expect("checked above");
                    finished
                        .operation
                        .note_release(finished.let_go.unwrap_or(0));
                    released.push(finished.operation);
                    finished.cell
                }
            }
        };

        self.release(Lease {
            index: key_of(token) as u32,
            cell,
        });
        self.shared().in_flight.fetch_sub(1, Ordering::Relaxed);
        true
    }

    /// Cancels `token` if it is still in flight. Polled operations are left
    /// to finish: block I/O that has been issued cannot be called back, and
    /// it is over quickly.
    fn cancel(&self, token: u64) {
        let cancellable = self
            .slots
            .borrow()
            .get(key_of(token))
            .and_then(Option::as_ref)
            .is_some_and(|in_flight| in_flight.token == token && !in_flight.polled);
        if cancellable {
            let entry = opcode::AsyncCancel::new(token).build().user_data(DETACHED);
            // A cancel that cannot be queued is dropped: the operation then
            // runs to its natural completion.
            let _ = self.push(&entry);
        }
    }

    /// Wakes the futures whose results are in, passes on what the watches
    /// found, and drops the operations nobody is waiting for. All of these
    /// run foreign code, so the caller must hold no borrow.
    fn deliver(&self) {
        let mut released = self.released.take();
        released.drain(..).for_each(Operation::release);
        self.released.replace(released);

        if let Driver::Reactor(seat) = &self.driver {
            seat.report();
        }

        let mut wakers = self.wakers.take();
        for waker in wakers.drain(..) {
            waker.wake();
        }
        self.wakers.replace(wakers);
    }

    /// Drains ready CQEs from `ring` into `pending_cqes` without touching
    /// slots or running foreign wakers, relieving CQ overflow inside `push`.
    fn drain_cq(&self, ring: &mut IoUring) -> usize {
        let mut pending = self.pending_cqes.borrow_mut();
        let before = pending.len();
        pending.extend(
            ring.completion()
                .map(|cqe| (cqe.user_data(), cqe.result(), cqe.flags())),
        );
        let drained = pending.len() - before;
        drop(pending);
        if drained > 0 {
            self.revisit();
        }
        drained
    }

    /// Queues `entry`, flushing the submission queue to the kernel first if
    /// it is full.
    fn push(&self, entry: &squeue::Entry) -> io::Result<()> {
        let mut ring = self.ring.borrow_mut();
        loop {
            // SAFETY: every pointer in `entry` refers to heap memory owned by
            // an operation held in `slots`, which is only released once the
            // kernel has posted that operation's completion.
            if unsafe { ring.submission().push(entry) }.is_ok() {
                return Ok(());
            }
            match ring.submit() {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                // Out of completion-queue space: drain ready CQEs into
                // `pending_cqes` so the kernel can flush overflowed events and
                // accept submissions, then retry.
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::ResourceBusy | io::ErrorKind::WouldBlock
                    ) =>
                {
                    if self.drain_cq(&mut ring) == 0 {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Queues `entry` on the disk ring, where the kernel thread picks it up
    /// by itself.
    fn push_disk(&self, entry: &squeue::Entry) -> io::Result<()> {
        let disk = self
            .disk
            .as_ref()
            .expect("polled operations are only accepted with disk rings");
        // SAFETY: as in `push`.
        while unsafe { disk.borrow_mut().submission().push(entry) }.is_err() {
            // The queue is full, and only the kernel thread empties it.
            self.kick_disk();
            match disk.borrow().submitter().squeue_wait() {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        self.kick_disk();
        Ok(())
    }

    /// Wakes the disk ring's kernel thread if it has gone to sleep, and has
    /// the kernel hand over completions that did not fit in the completion
    /// queue. Costs a system call only in those two cases.
    fn kick_disk(&self) {
        let Some(disk) = &self.disk else {
            return;
        };
        let ring = disk.borrow();
        loop {
            match ring.submit() {
                Ok(_) => return,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                // Out of completion-queue space: reaping makes room.
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::ResourceBusy | io::ErrorKind::WouldBlock
                    ) =>
                {
                    self.revisit();
                    return;
                }
                // As in `enter`, there is no safe way to carry on.
                Err(error) => panic!("io_uring_enter failed on the disk ring: {error}"),
            }
        }
    }

    /// Takes in what other threads have handed over.
    fn take_remote(&self) {
        let mut remote = self.remote.take();
        std::mem::swap(&mut remote, &mut self.shared().pool().queue);
        for remote in remote.drain(..) {
            match remote {
                Remote::Submit {
                    lease,
                    generation,
                    task,
                    operation,
                } => {
                    // SAFETY: the worker keeps the pool alive.
                    let cell = unsafe { lease.cell.get() };
                    if cell.is_abandoned(generation) {
                        // Dropped before it got here: not worth a trip to
                        // the kernel.
                        cell.retire(generation);
                        self.release(lease);
                    } else {
                        self.start(lease, generation, task, operation);
                    }
                }
                Remote::Cancel(token) => self.cancel(token),
                Remote::Watch {
                    remote_id,
                    file,
                    events,
                    readiness,
                } => self.watch_remote(remote_id, file, events, readiness),
                Remote::Unwatch(token) => self.unwatch(token),
                Remote::UnwatchById(remote_id) => self.unwatch_remote(remote_id),
            }
        }
        self.remote.replace(remote);
    }

    /// Takes in remote work, submits everything queued, and delivers the
    /// completions that are ready. Returns whether any were.
    fn turn(&self) -> bool {
        self.take_remote();
        let mut delivered = false;
        loop {
            self.enter();
            self.kick_disk();
            delivered |= self.reap();
            if !self.kernel_holds_completions() && self.pending_cqes.borrow().is_empty() {
                break delivered;
            }
        }
    }

    /// Submits what is queued and sleeps until the ring has a completion,
    /// for at most `limit`.
    fn wait(&self, limit: Option<Duration>) {
        self.kick_disk();
        let ring = self.ring.borrow();
        let result = match limit {
            // `__kernel_timespec::tv_sec` is signed 64-bit; values beyond
            // `i64::MAX` seconds would wrap negative and fail with `EINVAL`.
            Some(limit) if limit.as_secs() <= i64::MAX as u64 => {
                let limit = types::Timespec::new()
                    .sec(limit.as_secs())
                    .nsec(limit.subsec_nanos());
                let args = types::SubmitArgs::new().timespec(&limit);
                ring.submitter().submit_with_args(1, &args)
            }
            _ => ring.submit_and_wait(1),
        };
        match result.map_err(|error| (error.raw_os_error(), error)) {
            Ok(_) => {}
            // Out of time, interrupted, or out of completion-queue space,
            // which the reaping that follows makes.
            Err((Some(libc::ETIME | libc::EINTR | libc::EBUSY | libc::EAGAIN), _)) => {}
            // As in `enter`, there is no safe way to carry on.
            Err((_, error)) => panic!("io_uring_enter failed: {error}"),
        }
    }

    /// Whether either ring's completion queue has overflowed in the kernel.
    fn cq_overflowed(&self) -> bool {
        let ring = self.ring.borrow();
        // SAFETY: the submission queue is only accessed from this thread,
        // and no other handle to it is alive here.
        if unsafe { ring.submission_shared() }.cq_overflow() {
            return true;
        }
        self.disk.as_ref().is_some_and(|disk| {
            let ring = disk.borrow();
            // SAFETY: as above. The kernel thread only reads the queue.
            unsafe { ring.submission_shared() }.cq_overflow()
        })
    }

    /// Whether the kernel has completions that only an enter will deliver:
    /// ones waiting on task work, or ones that did not fit in the completion
    /// queue.
    fn kernel_holds_completions(&self) -> bool {
        let ring = self.ring.borrow();
        // SAFETY: the submission queue is only accessed from this thread,
        // and no other handle to it is alive here.
        let queue = unsafe { ring.submission_shared() };
        if queue.taskrun() || queue.cq_overflow() {
            return true;
        }
        self.disk.as_ref().is_some_and(|disk| {
            let ring = disk.borrow();
            // SAFETY: as above. The kernel thread only reads the queue.
            unsafe { ring.submission_shared() }.cq_overflow()
        })
    }

    /// Submits queued entries and collects completions held by the kernel.
    fn enter(&self) {
        let ring = self.ring.borrow();
        loop {
            // SAFETY: as in `kernel_holds_completions`.
            let idle = unsafe { ring.submission_shared() }.is_empty();
            if idle && !self.kernel_holds_completions() {
                return;
            }
            match ring.submit() {
                Ok(_) => return,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                // The kernel is out of completion-queue space or request
                // memory. Reaping frees the former; try again next turn.
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::ResourceBusy | io::ErrorKind::WouldBlock
                    ) =>
                {
                    self.revisit();
                    return;
                }
                // Anything else means the ring itself is unusable. In-flight
                // operations cannot be failed safely, because the kernel may
                // still be using their buffers.
                Err(error) => panic!("io_uring_enter failed: {error}"),
            }
        }
    }

    /// Takes the completions off the rings and acts on them. Returns whether
    /// any of them was for a future or for a file the runtime watches.
    fn reap(&self) -> bool {
        let mut wakers = self.wakers.take();
        let mut released = self.released.take();
        let mut deferred = self.deferred.take();
        let mut completions = self.completions.take();

        let before = deferred.len();
        deferred.retain(|&(token, result, flags)| {
            !self.resolve(token, result, flags, &mut wakers, &mut released)
        });
        let mut delivered = deferred.len() < before;

        let mut pending = self.pending_cqes.take();
        completions.append(&mut pending);
        self.pending_cqes.replace(pending);

        for ring in std::iter::once(&self.ring).chain(&self.disk) {
            let mut ring = ring.borrow_mut();
            completions.extend(
                ring.completion()
                    .map(|cqe| (cqe.user_data(), cqe.result(), cqe.flags())),
            );
        }
        for (token, result, flags) in completions.drain(..) {
            match token {
                DETACHED => {}
                WAKE => self.woken(),
                DISK if self.stopping.get() || cqueue::more(flags) => {}
                DISK => self.listen_for_disk(),
                _ if token & KIND == WATCH => {
                    self.watched(token, result, flags);
                    delivered = true;
                }
                _ => {
                    debug_assert_eq!(token & KIND, OPERATION);
                    if !self.resolve(token, result, flags, &mut wakers, &mut released) {
                        deferred.push((token, result, flags));
                    }
                    delivered = true;
                }
            }
        }
        // A future only keeps its waker locked for a moment: come back soon.
        if !deferred.is_empty() {
            self.revisit();
        }
        if let Driver::Reactor(seat) = &self.driver {
            seat.reaped(wakers.len() + seat.reports());
        }
        self.deferred.replace(deferred);
        self.completions.replace(completions);
        self.wakers.replace(wakers);
        self.released.replace(released);
        self.deliver();
        delivered
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // A kernel error or a foreign waker panic must not unwind through
        // fields whose memory the kernel can still access.
        struct AbortOnUnwind(bool);
        impl Drop for AbortOnUnwind {
            fn drop(&mut self) {
                if self.0 && std::thread::panicking() {
                    std::process::abort();
                }
            }
        }
        let mut guard = AbortOnUnwind(true);
        self.stopping.set(true);
        let unsent = {
            let mut pool = self.shared().pool();
            pool.closed = true;
            std::mem::take(&mut pool.queue)
        };
        // The thread no longer has this worker as its current one. Foreign
        // wakers therefore cannot reenter it; new submissions see the closed
        // queue.
        for remote in unsent {
            match remote {
                Remote::Submit {
                    lease,
                    generation,
                    task,
                    operation,
                } => {
                    // This operation never reached the SQ, so it can be
                    // returned immediately, after arbitration with its future.
                    // SAFETY: the worker keeps the arbiter pool alive.
                    let cell = unsafe { lease.cell.get() };
                    loop {
                        match cell.claim(generation) {
                            Claim::Busy => std::thread::yield_now(),
                            Claim::Abandoned => {
                                operation.release();
                                break;
                            }
                            Claim::Deliver => {
                                let completion = Completion::cancelled(operation);
                                // SAFETY: the claim keeps the future alive.
                                let waker = unsafe { task.get().deliver(completion) };
                                if let Some(waker) = waker {
                                    waker.wake();
                                }
                                break;
                            }
                        }
                    }
                    cell.retire(generation);
                    self.release(lease);
                }
                Remote::Watch { readiness, .. } => readiness.shutdown(),
                _ => {}
            }
        }
        if let Driver::Reactor(seat) = &mut self.driver {
            seat.shut_down();
        }

        // Closing an io_uring fd is asynchronous. Keep every operation and
        // the wake-read buffer alive until their final CQEs instead. Sync
        // cancellation is retried after flushing/reaping, covering partial
        // submissions and CQ overflow. Disk I/O and zero-copy notifications
        // may not be cancellable: those must complete naturally.
        while self.awaits_wake() || self.shared().in_flight.load(Ordering::Relaxed) != 0 {
            self.enter();
            self.kick_disk();
            let cancelled = self.ring.borrow().submitter().register_sync_cancel(
                Some(types::Timespec::new().nsec(1_000_000)),
                types::CancelBuilder::any(),
            );
            match cancelled {
                Ok(()) => {}
                Err(error)
                    if matches!(
                        error.raw_os_error(),
                        Some(libc::ENOENT | libc::EINTR | libc::ETIME | libc::EBUSY | libc::EAGAIN)
                    ) => {}
                Err(error) => {
                    // Unwinding would free memory still owned by the kernel.
                    eprintln!("cannot safely shut down io_uring: {error}");
                    std::process::abort();
                }
            }
            self.reap();
            if self.awaits_wake() || self.shared().in_flight.load(Ordering::Relaxed) != 0 {
                self.wait(Some(Duration::from_millis(1)));
            }
        }
        guard.0 = false;
    }
}

fn token_of(generation: u32, index: u32) -> u64 {
    u64::from(generation) << 32 | u64::from(index)
}

fn key_of(token: u64) -> usize {
    (token & INDEX) as usize
}

fn generation_of(token: u64) -> u32 {
    (token >> 32) as u32
}
