//! Reactor mode: the multiring is the runtime's I/O driver. Workers sleep in
//! their rings, and the rings watch the runtime's own I/O resources.

use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::os::fd::BorrowedFd;
use std::sync::atomic::AtomicU8;

use tokio::io::{Interest, Ready};
use tokio::runtime::Builder;
use tokio::runtime::reactor::{ParkMode, Reactor, RegistrationToken, Timers};

use super::*;

/// High bit of a [`RegistrationToken`] marking a watch queued from a thread
/// without a ring (resolved on the target worker via `remote_watches`).
const REMOTE_WATCH_BIT: u64 = 1 << 63;
/// Mask for the 15-bit worker index stored in bits 48..63 of a
/// [`RegistrationToken`].
const TOKEN_WORKER_MASK: u64 = (1 << 15) - 1;
/// Mask for the 18-bit generation stored in bits 30..48 of a direct watch
/// [`RegistrationToken`].
const WATCH_GEN_MASK: u64 = (1 << 18) - 1;
/// Mask for the 48-bit monotonic id of a remote watch [`RegistrationToken`].
const REMOTE_ID_MASK: u64 = (1 << 48) - 1;

/// The most looks in a row at which a worker that still has tasks to run
/// only submits, before it also takes completions in. See
/// [`Seat::reaped`].
const MAX_SUBMIT_ONLY_LOOKS: u32 = 3;

/// How many tasks a worker has to have been handed by one taking in of
/// completions for one look after it to only submit. See [`Seat::reaped`].
const WOKEN_PER_SUBMIT_ONLY_LOOK: usize = 32;

// Whether a worker is asleep in its ring.

/// Running, or on its way to sleep.
const AWAKE: u8 = 0;
/// Asleep, or about to be. Waking it takes a write to its descriptor.
const ASLEEP: u8 = 1;
/// Told to wake up since it last slept. It does not go to sleep on that.
const NOTIFIED: u8 = 2;

/// Whether a worker is asleep in its ring, and the way to get it out.
pub(super) struct Sleeper {
    /// One of `AWAKE`, `ASLEEP` and `NOTIFIED`.
    state: AtomicU8,
    /// An eventfd. The worker's ring reads from it, so a write brings the
    /// worker out of its sleep there.
    eventfd: OwnedFd,
}

impl Sleeper {
    fn new() -> io::Result<Sleeper> {
        // In blocking mode, for the read on the ring to wait.
        // SAFETY: returns a new descriptor or -1.
        let eventfd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
        if eventfd == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(Sleeper {
            state: AtomicU8::new(AWAKE),
            // SAFETY: just created, and owned by nothing else.
            eventfd: unsafe { OwnedFd::from_raw_fd(eventfd) },
        })
    }

    /// Brings the worker out of its sleep if it is asleep, and keeps it
    /// from going to sleep otherwise.
    pub(super) fn wake(&self) {
        if self.state.swap(NOTIFIED, Ordering::SeqCst) == ASLEEP {
            let one = 1u64.to_ne_bytes();
            // SAFETY: writes eight bytes from a buffer of eight. It can only
            // fail with a counter that is at its maximum, which wakes the
            // worker just the same.
            unsafe { libc::write(self.eventfd.as_raw_fd(), one.as_ptr().cast(), one.len()) };
        }
    }

    /// Whether this worker is currently marked asleep. Used by a waking
    /// timekeeper to hand off timer duty to an idle sibling.
    fn is_asleep(&self) -> bool {
        self.state.load(Ordering::SeqCst) == ASLEEP
    }
}

/// A file that the runtime registered, watched by a multishot poll.
struct Watch {
    /// The worker's own descriptor for the file, until the registration
    /// ends.
    file: Option<OwnedFd>,
    events: u32,
    readiness: Readiness,
    /// Remote watch id if this watch was registered from a non-worker thread,
    /// so `unlist` can clean up `remote_watches` even when a poll fails.
    remote_id: Option<u64>,
    /// Set when the registration has ended. The entry stays until the
    /// kernel has said that the poll is over.
    ended: bool,
}

/// The watches of one worker, by the index in their token.
#[derive(Default)]
struct Watches {
    /// Each with the generation of the watch that is or will be there.
    entries: Vec<(u32, Option<Watch>)>,
    vacant: Vec<u32>,
}

/// What a watch found out, to be passed on once no borrow is held.
enum Report {
    Ready(Ready),
    /// The file can no longer be watched.
    Failed,
}

/// What a worker has, besides its rings, when it is the runtime that drives
/// them.
pub(super) struct Seat {
    watches: RefCell<Watches>,
    /// Maps remote watch ids (queued from non-worker threads) to their local
    /// `cqe_token` in `watches`.
    remote_watches: RefCell<HashMap<u64, u64>>,
    reports: RefCell<Vec<(Readiness, Report)>>,
    /// Set when something is left that a turn soon has to pick up. The
    /// worker does not go to sleep on that.
    revisit: Cell<bool>,
    /// Looks at the ring that are left to only submit before completions
    /// are taken in again.
    submit_only_looks: Cell<u32>,
    /// Suppresses intermediate `poll_completions` checks while completions are
    /// throttled, including through the final window after `submit_only_looks`
    /// reaches zero until the next full maintenance look reaps.
    fast_reap_paused: Cell<bool>,
    /// Tasks woken by completions since the last full maintenance look.
    window_woken: Cell<usize>,
    wake_pending: Cell<bool>,
    /// Stable storage kept alive until the wake read's final CQE.
    woken: Box<UnsafeCell<[u8; 8]>>,
}

impl Seat {
    fn new() -> Seat {
        Seat {
            watches: RefCell::new(Watches::default()),
            remote_watches: RefCell::new(HashMap::new()),
            reports: RefCell::new(Vec::new()),
            revisit: Cell::new(false),
            submit_only_looks: Cell::new(0),
            fast_reap_paused: Cell::new(false),
            window_woken: Cell::new(0),
            wake_pending: Cell::new(false),
            woken: Box::new(UnsafeCell::new([0; 8])),
        }
    }

    pub(super) fn revisit(&self) {
        self.revisit.set(true);
    }

    /// Notes that completions have just been taken in and woke `woken`
    /// tasks, and decides from that how many looks only submit before the
    /// next time.
    ///
    /// Completions wake tasks, and a busy worker that is handed more of them
    /// at every look than it gets through before the next never runs out.
    /// Tokio then leaves the tasks on its shared queue waiting, since a
    /// worker turns to that queue in earnest only when its own is empty.
    /// So the more tasks the completions woke, the longer the worker is left
    /// to run them. Completions that woke few are not what keeps the worker
    /// busy, and holding them back would only delay the I/O behind them.
    ///
    /// Intermediate [`Worker::poll_completions`] checks between full
    /// maintenance looks accumulate into `window_woken` so slicing a heavy
    /// completion stream into smaller reaps still trips throttling once a
    /// window has woken `2 * WOKEN_PER_SUBMIT_ONLY_LOOK` tasks.
    pub(super) fn reaped(&self, woken: usize) {
        let total = self.window_woken.get().saturating_add(woken);
        if woken >= WOKEN_PER_SUBMIT_ONLY_LOOK || total >= 2 * WOKEN_PER_SUBMIT_ONLY_LOOK {
            let looks = (total / WOKEN_PER_SUBMIT_ONLY_LOOK).min(MAX_SUBMIT_ONLY_LOOKS as usize);
            self.submit_only_looks.set(looks as u32);
            self.fast_reap_paused.set(true);
            self.window_woken.set(0);
        } else {
            self.window_woken.set(total);
        }
    }

    /// Resets completion-throttling state when the worker's local queue has
    /// emptied (before stealing or parking).
    fn reset_throttle(&self) {
        self.submit_only_looks.set(0);
        self.fast_reap_paused.set(false);
        self.window_woken.set(0);
    }

    /// How many tasks the reports that have not been passed on yet will wake,
    /// at most.
    pub(super) fn reports(&self) -> usize {
        self.reports.borrow().len()
    }

    /// Passes on what the watches found. Runs foreign code, so the caller
    /// must hold no borrow.
    pub(super) fn report(&self) {
        let mut reports = self.reports.take();
        for (readiness, report) in reports.drain(..) {
            match report {
                Report::Ready(ready) => readiness.set_ready(ready),
                Report::Failed => readiness.shutdown(),
            }
        }
        self.reports.replace(reports);
    }

    /// Ends every watch as the worker stops, failing whatever waits on the
    /// files. The entries stay until the kernel has said the polls are over.
    pub(super) fn shut_down(&mut self) {
        let readiness: Vec<_> = self
            .watches
            .get_mut()
            .entries
            .iter_mut()
            .filter_map(|(_, watch)| watch.as_mut())
            .map(|watch| {
                watch.ended = true;
                watch.readiness.clone()
            })
            .collect();
        for readiness in readiness {
            readiness.shutdown();
        }
    }
}

impl MultiRing {
    /// Makes the runtime that `builder` builds one that a multiring drives:
    /// every worker gets a ring, sleeps in it when it has nothing to run,
    /// and the runtime's own sockets and other I/O resources are watched by
    /// those rings too. Returns the handle that operations are started on.
    ///
    /// The rings are created when the runtime is built, and an error in
    /// that is returned by the builder's `build`. Operations can be started
    /// from then on. The runtime has to be a multi-threaded one, and must
    /// not use [`block_in_place`](tokio::task::block_in_place): a ring
    /// belongs to the thread its worker started on.
    ///
    /// Runtime shutdown cancels outstanding operations and waits for the
    /// kernel's final completions before releasing their memory. Operations
    /// that cannot be cancelled (including zero-copy buffer release) can
    /// delay worker exit. Tokio's `shutdown_timeout` and `shutdown_background`
    /// bound the caller's wait; the workers retain resources until safe to
    /// reclaim them. Operations first polled after their worker stops fail
    /// with `ECANCELED` and return their buffers normally.
    ///
    /// This takes the builder's `io_reactor` slot (flushing before stealing
    /// runs through [`Reactor::before_steal`], leaving
    /// [`Builder::on_before_steal`] free for callers). A multiring drives one
    /// runtime: building a second one from the same builder fails with
    /// [`io::ErrorKind::AlreadyExists`].
    pub fn install(builder: &mut Builder, config: Config) -> MultiRing {
        let inner = Inner::new(config);
        let reactor = inner.clone();
        builder.io_reactor(move |workers| {
            if workers as u64 > TOKEN_WORKER_MASK {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "too many workers for multiring watch tokens",
                ));
            }
            // Tokio builds a runtime on one thread, so nothing races this.
            reactor.start(workers, None, || Sleeper::new().map(Wakeup::Sleeper))?;
            Ok(reactor.clone() as Arc<dyn Reactor>)
        });
        MultiRing { inner }
    }
}

impl Reactor for Inner {
    /// Has a ring watch the file: the current worker's if this thread has
    /// one, so that a connection is watched where it is used, otherwise the
    /// next in rotation.
    fn register(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
    ) -> io::Result<(Readiness, RegistrationToken)> {
        if self.shutdown.load(Ordering::Acquire) {
            return Err(io::Error::other("the runtime's I/O reactor has shut down"));
        }
        // The caller may close its descriptor at any time, and the number
        // may then name another file.
        let file = fd.try_clone_to_owned()?;
        let events = poll_events(interest);
        let readiness = Readiness::new();

        let token = match self.local() {
            Some(worker) => {
                let cqe_token = worker.watch(file, events, readiness.clone(), None);
                direct_watch_token(worker.index, cqe_token)
            }
            None => {
                let worker = self.next_worker();
                let remote_id =
                    self.next_remote_watch.fetch_add(1, Ordering::Relaxed) & REMOTE_ID_MASK;
                let mut pool = self.workers()[worker].pool();
                if pool.closed {
                    return Err(io::Error::other("the runtime's I/O reactor has shut down"));
                }
                pool.queue.push(Remote::Watch {
                    remote_id,
                    file,
                    events,
                    readiness: readiness.clone(),
                });
                drop(pool);
                self.wake(worker);
                remote_watch_token(worker, remote_id)
            }
        };
        Ok((readiness, token))
    }

    fn deregister(&self, token: RegistrationToken) -> io::Result<()> {
        let raw = token.0;
        let worker_idx = ((raw >> 48) & TOKEN_WORKER_MASK) as usize;
        if raw & REMOTE_WATCH_BIT == 0 {
            let cqe_token = cqe_token_from_direct(raw);
            match self.local() {
                Some(worker) if worker.index == worker_idx => worker.unwatch(cqe_token),
                _ => {
                    let mut pool = self.workers()[worker_idx].pool();
                    if !pool.closed {
                        pool.queue.push(Remote::Unwatch(cqe_token));
                        drop(pool);
                        self.wake(worker_idx);
                    }
                }
            }
        } else {
            let remote_id = raw & REMOTE_ID_MASK;
            match self.local() {
                Some(worker) if worker.index == worker_idx => {
                    let existing = worker.seat().remote_watches.borrow_mut().remove(&remote_id);
                    if let Some(cqe_token) = existing {
                        worker.unwatch(cqe_token);
                    } else {
                        let mut pool = self.workers()[worker_idx].pool();
                        if !pool.closed {
                            pool.queue.push(Remote::UnwatchById(remote_id));
                            drop(pool);
                            self.wake(worker_idx);
                        }
                    }
                }
                _ => {
                    let mut pool = self.workers()[worker_idx].pool();
                    if !pool.closed {
                        pool.queue.push(Remote::UnwatchById(remote_id));
                        drop(pool);
                        self.wake(worker_idx);
                    }
                }
            }
        }
        Ok(())
    }

    fn park(&self, worker: usize, mode: ParkMode, timers: &Timers<'_>) -> bool {
        match self.local() {
            Some(local) if local.index == worker => local.park(mode, timers),
            _ => panic!(
                "worker {worker} went to sleep on a thread that does not own its ring: \
                 a multiring needs a multi-threaded runtime"
            ),
        }
    }

    fn unpark(&self, worker: usize) {
        self.wake(worker);
    }

    fn unpark_for_timer(&self) {
        if let Some(worker) = self.timekeeper.load(Ordering::SeqCst).checked_sub(1) {
            self.wake(worker);
        }
    }

    fn allow_block_in_place(&self) -> bool {
        false
    }

    fn before_steal(&self, worker: usize) {
        if let Some(local) = self.local() {
            debug_assert_eq!(local.index, worker);
            local.seat().reset_throttle();
            local.turn();
        }
    }

    fn poll_completions(&self, worker: usize) {
        if let Some(local) = self.local() {
            debug_assert_eq!(local.index, worker);
            local.poll_completions();
        }
    }

    fn worker_start(&self, worker: usize) {
        let rings = self.workers()[worker].rings.lock();
        let rings = rings.unwrap_or_else(PoisonError::into_inner).take();
        let Some(rings) = rings else {
            panic!(
                "worker {worker} started a second time: a runtime that a multiring drives \
                 cannot use `block_in_place`"
            );
        };
        let multiring = self.me.upgrade().expect("called through a reference");
        Worker::install(multiring, worker, rings);
    }

    fn worker_stop(&self, _worker: usize) {
        let worker = CURRENT.with(|current| current.borrow_mut().take());
        debug_assert!(
            worker.is_some_and(|worker| std::ptr::eq(Arc::as_ptr(&worker.multiring), self))
        );
    }

    fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(started) = self.started.get() {
            for worker in 0..started.workers.len() {
                self.wake(worker);
            }
        }
    }
}

impl Worker {
    /// Makes the calling thread the one that runs the worker with index
    /// `index`, and the only one to use its rings.
    fn install(multiring: Arc<Inner>, index: usize, rings: Rings) {
        if let Err(error) = rings.ring.submitter().register_enable_rings() {
            panic!("worker {index} could not take over its ring: {error}");
        }
        let driver = Driver::Reactor(Seat::new());
        let worker = Rc::new(Worker::new(multiring, index, rings, driver));
        worker.listen_for_wake();
        worker.listen_for_disk();
        let previous = CURRENT.with(|current| current.borrow_mut().replace(worker));
        assert!(previous.is_none(), "this thread already runs a worker");
    }

    fn seat(&self) -> &Seat {
        match &self.driver {
            Driver::Reactor(seat) => seat,
            Driver::Sidecar(_) => unreachable!("the runtime does not drive a sidecar's rings"),
        }
    }

    fn sleeper(&self) -> &Sleeper {
        match &self.shared().wakeup {
            Wakeup::Sleeper(sleeper) => sleeper,
            Wakeup::Driver(_) => unreachable!("the runtime does not drive a sidecar's rings"),
        }
    }

    /// Whether the read on the worker's eventfd is still with the kernel.
    pub(super) fn awaits_wake(&self) -> bool {
        matches!(&self.driver, Driver::Reactor(seat) if seat.wake_pending.get())
    }

    /// Handles the completion of the read on the worker's eventfd.
    pub(super) fn woken(&self) {
        self.seat().wake_pending.set(false);
        if !self.stopping.get() {
            self.listen_for_wake();
        }
    }

    /// Queues the read that a write to the worker's eventfd completes.
    fn listen_for_wake(&self) {
        let seat = self.seat();
        seat.wake_pending.set(true);
        let wake = types::Fd(self.sleeper().eventfd.as_raw_fd());
        let entry = opcode::Read::new(wake, seat.woken.get().cast(), 8)
            .build()
            .user_data(WAKE);
        if let Err(error) = self.push(&entry) {
            // Nothing could wake the worker from its ring again.
            panic!("io_uring_enter failed: {error}");
        }
    }

    /// Starts a watch that a thread without a ring asked for under the name
    /// `remote_id`.
    pub(super) fn watch_remote(
        &self,
        remote_id: u64,
        file: OwnedFd,
        events: u32,
        readiness: Readiness,
    ) {
        let token = self.watch(file, events, readiness, Some(remote_id));
        if self.seat().watches.borrow().entries[key_of(token)]
            .1
            .is_some()
        {
            self.seat()
                .remote_watches
                .borrow_mut()
                .insert(remote_id, token);
        }
    }

    /// Ends the watch that a thread without a ring asked for under the name
    /// `remote_id`, if it is still there.
    pub(super) fn unwatch_remote(&self, remote_id: u64) {
        let existing = self.seat().remote_watches.borrow_mut().remove(&remote_id);
        if let Some(token) = existing {
            self.unwatch(token);
        }
    }

    /// Has the ring watch `file` for `events`, reporting to `readiness`.
    /// Returns the token of the watch.
    fn watch(
        &self,
        file: OwnedFd,
        events: u32,
        readiness: Readiness,
        remote_id: Option<u64>,
    ) -> u64 {
        let token = {
            let mut watches = self.seat().watches.borrow_mut();
            let index = watches.vacant.pop().unwrap_or_else(|| {
                let index = u32::try_from(watches.entries.len())
                    .ok()
                    .filter(|&index| u64::from(index) <= INDEX)
                    .expect("more files registered than a token can number");
                watches.entries.push((0, None));
                index
            });
            let (generation, entry) = &mut watches.entries[index as usize];
            *entry = Some(Watch {
                file: Some(file),
                events,
                readiness,
                remote_id,
                ended: false,
            });
            token_of(*generation, index) | WATCH
        };
        self.poll(token);
        token
    }

    /// Queues the poll of the watch `token`. If that fails, the watch is
    /// over, and whoever waits on the file is told.
    fn poll(&self, token: u64) {
        let entry = {
            let watches = self.seat().watches.borrow();
            let (_, watch) = &watches.entries[key_of(token)];
            let watch = watch.as_ref().expect("a watch that is in place");
            let file = watch.file.as_ref().expect("a watch that has not ended");
            opcode::PollAdd::new(types::Fd(file.as_raw_fd()), watch.events)
                .multi(true)
                .build()
                .user_data(token)
        };
        if self.push(&entry).is_err() {
            let watch = self.unlist(token);
            let seat = self.seat();
            seat.reports
                .borrow_mut()
                .push((watch.readiness, Report::Failed));
            seat.revisit();
        }
    }

    /// Ends the watch `token`, if it is still there, and lets go of its
    /// file before returning.
    ///
    /// The owner of a socket expects closing it to take effect at once: the
    /// peer sees the end of the stream, and a listener's port is free to
    /// bind again. For that the worker's own descriptor has to go, and so
    /// does the kernel's hold on the file through the poll, which lasts
    /// until the removal has been submitted.
    pub(super) fn unwatch(&self, token: u64) {
        let file = {
            let mut watches = self.seat().watches.borrow_mut();
            match watches.entries.get_mut(key_of(token)) {
                Some((generation, Some(watch))) if *generation == generation_of(token) => {
                    watch.ended = true;
                    watch.file.take()
                }
                _ => None,
            }
        };
        if file.is_some() {
            // A cancel, not a poll removal: the removal gives up with
            // EALREADY on a poll that has a report on its way, which then
            // stays for as long as the file does, and keeps the file open.
            // A cancel marks the poll, and the report ends it.
            let entry = opcode::AsyncCancel::new(token).build().user_data(DETACHED);
            // If this cannot be queued, the poll lasts until the file itself
            // is done for.
            if self.push(&entry).is_ok() {
                self.enter();
            }
        }
    }

    /// Takes the watch `token` out of the table, making room for another.
    fn unlist(&self, token: u64) -> Watch {
        let watch = {
            let mut watches = self.seat().watches.borrow_mut();
            let (generation, entry) = &mut watches.entries[key_of(token)];
            *generation = generation.wrapping_add(1) & (WATCH_GEN_MASK as u32);
            let watch = entry.take().expect("a watch that is in place");
            watches.vacant.push(key_of(token) as u32);
            watch
        };
        if let Some(remote_id) = watch.remote_id {
            self.seat().remote_watches.borrow_mut().remove(&remote_id);
        }
        watch
    }

    /// Handles a completion of the poll of the watch `token`.
    pub(super) fn watched(&self, token: u64, result: i32, flags: u32) {
        let (report, ended) = {
            let watches = self.seat().watches.borrow();
            let (generation, watch) = &watches.entries[key_of(token)];
            debug_assert_eq!(*generation, generation_of(token));
            let watch = watch.as_ref().expect("a watch that is in place");
            let report = match result {
                _ if watch.ended => None,
                0.. => Some(Report::Ready(ready(result as u32))),
                _ => Some(Report::Failed),
            };
            let report = report.map(|report| (watch.readiness.clone(), report));
            (report, watch.ended || result < 0)
        };
        self.seat().reports.borrow_mut().extend(report);
        if cqueue::more(flags) {
            return;
        }
        // The kernel ends a multishot poll of its own accord now and then.
        // A new one reports whatever happened in between as it starts.
        match ended {
            true => drop(self.unlist(token)),
            false => self.poll(token),
        }
    }

    /// Reaps ready completions on a busy worker between full maintenance
    /// looks, without submitting pending SQEs or touching remote queues when
    /// nothing is ready or completion throttling is active.
    fn poll_completions(&self) {
        if self.seat().fast_reap_paused.get() {
            return;
        }
        let pending_cqes = !self.pending_cqes.borrow().is_empty();
        let (cq_nonempty, sq_empty, kernel_ready) = {
            let ring = self.ring.borrow();
            // SAFETY: the ring is only accessed from this thread, and no
            // other handle to it is alive here.
            let sq = unsafe { ring.submission_shared() };
            let cq = unsafe { ring.completion_shared() };
            (
                !cq.is_empty(),
                sq.is_empty(),
                sq.taskrun() || sq.cq_overflow(),
            )
        };
        let disk_ready = self.disk.as_ref().is_some_and(|disk| {
            let disk = disk.borrow();
            // SAFETY: as above. The kernel thread only reads the submission
            // queue and writes the completion queue.
            !unsafe { disk.completion_shared() }.is_empty()
                || unsafe { disk.submission_shared() }.cq_overflow()
        });
        if !pending_cqes && !cq_nonempty && !(sq_empty && kernel_ready) && !disk_ready {
            return;
        }
        // Only enter when the submission queue is empty so active direct
        // io_uring traffic keeps its full maintenance-window SQE batches.
        if sq_empty && kernel_ready {
            self.enter();
        }
        if disk_ready {
            self.kick_disk();
        }
        self.reap();
        // Flush any re-arm SQE that `reap` itself queued (such as a multishot
        // poll or wake read) when we were not batching user submissions.
        if sq_empty {
            self.enter();
        }
    }

    /// Has a worker that still has tasks to run pass on what they queued,
    /// and take completions in unless the last ones gave it enough to do.
    /// See [`Seat::reaped`].
    fn look(&self) {
        let seat = self.seat();
        if self.cq_overflowed() || !self.pending_cqes.borrow().is_empty() {
            seat.reset_throttle();
            self.turn();
            return;
        }
        let Some(left) = seat.submit_only_looks.get().checked_sub(1) else {
            seat.fast_reap_paused.set(false);
            self.turn();
            seat.window_woken.set(0);
            return;
        };
        seat.submit_only_looks.set(left);
        self.take_remote();
        self.enter();
        self.kick_disk();
    }

    /// Wakes one sleeping sibling so it can take over timekeeper duty when
    /// this worker exits park while timers remain pending.
    ///
    /// Pairs with `park` via `SeqCst` total order: a sibling marks `ASLEEP`
    /// before attempting the `timekeeper` CAS, while this worker clears
    /// `timekeeper` to `0` before scanning `is_asleep()`, so a sibling either
    /// wins `timekeeper` itself or is seen here and woken to re-park with the
    /// timer timeout.
    fn hand_off_timekeeper(&self) {
        let workers = self.multiring.workers();
        if workers.len() <= 1 {
            return;
        }
        for offset in 1..workers.len() {
            let idx = (self.index + offset) % workers.len();
            if let Wakeup::Sleeper(sleeper) = &workers[idx].wakeup
                && sleeper.is_asleep()
            {
                sleeper.wake();
                return;
            }
        }
    }

    /// Puts the worker to sleep in its ring until a completion comes in,
    /// another thread wakes it, or its time is up. Under [`ParkMode::Poll`],
    /// the worker is busy and only looks at its ring.
    ///
    /// Returns whether this worker held the shared timer-keeping role while
    /// parked, so Tokio's `HadDriver` accounting reflects timer handoff
    /// accurately.
    fn park(&self, mode: ParkMode, timers: &Timers<'_>) -> bool {
        let limit = match mode {
            ParkMode::Poll => {
                self.look();
                return false;
            }
            ParkMode::Park(limit) => limit,
        };
        self.seat().reset_throttle();
        // Tasks that this woke have to run before the worker may sleep.
        let delivered = self.turn();
        if delivered || self.seat().revisit.take() {
            return false;
        }

        let sleep = &self.sleeper().state;
        let asleep = sleep.compare_exchange(AWAKE, ASLEEP, Ordering::SeqCst, Ordering::SeqCst);
        if asleep.is_ok() {
            // One sleeping worker wakes for the timers, the first to get
            // there. Publish `timekeeper` with `SeqCst` *before* calling
            // `timers.next_timeout()` so any concurrent timer insert either
            // wakes us or is observed here.
            let multiring = &*self.multiring;
            let keeper = multiring
                .timekeeper
                .compare_exchange(0, self.index + 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok();
            let timeout = if keeper {
                match (limit, timers.next_timeout()) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (Some(a), None) | (None, Some(a)) => Some(a),
                    (None, None) => None,
                }
            } else {
                limit
            };
            if timeout != Some(Duration::ZERO) {
                self.wait(timeout);
            }
            if keeper {
                multiring.timekeeper.store(0, Ordering::SeqCst);
                if timers.next_timeout().is_some() {
                    self.hand_off_timekeeper();
                }
            }
            sleep.store(AWAKE, Ordering::SeqCst);
            self.turn();
            keeper
        } else {
            // Told to wake up before it slept.
            sleep.store(AWAKE, Ordering::SeqCst);
            false
        }
    }
}

fn direct_watch_token(worker: usize, cqe_token: u64) -> RegistrationToken {
    let generation = u64::from(generation_of(cqe_token)) & WATCH_GEN_MASK;
    let idx = cqe_token & INDEX;
    RegistrationToken(((worker as u64 & TOKEN_WORKER_MASK) << 48) | (generation << 30) | idx)
}

fn cqe_token_from_direct(raw: u64) -> u64 {
    let generation = ((raw >> 30) & WATCH_GEN_MASK) as u32;
    let idx = (raw & INDEX) as u32;
    token_of(generation, idx) | WATCH
}

fn remote_watch_token(worker: usize, remote_id: u64) -> RegistrationToken {
    RegistrationToken(
        REMOTE_WATCH_BIT
            | ((worker as u64 & TOKEN_WORKER_MASK) << 48)
            | (remote_id & REMOTE_ID_MASK),
    )
}

/// The poll events that tell about `interest`. Errors and hang-ups are
/// reported whatever is asked for.
fn poll_events(interest: Interest) -> u32 {
    let mut events = 0;
    if interest.is_readable() {
        events |= libc::POLLIN | libc::POLLRDHUP;
    }
    if interest.is_writable() {
        events |= libc::POLLOUT;
    }
    if interest.is_priority() {
        events |= libc::POLLPRI;
    }
    events as u32
}

/// What a poll that reported `events` says its file is ready for. The same
/// reading as that of tokio's own driver.
fn ready(events: u32) -> Ready {
    let has = |event: libc::c_short| events & event as u32 != 0;
    let mut ready = Ready::EMPTY;
    if has(libc::POLLIN) {
        ready |= Ready::READABLE;
    }
    if has(libc::POLLOUT) {
        ready |= Ready::WRITABLE;
    }
    if has(libc::POLLHUP) || has(libc::POLLIN) && has(libc::POLLRDHUP) {
        ready |= Ready::READ_CLOSED;
    }
    if has(libc::POLLHUP) || has(libc::POLLERR) && (has(libc::POLLOUT) || !has(libc::POLLIN)) {
        ready |= Ready::WRITE_CLOSED;
    }
    if has(libc::POLLERR) {
        ready |= Ready::ERROR;
    }
    if has(libc::POLLPRI) {
        ready |= Ready::PRIORITY;
    }
    ready
}
