//! Reactor mode: the multiring is the runtime's I/O driver. Workers sleep in
//! their rings, and the rings watch the runtime's own I/O resources.

use std::os::fd::BorrowedFd;

use tokio::io::Interest;
use tokio::runtime::reactor::{ParkMode, RegistrationToken, Timers};

use super::*;

impl Reactor for Inner {
    /// Has a ring watch the file: the current worker's if this thread has
    /// one, so that a connection is watched where it is used, otherwise the
    /// next in rotation.
    fn register(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
    ) -> io::Result<(Readiness, RegistrationToken)> {
        // The caller may close its descriptor at any time, and the number
        // may then name another file.
        let file = fd.try_clone_to_owned()?;
        let events = poll_events(interest);
        let readiness = Readiness::new();

        let token = match self.local() {
            Some(worker) => {
                let cqe_token = worker.watch(file, events, readiness.clone());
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
                    let existing = worker.remote_watches.borrow_mut().remove(&remote_id);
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
        true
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
            local.turn();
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
}

impl Worker {
    /// Queues the read that a write to the worker's eventfd completes.
    pub(super) fn listen_for_wake(&self) {
        self.wake_pending.set(true);
        let wake = types::Fd(self.shared().wake.as_raw_fd());
        let entry = opcode::Read::new(wake, self.woken.get().cast(), 8)
            .build()
            .user_data(WAKE);
        if let Err(error) = self.push(&entry) {
            // Nothing could wake the worker from its ring again.
            panic!("io_uring_enter failed: {error}");
        }
    }

    /// Has the ring watch `file` for `events`, reporting to `readiness`.
    /// Returns the token of the watch.
    pub(super) fn watch(&self, file: OwnedFd, events: u32, readiness: Readiness) -> u64 {
        let token = {
            let mut watches = self.watches.borrow_mut();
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
                file,
                events,
                readiness,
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
            let watches = self.watches.borrow();
            let (_, watch) = &watches.entries[key_of(token)];
            let watch = watch.as_ref().expect("a watch that is in place");
            opcode::PollAdd::new(types::Fd(watch.file.as_raw_fd()), watch.events)
                .multi(true)
                .build()
                .user_data(token)
        };
        if self.push(&entry).is_err() {
            let watch = self.unlist(token);
            self.reports
                .borrow_mut()
                .push((watch.readiness, Report::Failed));
            self.revisit.set(true);
        }
    }

    /// Ends the watch `token`, if it is still there.
    pub(super) fn unwatch(&self, token: u64) {
        let watching = {
            let mut watches = self.watches.borrow_mut();
            match watches.entries.get_mut(key_of(token)) {
                Some((generation, Some(watch))) if *generation == generation_of(token) => {
                    watch.ended = true;
                    true
                }
                _ => false,
            }
        };
        if watching {
            let entry = opcode::PollRemove::new(token).build().user_data(DETACHED);
            // If this cannot be queued, the poll and the worker's descriptor
            // for the file last until the file itself is done for.
            let _ = self.push(&entry);
        }
    }

    /// Takes the watch `token` out of the table, making room for another.
    fn unlist(&self, token: u64) -> Watch {
        let mut watches = self.watches.borrow_mut();
        let (generation, entry) = &mut watches.entries[key_of(token)];
        *generation = generation.wrapping_add(1) & (WATCH_GEN_MASK as u32);
        let watch = entry.take().expect("a watch that is in place");
        watches.vacant.push(key_of(token) as u32);
        watch
    }

    /// Handles a completion of the poll of the watch `token`.
    pub(super) fn watched(&self, token: u64, result: i32, flags: u32) {
        let (report, ended) = {
            let watches = self.watches.borrow();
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
        self.reports.borrow_mut().extend(report);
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

    /// Has a worker that still has tasks to run pass on what they queued,
    /// and every so often take completions in. See [`LOOKS_PER_REAP`].
    fn look(&self) {
        let looks = self.looks.get() + 1;
        if looks >= LOOKS_PER_REAP {
            self.turn();
            return;
        }
        self.looks.set(looks);
        self.take_remote();
        self.enter();
        self.kick_disk();
    }

    /// Puts the worker to sleep in its ring until a completion comes in,
    /// another thread wakes it, or its time is up. Under [`ParkMode::Poll`],
    /// the worker is busy and only looks at its ring.
    fn park(&self, mode: ParkMode, timers: &Timers<'_>) {
        let limit = match mode {
            ParkMode::Poll => return self.look(),
            ParkMode::Park(limit) => limit,
        };
        // Tasks that this woke have to run before the worker may sleep.
        let delivered = self.turn();
        if delivered || self.revisit.take() {
            return;
        }

        let shared = self.shared();
        let asleep =
            shared
                .sleep
                .compare_exchange(AWAKE, ASLEEP, Ordering::SeqCst, Ordering::SeqCst);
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
            }
            shared.sleep.store(AWAKE, Ordering::SeqCst);
            self.turn();
        } else {
            // Told to wake up before it slept.
            shared.sleep.store(AWAKE, Ordering::SeqCst);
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
