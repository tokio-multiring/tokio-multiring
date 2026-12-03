# tokio-multiring, multiring-s3 and s3-axum

Three crates in one workspace:

- **`tokio-multiring`** (repo root): an io_uring reactor that drives a tokio
  runtime in place of tokio's own I/O driver, one ring per worker. Workers
  sleep in their rings, tokio's sockets are watched by them, and the crate's
  own operations go straight onto them. Operation futures are `Send`; buffers
  and descriptors move into an operation and come back with its result.
- **`multiring-s3`** (`s3/`): hand-rolled S3-style object server built on it,
  speaking HTTP through the server half of ureq-proto. Kept as the zero-overhead
  reference baseline.
- **`axum-ureq`** is no longer here: the server that runs an `axum::Router`
  over `ureq-proto` lives at `https://github.com/tokio-multiring/axum-ureq`
  (checkout `~/axum-ureq`), generic over a `Transport`. This crate's
  `axum-ureq` feature provides `MultiRingTransport` (`src/axum_transport.rs`),
  which gives its handlers registered buffers, coalesced head+body vectored
  sends, and `send_zc_vectored`. axum-ureq's tests are a crate generic over
  the transport (`axum-ureq-conformance`), and `tests/axum_transport.rs` runs
  them on `MultiRingTransport`. axum-ureq itself builds and tests on stock
  Tokio and knows nothing of this repository.
- **`s3-axum`** (`s3-axum/`): unified Axum S3 app (one `axum::Router`,
  middleware, `ListBuckets`/`ListObjectsV2`, optional AWS SigV4 + `aws-chunked`)
  running on **three** runtimes/backends: `--runtime multiring` (`tokio-multiring`
  + `axum-ureq`, interrupt-driven `io_uring`, no IOPOLL threads),
  `--runtime tokio` (standard Tokio mio/epoll + `axum::serve`/Hyper +
  `spawn_blocking`), and `--runtime tokio-uring` (mainline Tokio's experimental
  `io-uring` `tokio::fs` + `axum::serve`/Hyper). All three share the exact same
  on-disk striped format and interoperate directly.

The repository lives at `https://github.com/tokio-multiring/tokio-multiring`
(`main` branch). Work in small, focused commits. The old pre-reactor-driver
history is kept locally on `legacy/sidecar-beside` and `io-driver`.

## Build and test

```sh
export PATH="$HOME/.cargo/bin:$PATH"
cargo build --offline --workspace
cargo test --offline --workspace
cargo fmt --all --check
cargo clippy --offline --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="--cfg tokio_unstable -D warnings" cargo doc --offline --workspace --no-deps
```

- Always pass `--offline` on lounas: cargo hangs on its network check in the
  sandbox. Fetching a new dependency needs one `cargo fetch` without it.
- `--cfg tokio_unstable` comes from `.cargo/config.toml`. rustdoc needs it in
  `RUSTDOCFLAGS` as shown.
- Run all of the above before publishing changes.
- The root crate's tests that do not depend on how the rings are driven build
  their runtime through `tests/support`. `MULTIRING_MODE=sidecar cargo test
  --offline -p tokio-multiring` runs them with the rings as a sidecar. Run
  both. `tests/runtime.rs` is reactor mode only, `tests/sidecar.rs` sidecar
  only.
- Concurrency bugs here have shown up at rates near 1 in 100. Before calling
  such a change verified, loop the affected test binaries (they are in
  `target/{debug,release}/deps/`) at least 30 times in both profiles. A new
  test for a race should be shown to fail when the fix is removed.
- The integration tests write under `target/tmp/` and do not clean up.
- `tests/disk.rs` uses a file by default. `MULTIRING_SCRATCH_DEVICE=/dev/...`
  points it at a block device, whose first blocks it **overwrites**.

## Dependencies that are not from crates.io

| Crate | Source | Why |
|---|---|---|
| tokio | `https://github.com/tokio-multiring/tokio`, branch `io-reactor-wl` (`io-reactor` merged with `local-worker-v3` `ff2d7368`; `[patch.crates-io]` unifies axum/hyper-util onto it) | the reactor seam (`runtime::reactor::Reactor`, `Builder::io_reactor`) and upgraded worker-local tasks (`spawn_worker_local`, `run_on_each_worker`, `run_on_any_worker`, `worker_local_queue_interval`); uses stock crates.io `mio` |
| axum-ureq, axum-ureq-conformance | `https://github.com/tokio-multiring/axum-ureq`, branch `main` | HTTP/1.1 server for axum Routers, and its transport tests (dev-dependency); `Cargo.lock` pins their revision, `cargo update -p axum-ureq` moves it |
| axum-core | Vendored 0.5.6 | `Body::downcast_ref`, which axum-ureq's direct bodies need (tokio-rs/axum issue 4022) |
| ureq-proto | `https://github.com/tokio-multiring/ureq-proto`, branch `server-split`: `algesten/ureq-proto` `main` (unreleased past 0.7.1) + one commit, the request/response split. The same source axum-ureq uses, so the workspace builds one copy | server state machine with HTTP/1.0 framing, strict transfer-encoding, any-final-status `Send100::reject`, chunked finish capacity check, and the request/response split |

## Layout

```
src/multiring.rs          MultiRing, per-worker `Worker`, slots, the turn loop, reaping, disk rings, shutdown: all that both modes share
src/multiring/reactor.rs  reactor mode (`MultiRing::install`): the `Reactor` impl for tokio, sleeping in the ring, watches for tokio's sockets
src/multiring/sidecar.rs  sidecar mode (`MultiRing::sidecar`): the per-worker driver task, woken by its worker's tasks and through tokio's own driver
src/landing.rs   arbitration between a future and the reactor (read its module docs first)
src/op.rs        Operation enum (one variant per kind of I/O), Op future, Completion
src/ops.rs       the public operations on MultiRing
src/buffers.rs   BufferPool, FixedBuf
src/net.rs       TcpListener, TcpStream: sockets in the mode the rings need
src/axum_transport.rs  MultiRingTransport: axum-ureq's Transport over MultiRing (feature `axum-ureq`)
src/plan.rs      Plan: which CPU each runtime thread runs on
examples/disk_bench.rs   raw block-device benchmark (destructive, see below)
examples/echo_server.rs  TCP echo server for outside load generators

s3/src/api.rs    one HTTP exchange: routing, upload and download paths
s3/src/store.rs  objects on disk, commit protocol
s3/src/stripe.rs layout of an object over drives, header format (pure, model-tested)
s3/src/conn.rs   buffered connection, lingering close
s3/src/name.rs   bucket rules, key -> file name, placement hash
s3/src/join.rs   join_all, and Started (poll once now, finish later)
s3/src/main.rs   the binary and its flags
s3/examples/load.rs      HTTP load generator

s3-axum/src/app.rs            unified Axum S3 Router, handlers, ListBuckets/ListObjectsV2, request-id/timing/SigV4 middleware
s3-axum/src/sigv4.rs          AWS4-HMAC-SHA256 verification and streaming aws-chunked decoder (signed & unsigned, trailers)
s3-axum/src/multiring_store.rs  io_uring O_DIRECT store (inline small GET, single-write small PUT, statx overwrite fast path)
s3-axum/src/tokio_store.rs       standard Tokio spawn_blocking store (same striped layout; buffered or --direct)
s3-axum/src/tokio_uring_store.rs mainline Tokio io-uring tokio::fs store (single shared ring behind epoll)
s3-axum/src/main.rs              CLI launching --runtime multiring|tokio|tokio-uring
```

## Design decisions (settled with Louis; do not relitigate)

**MultiRing**

- `MultiRing` is the runtime's I/O reactor (Louis, 2026-11-20): it
  implements `tokio::runtime::reactor::Reactor`, and `MultiRing::install` puts
  it on a runtime builder. Tokio's own mio/epoll driver is not constructed, so
  there is no epoll and `tokio::signal` and `tokio::process` panic on such a
  runtime.
- The same rings can run beside tokio's own driver instead (Louis,
  2026-11-23): `MultiRing::sidecar(config).await` on a running runtime. It
  is the pre-seam architecture, kept as a second mode because it needs only
  the worker-local APIs and so shows what the seam adds. Tokio keeps epoll
  for sleeping and for its sockets. Each worker has a worker-local task
  that drives its ring, woken by the worker's tasks when they queue
  operations and by tokio's driver when the ring's descriptor is readable.
  There is no before-steal hook: the fork runs worker-local tasks when a
  worker runs out of other work (the moment the hook ran) and every so many
  tasks on a busy worker, which the hook never covered. With the hook, a
  worker that never idled left its last operations queued for good, one
  run in ten of `busy_worker_still_flushes`. What differs between
  the modes is in `src/multiring/{reactor,sidecar}.rs`; the rest is shared.
  The bullets below about sleeping, watches and flushing describe reactor
  mode.
- One ring per worker, and each worker sleeps in its own
  (`io_uring_enter` with a wait). Another thread wakes it by writing to the
  worker's eventfd, which a read on the ring is waiting on. One sleeping
  worker at a time, the "timekeeper", sleeps only until the next timer.
- Tokio's sockets are watched by a multishot poll on the ring of the worker
  that registers them. A thread without a ring hands the request to a worker
  in rotation.
- Rings are flushed from `Reactor::before_steal` (leaving
  `Builder::on_before_steal` free for callers), when a worker goes to sleep,
  and when the runtime has a busy worker look at its ring (`ParkMode::Poll`,
  every 61 tasks by default). A busy worker submits at every look, and
  takes completions in at a look unless the last ones it took in woke many
  tasks: one look is skipped for every 32 tasks woken, three at most
  (`Seat::reaped`). Handing a worker more tasks at every look than it gets
  through keeps its queue from ever emptying, and tokio then starves its
  shared queue: a 54 ms 99th percentile at 2048 connections with stealing,
  against 5 ms. Between full maintenance looks, tokio calls
  `Reactor::poll_completions` on the self-tuned `global_queue_interval`
  cadence (~200 µs target) so slow tasks (such as thousands of contended
  timers) do not hold ready socket completions for an entire 61-task window;
  when throttling is not active, `Worker::poll_completions` checks the ring
  in userspace and reaps ready completions without breaking SQE batching,
  accumulating woken counts across the window so completion floods still
  trip throttling. Neither the operations in flight nor the files watched
  work as the measure: both read low on a saturated worker and high on
  one that holds idle connections.
- Rings are `SINGLE_ISSUER | COOP_TASKRUN | TASKRUN_FLAG`, created disabled
  when the runtime is built and enabled by the worker's thread as it
  starts. `DEFER_TASKRUN` was measured against it (2026-11-20, echo on
  loopback, 8 workers, 1 to 2048 connections, 256 B and 16 KiB): within
  2% on throughput, tail and CPU in every cell, so it buys nothing here and
  is not used. Gotcha for anyone retrying it: deferred completions only
  become visible to an enter that carries `GETEVENTS`, which the io-uring
  crate adds only when the ring's `TASKRUN_FLAG` is set; without that flag a
  busy worker sees its completions only when it goes to sleep, and the 99th
  percentile goes from 1 ms to 15 to 35 ms.
- A ring belongs to the thread its worker started on, so the runtime must be
  multi-threaded and must not use `block_in_place` (enforced via
  `Reactor::allow_block_in_place() -> false`). Both fail with a panic that
  says so.
- The reactor alone owns the in-flight slots and writes each result straight
  into the pinned future. Drop versus delivery is decided by one atomic word
  per slot (`landing.rs`). A mutex-shared slab and tokio's oneshot were both
  tried and rejected.
- Polled disk rings: one `IOPOLL | SQPOLL` ring per worker, attached with
  `ATTACH_WQ` to one kernel thread per domain of the `Plan`. `O_DIRECT` only.
- Threads are pinned from an upfront `Plan`. `Plan::build` pins each worker
  from a task that runs on it. Pinning by arrival order in `on_thread_start`
  is wrong: tokio starts workers through its blocking pool, and a blocking
  thread can end up running a worker.
- Zero-copy sends complete twice. The reactor keeps the operation in its slot
  between the result and the kernel's release notice, and the caller gets a
  `Reclaim` that yields the buffers after the second.

**Server**

- Several `--root`s means the server stripes objects itself: 128 KiB units
  dealt to the drives in turn, one file per drive. The first part is the file
  named after the key, on the drive `fnv1a("bucket/file") % drives`. It starts
  with a 4096-byte header (magic `sidecar1`, drive count, unit, size, mtime,
  128-bit id) and is renamed into place last: that rename is the commit.
  Other parts are `.part-<id>-<n>`.
- Roots, their order and the unit are part of the on-disk format. A mismatch
  is refused by the header check.
- A transfer moves in rounds: one buffer per drive, one read or write per
  drive issued together, one vectored send or receive on the socket.
- A transfer keeps up to `--window` rounds going (read-ahead on GET,
  write-behind on PUT). It waits for one round's buffers and takes more only
  while more than half the pool is free.
- Downloads to non-loopback clients are zero-copy. Buffers of a sent round
  are reused only once the client has acknowledged it, which bounds what a
  connection can pin to its window.

## Rules that are easy to break

- **In sidecar mode, nothing submits for a worker that goes to sleep.** It
  sleeps in tokio's driver, not in its ring. Whatever a turn queues itself
  (the disk ring's poll being re-armed while reaping, say) has to be
  submitted before the turn's caller returns: `Worker::turn_and_flush`. A
  disk completion that never woke its worker, once in ten runs, came from
  this.
- **An SQE may point at heap memory an operation owns, never at the
  `Operation` value itself.** Slots move when the slot vector grows.
- **Never take a pool buffer while holding one.** Take all you need at once
  with `acquire_many`, or use `try_acquire_many`. Take a scratch buffer
  before a commit lock, not under it. Two deadlocks came from this.
- **Wakers, buffer drops and readiness reports run foreign code.** Call them
  with no `RefCell` borrow or lock held (see `Worker::deliver`).
- **A worker must not sleep on work it has just made.** A turn that
  delivered a completion has woken a task. `Worker::park` returns then, and
  when `revisit` is set.
- **Sockets for the crate's own operations must be in blocking mode.**
  io_uring returns `EAGAIN` at once on `O_NONBLOCK` descriptors. Sockets from
  `std` are fine, tokio's are not: those are for tokio's own methods, which
  work on this runtime too.
- **A direct read must not ask for much more than the file holds.** The
  kernel zeroes the rest of the request first. Pass a `limit`.
- **Zero-copy with registered buffers only on ordinary pages.** On huge pages
  Linux (through 7.0 at least) charges each region to the socket as if it
  began at the start of the huge page, and sends crawl at a twentieth of the
  speed. `send_zc_vectored` already picks: registered for
  `BufferPool::without_huge_pages`, pinned per send otherwise. Notes and a
  verified kernel patch are in `~/kzc-sendzc/`. Nothing is posted upstream.
- **Never run polled I/O through device-mapper striping.** A polled request
  that crosses a dm-stripe boundary oopses the kernel (NULL dereference in
  `nvme_mpath_start_request`, 7.0.0-43). md raid does not pass polling at
  all. This is why the server stripes on its own.

## Running the server on lounas

The two demo drives are the 480 GiB namespaces of the two PM9A3s, each with
its own XFS. They are **not in fstab**; after a reboot:

```sh
sudo mount -o noatime LABEL=s3-d0 /srv/sidecar-s3/d0
sudo mount -o noatime LABEL=s3-d1 /srv/sidecar-s3/d1
```

Mount by label. NVMe device names shift between boots on this machine, so
identify a drive by serial (`S63UNG0T545456`, `S63UNG0T544890`) and size,
never by `nvmeXnY`. The other namespace on each drive is half of md0
(`/data/bio`, family data).

```sh
target/release/multiring-s3 --root /srv/sidecar-s3/d0 --root /srv/sidecar-s3/d1 \
    --listen 127.0.0.1:19000 --domains 4 [--polled] [--zero-copy never|remote|always]
```

- The server has no authentication. Bind it to loopback, or to `10.0.0.1`
  (the point-to-point 100G link to lourip) for a test, and stop it after.
- `nvme.poll_queues=8` is on the kernel command line, which `--polled` needs.
- The memlock limit is unlimited for louis (limits.d and the bot shepherd
  unit), which pools of 8 MiB and more need.

## Benchmarks

```sh
# object load, from this machine or another (copy the binary over)
ADDR=127.0.0.1:19000 MODE=prepare|get|put|verify SIZE=16777216 COUNT=8 CONNS=32 SECONDS=10 WARMUP=2 \
    taskset -c 8-15,24-31 target/release/examples/load
```

- `get` fetches objects named by connection and index, so run `prepare` first
  with the **same** `SIZE`, `CONNS` and `COUNT`. `prepare` and `verify` visit
  every key once; `get` and `put` are timed runs with untimed warm-up. GET
  verifies payload bytes by default (`VERIFY=0` disables that client cost).
- Pin the load generator away from the server's workers. Over loopback the
  client is the bottleneck above about 6 GiB/s.
- For a 100G run the client goes on lourip (power it on from the lab
  dashboard; ssh refuses logins for a minute after it answers ping).
- **`examples/disk_bench.rs` works on a raw block device and `MODE=fill`
  overwrites it.** The demo namespaces now hold filesystems, so do not point
  it at them without reformatting afterwards.

Historical reference numbers (single runs of 4 to 6 seconds, November 2026;
before baseline read-ahead/buffer reuse fixes, not current comparative results):

| Case | Result |
|---|---|
| Either drive alone, fio | 6.47 GiB/s at 1 MiB, 1.10M IOPS at 4 KiB |
| GET 16 MiB to lourip over 100G, zero-copy, 2 workers, 16 connections | 11.7 GiB/s, 100 Gbit/s on the wire, 1.4 process cores (2.3 whole machine) |
| Same with copied sends, 2 workers | 6.9 GiB/s at 2.0 cores |
| Same, zero-copy, 1 worker | 8.8 GiB/s at 1.0 core |
| One connection over 100G | 3.1 to 4.25 GiB/s, bound by the receiver's single RX core |
| PUT 16 MiB over 100G, 4 workers, 32 connections | 5.2 GiB/s at 2.2 cores |
| GET 16 MiB over loopback, 4 workers, 32 connections | 6.3 GiB/s (client-bound) |
| GET 4 KiB over loopback, 4 workers | 57k req/s, 73k with `--polled` |
| PUT 4 KiB over loopback, 4 workers | 8.7k req/s, 13.3k with `--polled` |

`--polled` raises no device interrupts and buys 10 to 25% on small objects,
nothing on large ones, at the cost of one spinning core per domain. One
kernel SQ thread tops out near 450k 4 KiB reads per second however many
workers share it.

Unified Axum S3 (`s3-axum`, same `axum::Router` + middleware, **zero IOPOLL threads**, `bench/run.py` 5 interleaved reps, `WARMUP=2`, `SECONDS=6`, `VERIFY=1`, store-wide buffer pools + `fallocate`, `--window 4 --write-window 1`, binary `GiB/s = mib_s / 1024`, November 2026):

| Case | `s3-axum` (`multiring`) | `s3-axum` (`multiring-sidecar`) | `s3-axum` (`tokio-uring`) | `s3-axum` (`tokio --direct`) | `s3-axum` (`tokio` buffered) |
|---|---|---|---|---|---|
| GET 16 MiB over 100G, 2w, 16c | **11.51 GiB/s** (100G wire), p99 25.3 ms, **1.18c** | 11.49 GiB/s, p99 28.3 ms, 1.31c | 2.64 GiB/s, p99 113 ms, 1.78c | 4.70 GiB/s, p99 86.4 ms, 1.98c | 3.82 GiB/s, p99 110 ms, 1.98c |
| GET 16 MiB over 100G, 1w, 16c | **8.56 GiB/s** (~74 Gbps), p99 33.2 ms, **0.99c** | 8.55 GiB/s, p99 34.4 ms, 0.99c | 1.72 GiB/s, p99 167 ms, 0.99c | 2.54 GiB/s, p99 129 ms, 0.99c | 2.20 GiB/s, p99 193 ms, 0.99c |
| GET 16 MiB over 100G, 4w, 32c | **11.47 GiB/s** (100G wire), p99 93.5 ms, **1.44c** | 11.45 GiB/s, p99 95.0 ms, 1.91c | 3.41 GiB/s, p99 183 ms, 2.60c | 8.91 GiB/s, p99 94.3 ms, 3.92c | 6.94 GiB/s, p99 135 ms, 3.93c |
| PUT 16 MiB over 100G, 4w, 32c | **6.12 GiB/s**, p50 75.3 ms, **3.39c** (`7.27 GiB/s`, `3.16c`, p99 99 ms at `512 KiB`) | 6.19 GiB/s, p50 74.4 ms, 3.38c (`7.40 GiB/s` at `512 KiB`) | 3.67 GiB/s, p99 195 ms, 3.81c | 5.75 GiB/s, p99 152 ms, 3.85c | 4.60 GiB/s, p99 195 ms, 3.83c |
| GET 4 KiB over 100G, 4w, 32c | **90.6k req/s**, p50 350 µs, p99 463 µs | 86.7k req/s, p50 363 µs, p99 534 µs | 34.0k req/s, p99 1.27 ms (page cache) | 42.4k req/s, p99 1.27 ms | 50.5k req/s, p99 1.07 ms (page cache) |
| PUT 4 KiB over 100G, 4w, 32c | **11.0k req/s**, p50 2.33 ms, p99 8.20 ms, 2.82c | 10.7k req/s, p50 2.54 ms, p99 7.32 ms, 2.77c | 7.87k req/s, p50 4.02 ms, p99 6.50 ms, 2.58c | 9.02k req/s, p50 3.24 ms, p99 8.48 ms, 2.94c | 8.78k req/s, p50 3.04 ms, p99 11.4 ms, 2.69c |
| PUT 4 KiB over loopback, 4w, 32c | **11.2k req/s**, p50 2.32 ms, p99 7.75 ms, 2.84c | — | 7.86k req/s, p50 4.02 ms, p99 6.42 ms, 2.56c | 9.18k req/s, p50 3.19 ms, p99 8.24 ms, 3.01c | 8.79k req/s, p50 3.09 ms, p99 10.9 ms, 2.74c |
| GET 4 KiB over loopback, 4w, 32c | **87.4k req/s**, p50 365 µs, p99 468 µs | — | 34.2k req/s, p99 1.27 ms (page cache) | 41.3k req/s, p99 1.32 ms | 49.2k req/s, p99 1.11 ms (page cache) |

## What the server does not do

- **Durability gap:** an object's data is synced before the 200, but the
  bucket directory is not synced after the rename. A crash right then can
  lose the newest version of a key.
- **No timeouts:** an idle or slow client holds a connection slot forever.
- **No listing** (ListObjectsV2), no multipart, no stored Content-Type or
  metadata.
- **No authentication** (SigV4), and no `aws-chunked` request bodies, so the
  AWS CLI and SDKs cannot talk to it. curl and plain HTTP clients can.
- **ETag is not MD5:** it is derived from the stored time and size.
- **No TLS.**
- **Uploads copy on receive.** Zero-copy receive is a different mechanism.

Suggested order: directory sync and timeouts, then listing, then
`aws-chunked` and SigV4.

## Open technical questions

- The reactor-owned slot design measured about 5% slower than the mutex slab
  it replaced on uncontended no-op round trips. Never profiled; no benchmark
  with contention exists.
- The arbiter in `landing.rs` has race tests and a ThreadSanitizer pass (with
  `race:tokio::runtime::io::` suppressed, those reports are tokio's), but no
  loom model.
- The reference numbers above are from `main`. On `io-driver`, an
  interleaved A/B over the 100G link (2026-11-20) put GET of 16 MiB objects
  at the same 11.8 GiB/s and 1.3 cores with 2 workers, the same 8.7 GiB/s
  with 1, and PUT within noise. The small-object rows are not remeasured.
  Echo numbers, against ringline and tokio, are in `~/sidecar-echo-bench`.
- Whether the timekeeper scheme costs anything under a timer-heavy load is
  untried.
- Three `io_uring_enter` calls per echo on one connection, to ringline's
  two, and it stays that way (measured 2026-11-20). bpftrace on the echo
  server split them: the hook submits the send, which completes on the
  spot; the hook submits the next recv; the park sleeps. The park's own turn
  almost never enters, so skipping it after the hook would save nothing.
  Tried instead: the hook and the pre-sleep step only take completions in,
  and the sleeping enter carries what is queued. That gave 2.0 enters per
  echo and no gain: one connection, 512 and 2048 (steal) within noise over
  9, 3 and 3 interleaved pairs; 64 connections 2 to 3% lower in 8 of 9
  pairs, because every send then costs a trip through tokio's park instead
  of waking its task from the hook. Data and scripts (`ab.sh`, `enters.bt`,
  `ab1.tsv`) are in `~/sidecar-echo-bench`; stacks need a build with
  `-C force-frame-pointers=yes` in `RUSTFLAGS`.
- Work handed to a busy worker by another thread (a cancel, a socket
  dropped elsewhere) waits for that worker's next look at its ring.
- Preallocating large uploads with `fallocate(mode=0)` lifts both `multiring`
  (+10%) and `tokio --direct` (+15%) and avoids `io-wq` punts on XFS, but
  multi-round write-behind (`--write-window 4`) still hurts `multiring` on XFS
  due to concurrent unwritten-extent conversions (`5.75` vs `6.12 GiB/s` at
  1 MiB; `7.27 GiB/s` at 512 KiB). `s3-axum` now defaults `--write-window` to 1
  while keeping GET read-ahead `--window` at 4.
- The 64 KiB threshold below which a round is copied instead of sent
  zero-copy is a guess, not a measurement.
- Small-object PUTs are bound by create, sync and rename per object. Not
  profiled.
- `BufferPool`'s free list is a mutex and a semaphore, not per-worker.
