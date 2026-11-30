# tokio-multiring

[![CI](https://github.com/tokio-multiring/tokio-multiring/actions/workflows/ci.yml/badge.svg)](https://github.com/tokio-multiring/tokio-multiring/actions/workflows/ci.yml)

Per-worker `io_uring` reactor driving a standard multi-threaded Tokio runtime — zero epoll and `Send` futures, with Tokio sockets and an Axum HTTP adapter.

## Why this exists

Most `io_uring` runtimes in Rust (`tokio-uring`, `monoio`, `compio`, `glommio`) adopt a separate, thread-per-core, `!Send` runtime model. That works well in isolation, but it splits the ecosystem: you give up Tokio's multi-threaded work-stealing scheduler, timers, `Send` futures, and drop-in compatibility with crates like `axum` and `tower`.

`tokio-multiring` takes the opposite approach. Using a pluggable `Reactor` seam in Tokio (`Builder::io_reactor`), it **replaces** Tokio's mio/epoll I/O driver directly:

- Every Tokio worker thread owns one `io_uring` ring (`SINGLE_ISSUER | COOP_TASKRUN | TASKRUN_FLAG`) and parks/sleeps directly inside `io_uring_enter`. Tokio's mio/epoll driver is never constructed.
- Standard Tokio sockets (`tokio::net`) continue to work transparently, watched via multishot poll on the workers' rings. Tokio timers stay with Tokio.
- Callers that want completion-based I/O — `O_DIRECT` files, pre-registered fixed buffers, vectored I/O, zero-copy `SEND_ZC`, and optional `IOPOLL | SQPOLL` disk rings — submit directly onto the same per-worker rings using ordinary **`Send` futures**. Buffers and file descriptors move into an operation and come back with its completion, so the kernel never holds pointers to memory the caller can drop.

The same rings can also run **beside** Tokio's own driver instead of replacing it (`MultiRing::sidecar`). That mode needs only the worker-local task APIs, not the reactor seam: Tokio keeps epoll for its sockets and for sleeping, and each worker has a worker-local task that submits to its ring and takes completions in. Everything built on a `MultiRing` runs unchanged in either mode, which makes the pair a direct measure of what the seam itself adds.

```rust
// As the runtime's I/O driver: no epoll, workers sleep in their rings.
let mut builder = tokio::runtime::Builder::new_multi_thread();
let multiring = MultiRing::install(&mut builder, config);
let runtime = builder.build()?;

// As a sidecar: Tokio keeps its own driver. Called on the running runtime.
let multiring = MultiRing::sidecar(config).await?;
```

To test this end-to-end against real HTTP workloads rather than echo microbenchmarks alone, the workspace also includes `multiring-axum` (serving unmodified `axum::Router`s over `tokio-multiring` and `ureq-proto`, using the vendored axum-core body API) and `s3-axum` (a single Axum S3 server that runs on `tokio-multiring`, standard Tokio/Hyper, or mainline Tokio's `io-uring` `tokio::fs` over the same on-disk format).

## Workspace crates

| Crate | Path | Description |
|---|---|---|
| **`tokio-multiring`** | `.` | Per-worker `io_uring` rings, as Tokio's I/O driver through the `Reactor` seam or as a sidecar to it, `Send` completion ops, `BufferPool`/`FixedBuf`, `Plan` CPU/L3 pinning, and optional polled disk rings. |
| **`multiring-axum`** | `multiring-axum/` | Serves any `axum::Router` (or compatible `tower_service::Service`) over `tokio-multiring` and `ureq-proto`. Standard extractors, responses, and Tower middleware work unmodified; handlers can opt into `DirectBody` (with transparent Hyper fallback) and `DirectResponse` / `DirectWrite` for registered buffers and `send_zc_vectored`. |
| **`multiring-s3`** | `s3/` | Hand-rolled striped S3-style object server built directly on `tokio-multiring` and `ureq-proto`, kept as a low-overhead reference baseline. |
| **`s3-axum`** | `s3-axum/` | Unified Axum S3 server (`ListBuckets`, `ListObjectsV2`, optional AWS SigV4 + `aws-chunked`, Tower middleware) selectable across `--runtime multiring`, `--runtime tokio`, and `--runtime tokio-uring`, interoperating on the exact same striped on-disk format. |

## Quick example

```rust
fn main() -> std::io::Result<()> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    let multiring = tokio_multiring::MultiRing::install(&mut builder, Default::default());
    let runtime = builder.build()?;

    runtime.block_on(async {
        tokio::spawn(async move { multiring.nop().await }).await?
    })
}
```

## Architecture highlights

- **Per-worker rings, no epoll:** Each worker thread enables its ring on startup and sleeps in `io_uring_enter`. Cross-thread wakeups write to the target worker's `eventfd` (watched by a read on its ring). One sleeping worker at a time acts as the "timekeeper" for Tokio's next timer deadline.
- **Balanced flushing under load:** Rings flush from `Reactor::before_steal` (leaving `Builder::on_before_steal` free for applications), before parking, and periodically during busy loops (`ParkMode::Poll`). Busy workers submit on every look but reap completions every fourth look so local work doesn't starve Tokio's global queue.
- **Lock-free completion handoff:** Each reactor owns its in-flight operation slots and writes completions directly into the pinned future. Races between future drop/cancellation and completion delivery are arbitrated by a single atomic word per slot (`src/landing.rs`).
- **Registered buffers & zero-copy sends:** `BufferPool` allocates page-aligned `FixedBuf`s registered across every worker ring. `send_zc_vectored` exposes two-stage completion via a `Reclaim` future so buffers are reused only after the kernel releases them, automatically using registered buffers on ordinary pages and per-send pinning on huge pages (working around a Linux `io_uring` huge-page `truesize` accounting bug).
- **CPU topology & polled disk rings:** `Plan::detect` groups CPUs by L3 cache domain and pins workers via worker-local startup tasks. With `Config::disk`, each worker also gets an `IOPOLL | SQPOLL` ring sharing one kernel SQ thread per L3 domain via `ATTACH_WQ`.

## Controlled benchmarks

Measured on `lounas` (16-core Zen 2 EPYC, 8 × 2-core L3 CCXs, Linux `7.0.0-43-generic`, two Samsung PM9A3 NVMe drives with XFS, ConnectX-5 100 GbE point-to-point to `lourip`) via [`bench/run.py`](bench/run.py): **5 randomized interleaved repetitions per suite**, `WARMUP=2`, `SECONDS=6`, `VERIFY=1` (client-side byte-for-byte payload verification on every GET), **zero IOPOLL threads** (`--polled` off).

Throughput is reported in binary **GiB/s** (`mib_s / 1024`; 100 GbE TCP payload line rate is `11.51 GiB/s` = `11,786 MiB/s` = `98.9 Gbps`). Values show **median (min–max)** across the 5 repetitions; `proc` is server process CPU cores and `mach` is whole-machine CPU cores on the server.

### End-to-end `s3-axum` (same `axum::Router` + middleware)

These compare complete application stacks (different HTTP engines, buffer ownership, and storage backends; see the controlled ablation below to isolate individual factors). All three stores use store-wide buffer pools (`256` chunk buffers + `256` inline buffers), `fallocate` preallocation on large uploads (`multiring` and `tokio`), GET read-ahead `--window 4`, and PUT `--write-window 1`. `tokio-uring` and `tokio` (buffered) serve 4 KiB GETs from the Linux page cache; `multiring`, `multiring-sidecar`, and `tokio --direct` read from NVMe via `O_DIRECT`.

| Workload | `multiring` | `multiring-sidecar` | `tokio-uring` | `tokio --direct` | `tokio` (buffered) |
|---|---|---|---|---|---|
| GET 16 MiB over 100G, 2w, 16c | **11.51 (11.50–11.51) GiB/s** (100G wire), p99 25.3 ms, **1.18c** (mach 2.97c) | 11.49 (11.48–11.51) GiB/s, p99 28.3 ms, 1.31c (mach 2.92c) | 2.64 (2.56–2.68) GiB/s, p99 113 ms, 1.78c (mach 2.08c) | 4.70 (4.63–4.74) GiB/s, p99 86.4 ms, 1.98c (mach 2.31c) | 3.82 (3.72–3.85) GiB/s, p99 110 ms, 1.98c (mach 2.51c) |
| GET 16 MiB over 100G, 1w, 16c | **8.56 (8.46–8.68) GiB/s** (~74 Gbps), p99 33.2 ms, **0.99c** (mach 1.30c) | 8.55 (8.55–8.60) GiB/s, p99 34.4 ms, 0.99c (mach 1.28c) | 1.72 (1.68–1.73) GiB/s, p99 167 ms, 0.99c (mach 1.36c) | 2.54 (2.51–2.56) GiB/s, p99 129 ms, 0.99c (mach 1.35c) | 2.20 (2.17–2.22) GiB/s, p99 193 ms, 0.99c (mach 1.26c) |
| GET 16 MiB over 100G, 4w, 32c | **11.47 (11.44–11.48) GiB/s** (100G wire), p99 93.5 ms, **1.44c** (mach 3.59c) | 11.45 (11.45–11.47) GiB/s, p99 95.0 ms, 1.91c (mach 3.94c) | 3.41 (3.36–3.42) GiB/s, p99 183 ms, 2.60c (mach 2.92c) | 8.91 (8.62–9.00) GiB/s, p99 94.3 ms, 3.92c (mach 4.34c) | 6.94 (6.83–6.95) GiB/s, p99 135 ms, 3.93c (mach 4.29c) |
| PUT 16 MiB over 100G, 4w, 32c | **6.12 (5.90–6.63) GiB/s**, p50 75.3 ms, **3.39c** (mach 5.15c)¹ | 6.19 (5.76–6.70) GiB/s, p50 74.4 ms, 3.38c (mach 5.57c) | 3.67 (3.55–3.68) GiB/s, p99 195 ms, 3.81c (mach 4.44c) | 5.75 (5.50–6.05) GiB/s, p99 152 ms, 3.85c (mach 4.73c) | 4.60 (4.39–4.69) GiB/s, p99 195 ms, 3.83c (mach 4.60c) |
| GET 4 KiB over 100G, 4w, 32c | **90.6 (88.1–93.5)k req/s**, p50 350 µs, p99 463 µs, 3.83c | 86.7 (83.7–87.1)k req/s, p50 363 µs, p99 534 µs, 3.70c | 34.0 (32.7–34.4)k req/s, p99 1.27 ms *(page cache)*, 3.05c | 42.4 (40.5–43.5)k req/s, p99 1.27 ms, 3.68c | 50.5 (50.0–52.3)k req/s, p99 1.07 ms *(page cache)*, 3.67c |
| GET 4 KiB over loopback, 4w, 32c | **87.4 (86.8–87.5)k req/s**, p50 365 µs, p99 468 µs, 3.81c | — | 34.2 (34.2–34.5)k req/s, p99 1.27 ms *(page cache)*, 3.18c | 41.3 (41.2–42.1)k req/s, p99 1.32 ms, 3.75c | 49.2 (47.6–50.8)k req/s, p99 1.11 ms *(page cache)*, 3.73c |
| PUT 4 KiB over 100G, 4w, 32c | **11.0 (10.8–11.0)k req/s**, p50 2.33 ms, p99 8.20 ms, 2.82c | 10.7 (10.7–10.8)k req/s, p50 2.54 ms, p99 7.32 ms, 2.77c | 7.87 (7.65–7.95)k req/s, p50 4.02 ms, p99 6.50 ms, 2.58c | 9.02 (8.93–9.26)k req/s, p50 3.24 ms, p99 8.48 ms, 2.94c | 8.78 (8.68–8.86)k req/s, p50 3.04 ms, p99 11.4 ms, 2.69c |
| PUT 4 KiB over loopback, 4w, 32c | **11.2 (11.1–11.2)k req/s**, p50 2.32 ms, p99 7.75 ms, 2.84c | — | 7.86 (7.80–7.87)k req/s, p50 4.02 ms, p99 6.42 ms, 2.56c | 9.18 (8.96–9.26)k req/s, p50 3.19 ms, p99 8.24 ms, 3.01c | 8.79 (8.79–9.07)k req/s, p50 3.09 ms, p99 10.9 ms, 2.74c |

¹ With `--buffer-size 524288 --buffers 512` (keeping the 32-connection working set inside the 16 MiB-per-CCX L3 cache), `multiring` reaches **7.27 (6.66–7.48) GiB/s**, p50 65.8 ms, p99 **99.3 ms**, **3.16c** (mach **4.63c**), and `multiring-sidecar` reaches **7.40 GiB/s** (`3.16c`). Default `--buffer-size` stays `1 MiB` because `1 MiB` is ~7% faster / ~14% lower CPU on 100G zero-copy GETs.

### Controlled ablation (`s3-axum --example ablation`, 100 GbE)

S3 disk ablations use `--direct` (`O_DIRECT`) on `TokioStore` (with store-wide buffer pooling) so every stack reads from NVMe. Loopback clients are pinned away from server workers (`taskset -c 8-15,24-31`).

| Stack | S3 16 MiB GET (100G, 2w, 16c) | S3 4 KiB GET (100G, 4w, 32c) | Mem 1 MiB GET (100G, 2w, 16c) | Mem 1 MiB GET (loopback, 2w, 16c) |
|---|---|---|---|---|
| `hyper` | 4.73 GiB/s, p99 85.8 ms, 1.98c | 42.0k req/s, p99 1.29 ms, 3.69c | 7.36 GiB/s, p99 3.3 ms, 2.00c | **5.99 GiB/s**, p99 4.1 ms, 2.00c |
| `hyper-multiring` | 4.71 GiB/s, p99 128 ms, 1.98c | 43.2k req/s, p99 1.51 ms, 3.75c | 7.46 GiB/s, p99 2.7 ms, 2.00c | 5.97 GiB/s, p99 3.3 ms, 2.00c |
| `multiring-body` (`--worker-local`, copy) | 3.81 GiB/s, p99 75.9 ms, 1.97c | 48.7k req/s, p99 1.27 ms, 3.78c | 7.36 GiB/s, p99 2.5 ms, 2.00c | 5.54 GiB/s, p99 3.3 ms, 2.00c |
| `multiring-direct` (steal, copy) | 6.64 GiB/s, p99 47.6 ms, 1.98c | 83.1k req/s, p99 597 µs, 3.96c | 6.19 GiB/s, p99 3.4 ms, 2.00c | 4.81 GiB/s, p99 4.2 ms, 2.00c |
| `multiring-direct` (`--worker-local`, copy) | 6.65 GiB/s, p99 44.2 ms, 1.97c | **91.4k req/s**, p99 **447 µs**, 3.81c | 6.19 GiB/s, p99 2.9 ms, 2.00c | 4.86 GiB/s, p99 3.4 ms, 2.00c |
| `multiring-direct` (`--worker-local --sidecar`, copy) | 6.53 GiB/s, p99 44.3 ms, 1.97c | 86.3k req/s, p99 545 µs, 3.69c | — | — |
| `multiring-direct` (`--worker-local`, zero-copy) | **11.51 GiB/s**, p99 **27.0 ms**, **1.28c** | — *(below 64 KiB ZC threshold)* | **11.52 GiB/s**, p99 1.6 ms, **1.45c** | 3.09 GiB/s, p99 5.4 ms, 2.00c |
| `multiring-direct` (`--worker-local --sidecar`, zero-copy) | **11.51 GiB/s**, p99 27.1 ms, **1.26c** | — | — | — |

Key attributions from the controlled pairs:
- **Reactor seam under Hyper (`hyper` vs `hyper-multiring`):** parity (`-0.4%` on 16 MiB S3, `+2.8%` on 4 KiB S3, `+1.4%` on 1 MiB mem), confirming that swapping epoll for `io_uring` readiness poll under Hyper is not what drives the end-to-end gain.
- **Reactor seam under completion I/O (`multiring` vs `--sidecar`):** sidecar captures 95–99% of reactor mode's throughput; true reactor mode (`Builder::io_reactor`) adds **`+4.5–5.9%` throughput and `-13–18%` p99** on 4 KiB S3 GETs (`91.4k / 447 µs` vs `86.3k / 545 µs`) and cuts server CPU by **`10–25%`** at 100G 16 MiB GET line rate (`1.18c` vs `1.31c` at 2w; `1.44c` vs `1.91c` at 4w).
- **Worker-local placement (`steal` vs `--worker-local`):** **`+10%` throughput and `-25%` p99** on 4 KiB S3 (`83.1k / 597 µs → 91.4k / 447 µs`).
- **`io_uring` storage + `DirectWrite` (`hyper` / `multiring-body` vs `multiring-direct`, copied):** **`+41%`** on 16 MiB S3 over pooled `hyper` (`4.73 → 6.65 GiB/s`, p99 `-48%`) and **`+1.88×–2.18×`** on 4 KiB S3 (`48.7k` body / `42.0k` hyper → `91.4k req/s`). On pure in-memory copied sends (`--mode mem`), `MemDirectWriter` is `-16%` slower than `Body::from(Bytes)` due to `BufferPool` lock/vectored-send overhead without zero-copy.
- **Zero-copy sends (`SEND_ZC`):** **`+73%` throughput** on 16 MiB S3 over 100G (`6.65 → 11.51 GiB/s`, saturating 100G) while **cutting server process CPU by `35%`** (`1.97c → 1.28c`) — roughly **`4×` more GiB/s per core** than pooled `tokio --direct`. Over loopback, `--zero-copy always` is `-36%` slower (`4.86 → 3.09 GiB/s`), confirming `--zero-copy remote` as the right default.

Opting into `--polled` (`IOPOLL | SQPOLL` disk rings) removes device interrupts and adds ~10–25% on small objects, at the cost of one spinning kernel SQ thread per L3 domain.

## Reproducing controlled comparisons

Build both benchmark programs:

```sh
cargo build --release -p s3-axum --example ablation -p multiring-s3 --example load
python3 bench/run.py bench/memory.json --repetitions 7 > /tmp/results.jsonl
```

The runner requires Python 3.11 or later. It randomizes case order within each repetition with a recorded seed,
records the revision, dirty-tree status, kernel, commands and CPU affinity,
and samples process and whole-machine CPU between the client's measurement
markers. Whole-machine CPU includes unrelated activity; use an idle machine.
Process CPU alone excludes kernel worker and interrupt costs. On loopback,
whole-machine CPU includes the client too. CPU sample windows
are recorded separately from client elapsed time because receiving the markers
adds a small observation delay. Summarize the distribution of runs, not just the
fastest run. Build from a clean committed revision for publishable results.

`bench/memory.json` is a local smoke/example matrix, not a 100G result. Pin the
client away from the server for loopback tests. For network measurements, run
the client on a separate machine (the runner accepts an `ssh` client command),
set the remote environment in that command, use a remote-side `timeout`, and
use `--zero-copy remote`. The runner terminates local process groups after
`timeout_s` (default 300), but SSH termination does not guarantee remote cleanup.
Local executable hashes are recorded; record the remote binary hash separately.
Use `PAYLOAD_BYTE=66` only for the in-memory ablation, whose payload is `0x42`.
Verification is enabled by default and consumes client CPU; record `VERIFY` and
ensure the client has headroom. If measuring with `VERIFY=0`, run a separate
full `MODE=verify` pass on the same data first.

Compare these pairs separately:

| Question | Controlled pair |
|---|---|
| Reactor seam using ordinary Tokio sockets | `--stack hyper` / `--stack hyper-multiring`; same Hyper server, Router, store, workers and buffers |
| Reactor seam under completion I/O | Same `multiring-body` or `multiring-direct` case, with / without `--sidecar` (rings beside Tokio's epoll driver; worker-local APIs only, no seam) |
| Worker-local placement | Same `multiring-body` or `multiring-direct` case, with / without `--worker-local` |
| Zero-copy sends | Same multiring case, `--zero-copy never` / `--zero-copy remote` (or `always` for loopback) |
| Application-specific fast paths | `multiring-body` / `multiring-direct`, explicitly a storage/body implementation comparison |

The ablation defaults to stealing connections and copied sends. `--workers`,
`--window`, `--write-window`, `--zero-copy`, `--worker-local`, and `--sidecar`
are explicit controls. Its `tokio-ureq` implementation remains a minimal HTTP
example that buffers request bodies; it is not a controlled PUT comparison with
the streaming servers.

For disk workloads, use `--mode s3 --root ...` with each stack. Baseline GETs
use bounded read-ahead (`--window`, default 4), recycle buffers through
store-wide pools (`256` chunk buffers + `256` inline buffers), and return stripe
slices without coalescing them into another allocation. The Tokio io-uring
backend still uses its `File` seek/read API, which serializes access within each
file; multiring uses positioned reads. Both `multiring` and `tokio` preallocate
large uploads with `fallocate` and support bounded PUT write-behind
(`--write-window`, default 1, because concurrent writes to a newly preallocated
XFS file contend on unwritten-extent conversion) plus single-write small PUT
paths. Network send paths and fixed-buffer registration still differ between
stacks; these remaining implementation differences must be reported alongside
results.
Cancelling an entire upload leaves temporary files for startup cleanup; normal
error handling drains outstanding writes before unlinking temporary files.

The load generator has explicit phases:

```sh
# Populate every key before timed GETs; all runs must agree on SIZE/COUNT/CONNS.
MODE=prepare SIZE=16777216 COUNT=8 CONNS=16 target/release/examples/load
MODE=verify  SIZE=16777216 COUNT=8 CONNS=16 target/release/examples/load
MODE=get SIZE=16777216 COUNT=8 CONNS=16 WARMUP=2 SECONDS=10 target/release/examples/load
MODE=put SIZE=16777216 COUNT=8 CONNS=16 WARMUP=2 SECONDS=10 target/release/examples/load
```

`prepare` and `verify` visit each key once. Both `get` and `put` are timed,
cycling through those keys; `COUNT` is the working-set size per connection.
Connections, request strings and payloads are prepared before warm-up. Workers
finish warm-up before starting the shared measurement interval. Requests begun
before the deadline finish and count in both the request total and elapsed
time. Reported percentiles are closed-loop latencies at fixed concurrency,
not open-loop latency under a fixed offered request rate.

## Status & dependencies

This is an experimental systems workspace (`publish = false`, Linux-only, Rust 1.85+, `--cfg tokio_unstable` configured in `.cargo/config.toml`).

The workspace uses a Tokio fork and two vendored dependency patches.

- **[`tokio-multiring/tokio`](https://github.com/tokio-multiring/tokio)** (`io-reactor-wl` branch) — adds the unstable `runtime::reactor::Reactor` / `Builder::io_reactor` seam and worker-local placement APIs (`run_on_each_worker`, `run_on_any_worker`) on top of stock crates.io `mio`.
- **[`lthiery/ureq-proto`](https://github.com/lthiery/ureq-proto)** (`axum-proto` branch) — tracks `algesten/ureq-proto` `main` plus two small open PRs ([#60](https://github.com/algesten/ureq-proto/pull/60), [#61](https://github.com/algesten/ureq-proto/pull/61)). The vendored snapshot adds independent request decoding and response encoding.
- **axum-core 0.5.6** — the vendored snapshot adds shared downcasting for the immediate body passed to `Body::new`. This lets the adapter recognize its own body and honor middleware wrappers and replacements.

### Current constraints

- **Linux with `io_uring` only.**
- **Multi-threaded runtime without `block_in_place`:** each ring is `SINGLE_ISSUER` and tied to its worker thread; use `spawn_blocking` instead. This holds in both modes.
- **No `tokio::signal` or `tokio::process` with `MultiRing::install`:** Tokio's mio/epoll driver is not constructed on such a runtime, so APIs that require it panic. With `MultiRing::sidecar` they work as usual.
- **With `MultiRing::install`, a Tokio socket's readiness comes from one worker's ring:** the worker that registered it. Its tasks can still be stolen, but if that worker is stuck in a long poll, readiness for its sockets waits, where an idle worker would pick up Tokio's shared epoll. A socket dropped on another thread is closed when its worker next looks at its ring; dropped on its own worker it is closed at once. Each registered socket costs a second file descriptor.
- **`multiring-axum` is HTTP/1.1 request and response only:** no upgrades (`WebSocketUpgrade`, `CONNECT` tunnels), no `ConnectInfo`, no response trailers, no graceful shutdown handle, and no timeout on a body that a client sends slowly (only on an idle connection, when `idle_timeout` is set).
- **Registered buffers & `RLIMIT_MEMLOCK`:** large buffer pools require an adequate `ulimit -l` (e.g. `unlimited`).
- **Polled disk rings (`--polled`):** require `O_DIRECT` on a block device/filesystem with poll queues (e.g. NVMe with `nvme.poll_queues=N`, or `null_blk` with `poll_queues`).

## Building and testing

```sh
cargo build --workspace
cargo test --workspace
MULTIRING_MODE=sidecar cargo test -p tokio-multiring   # the same tests with the rings as a sidecar
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="--cfg tokio_unstable -D warnings" cargo doc --workspace --no-deps
```

> **Note:** The polled disk tests (`tests/disk.rs` and the two `--polled` tests in `s3/tests/api.rs`) submit `IORING_SETUP_IOPOLL` reads under `target/tmp`. If the filesystem backing `target/tmp` does not expose poll queues (`io_poll = 0`), those tests return `EOPNOTSUPP`; see [.github/workflows/ci.yml](.github/workflows/ci.yml) for running them on a memory-backed `null_blk` mount.

### Running `s3-axum`

```sh
cargo build --release -p s3-axum

# MultiRing (io_uring + multiring-axum/ureq-proto)
target/release/s3-axum --runtime multiring --root /path/to/d0 --root /path/to/d1 \
    --listen 127.0.0.1:9000 --workers 4

# MultiRing as a sidecar (same server; rings beside Tokio's mio/epoll driver)
target/release/s3-axum --runtime multiring-sidecar --root /path/to/d0 --root /path/to/d1 \
    --listen 127.0.0.1:9000 --workers 4

# Standard Tokio (mio/epoll + Hyper/axum::serve + spawn_blocking)
target/release/s3-axum --runtime tokio --direct --root /path/to/d0 --root /path/to/d1 \
    --listen 127.0.0.1:9000 --workers 4

# Mainline Tokio io_uring fs + Hyper/axum::serve
target/release/s3-axum --runtime tokio-uring --root /path/to/d0 --root /path/to/d1 \
    --listen 127.0.0.1:9000 --workers 4
```

## License

MIT
