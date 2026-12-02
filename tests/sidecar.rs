//! A multiring beside tokio's own I/O driver. What holds for a multiring in
//! either mode is in the other test files, which `MULTIRING_MODE=sidecar`
//! runs this way.

use std::io::{ErrorKind, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_multiring::{Config, MultiRing};

fn builder(workers: usize) -> tokio::runtime::Builder {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.worker_threads(workers).enable_all();
    builder
}

fn socket_pair() -> (Arc<OwnedFd>, UnixStream) {
    let (reader, writer) = UnixStream::pair().unwrap();
    (Arc::new(OwnedFd::from(reader)), writer)
}

#[test]
fn operations_complete_on_and_off_a_worker() {
    let runtime = builder(2).build().unwrap();
    runtime.block_on(async {
        let multiring = MultiRing::sidecar(Config::default()).await.unwrap();
        multiring.nop().await.unwrap();
        tokio::spawn(async move {
            for _ in 0..100 {
                multiring.nop().await.unwrap();
            }
        })
        .await
        .unwrap();
    });
}

/// A worker asleep in tokio's driver wakes for a completion on its ring.
#[test]
fn a_completion_wakes_a_worker_asleep_in_tokios_driver() {
    let runtime = builder(1).build().unwrap();
    let (reader, mut writer) = socket_pair();
    runtime.block_on(async {
        let multiring = MultiRing::sidecar(Config::default()).await.unwrap();
        let read = tokio::spawn(async move {
            multiring.nop().await.unwrap();
            multiring.read_at(reader, Vec::with_capacity(16), 0).await
        });

        tokio::time::sleep(Duration::from_millis(100)).await;
        std::thread::spawn(move || writer.write_all(b"late").unwrap());

        let (result, buf) = tokio::time::timeout(Duration::from_secs(5), read)
            .await
            .expect("the worker was never woken")
            .unwrap();
        assert_eq!(result.unwrap(), 4);
        assert_eq!(buf, b"late");
    });
}

/// Tokio's sockets stay with tokio's driver, and work alongside operations.
#[test]
fn tokios_sockets_work_beside_the_rings() {
    let runtime = builder(2).build().unwrap();
    runtime.block_on(async {
        let multiring = MultiRing::sidecar(Config::default()).await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut byte = [0];
            while stream.read_exact(&mut byte).await.is_ok() {
                multiring.nop().await.unwrap();
                stream.write_all(&byte).await.unwrap();
            }
        });

        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        for round in 0..100u8 {
            client.write_all(&[round]).await.unwrap();
            let mut byte = [0];
            client.read_exact(&mut byte).await.unwrap();
            assert_eq!(byte[0], round);
        }
        drop(client);
        server.await.unwrap();
    });
}

#[test]
fn a_runtime_has_one_set_of_rings() {
    let runtime = builder(2).build().unwrap();
    runtime.block_on(async {
        let first = MultiRing::sidecar(Config::default()).await.unwrap();
        let second = MultiRing::sidecar(Config::default()).await.err().unwrap();
        assert_eq!(second.kind(), ErrorKind::AlreadyExists);
        first.nop().await.unwrap();
    });

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.worker_threads(2);
    let driving = MultiRing::install(&mut builder, Config::default());
    let runtime = builder.build().unwrap();
    runtime.block_on(async {
        let beside = MultiRing::sidecar(Config::default()).await.err().unwrap();
        assert_eq!(beside.kind(), ErrorKind::AlreadyExists);
        driving.nop().await.unwrap();
    });
}

#[test]
fn single_threaded_runtimes_are_refused() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let error = runtime.block_on(MultiRing::sidecar(Config::default()));
    assert_eq!(error.err().unwrap().kind(), ErrorKind::InvalidInput);
}

/// Operations in flight when the runtime goes are cancelled, and the worker
/// threads wait for the kernel to be done with them.
#[test]
fn shutdown_cancels_what_is_in_flight() {
    let runtime = builder(2).build().unwrap();
    let (reader, _writer) = socket_pair();
    let multiring = runtime.block_on(async {
        let multiring = MultiRing::sidecar(Config::default()).await.unwrap();
        for _ in 0..8 {
            let (multiring, reader) = (multiring.clone(), reader.clone());
            tokio::spawn(async move { multiring.read_at(reader, Vec::with_capacity(16), 0).await });
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(multiring.in_flight(), 8);
        multiring
    });
    drop(runtime);
    assert_eq!(multiring.in_flight(), 0);
}

/// Dropping `MultiRing::sidecar` mid-startup rolls back any workers that
/// already joined, so a later call on the same runtime succeeds.
#[test]
fn cancelling_sidecar_startup_rolls_back_workers() {
    use std::future::Future;
    use std::task::{Context, Waker};

    let runtime = builder(2).build().unwrap();
    runtime.block_on(async {
        {
            let mut starting = Box::pin(MultiRing::sidecar(Config::default()));
            let mut cx = Context::from_waker(Waker::noop());
            // First poll creates rings and queues `Worker::join` on every worker.
            let _ = starting.as_mut().poll(&mut cx);
            // Drop without awaiting completion to trigger rollback.
        }
        // Let workers process the queued join + leave closures.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let multiring = MultiRing::sidecar(Config::default())
            .await
            .expect("sidecar startup should succeed after cancelled attempt");
        tokio::spawn(async move { multiring.nop().await })
            .await
            .unwrap()
            .unwrap();
    });
}
