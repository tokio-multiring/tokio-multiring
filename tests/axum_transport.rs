//! axum-ureq's transport tests on [`MultiRingTransport`].

use axum_ureq_conformance::{Backend, cancelled_send_tests, transport_tests};
use tokio::runtime::{Builder, Runtime};
use tokio_multiring::{BufferPool, Config, FixedBuf, MultiRing, MultiRingTransport, Reclaim};

struct Multiring;

impl Backend for Multiring {
    type T = MultiRingTransport;
    type Pool = BufferPool;

    fn runtime(pool: Option<BufferPool>) -> (Runtime, MultiRingTransport) {
        let mut builder = Builder::new_multi_thread();
        builder.worker_threads(2).enable_time();
        let multiring = MultiRing::install(
            &mut builder,
            Config {
                buffers: pool,
                ..Default::default()
            },
        );
        let rt = builder.build().unwrap();
        (rt, MultiRingTransport::new(multiring, true))
    }

    fn pool(buf_size: usize, count: usize) -> BufferPool {
        BufferPool::without_huge_pages(buf_size, count).unwrap()
    }

    async fn acquire(pool: &BufferPool) -> FixedBuf {
        pool.acquire().await
    }

    async fn reclaimed(reclaim: Reclaim) -> Vec<FixedBuf> {
        reclaim.await.bufs
    }
}

transport_tests!(Multiring);
cancelled_send_tests!(Multiring);
