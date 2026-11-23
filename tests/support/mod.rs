//! Builds the runtimes of the tests that hold for a multiring however its
//! rings are driven. They run with the multiring as the runtime's I/O driver
//! unless `MULTIRING_MODE=sidecar` is set, which has them run with the rings
//! beside tokio's own driver.

use std::io;

use tokio::runtime::{Builder, Runtime};
use tokio_multiring::{Config, MultiRing};

fn sidecar() -> bool {
    match std::env::var("MULTIRING_MODE").as_deref() {
        Ok("sidecar") => true,
        Ok("reactor") | Err(_) => false,
        Ok(other) => panic!("MULTIRING_MODE is `{other}`, not `reactor` or `sidecar`"),
    }
}

/// The runtime that `builder` builds, and a multiring with these settings
/// on it.
#[allow(dead_code)]
pub fn build(builder: &mut Builder, config: Config) -> io::Result<(Runtime, MultiRing)> {
    build_with(builder, config, Builder::build)
}

/// Like [`build`], with the runtime built by `build`.
pub fn build_with(
    builder: &mut Builder,
    config: Config,
    build: impl FnOnce(&mut Builder) -> io::Result<Runtime>,
) -> io::Result<(Runtime, MultiRing)> {
    if sidecar() {
        builder.enable_io();
        let runtime = build(builder)?;
        let multiring = runtime.block_on(MultiRing::sidecar(config))?;
        Ok((runtime, multiring))
    } else {
        let multiring = MultiRing::install(builder, config);
        Ok((build(builder)?, multiring))
    }
}
