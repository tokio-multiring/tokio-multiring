axum-core is patched through the workspace manifest. It is based on crates.io
0.5.6; the patch adds `Body::downcast_ref` and tests its behavior with
wrapping and pinning. It goes away once axum ships an equivalent
(https://github.com/tokio-rs/axum/issues/4022).

The snapshot preserves the upstream license.
