These sources are patched through the workspace manifest so a fresh checkout
can build the HTTP adapter without local paths outside the repository.

- axum-core is based on crates.io 0.5.6. The patch adds
  `Body::downcast_ref` and tests its behavior with wrapping and pinning.
- ureq-proto is based on `algesten/ureq-proto` main at
  `f37fe34e2318386fee6836f75ce8dd056027134a`, with the request/response
  split from local patch commit `f14e464`.

Each snapshot preserves the upstream license.
