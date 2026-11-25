# Building the HTTP clients

The baseline clients need the workspace's Rust toolchain. The optional `wreq` feature also needs
C and C++ compilers, CMake, and libclang to build BoringSSL.

## Using the wreq feature in another workspace

The capture hooks are not released upstream. Copy these patches into your workspace's root
manifest, even when depending on Archivindex through a local path. Keep the revisions matched to
the Archivindex checkout you use.

```toml
[patch.crates-io]
wreq = { git = "https://github.com/travisbrown/wreq", rev = "c0292cadc1bb380f4d02fd17b0ca65e3f6f08ded" }
wreq-util = { git = "https://github.com/travisbrown/wreq-util", rev = "5a799115eede08bdc4375d451491352b9eb63fee" }
btls = { git = "https://github.com/0x676e67/btls", rev = "d88da9f11b2cc0384aae816f4aab103b783ca336" }
btls-sys = { git = "https://github.com/0x676e67/btls", rev = "d88da9f11b2cc0384aae816f4aab103b783ca336" }
tokio-btls = { git = "https://github.com/0x676e67/btls", rev = "d88da9f11b2cc0384aae816f4aab103b783ca336" }
http2 = { git = "https://github.com/0x676e67/http2", rev = "ddb99c6db7222b1c3b9c72d1286b22b1dfb32918" }
netty = { git = "https://github.com/0x676e67/netty", rev = "bcf094a10daa51d0d47ba4d3cc7222ae8594ce76" }
```

## Validation

See the [workspace development instructions](../../README.md#development) and
[CI workflow](../../.github/workflows/ci.yml) for build and validation commands. To run the response
capture benchmarks:

```console
cargo bench -p archivindex-http-client --locked --bench response_capture
```
