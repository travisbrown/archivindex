# Building the HTTP clients

The baseline clients need the workspace's Rust toolchain. The optional `wreq` feature also needs
C and C++ compilers, CMake, and libclang to build BoringSSL.

## Using the wreq feature in another workspace

The capture hooks are not released upstream. Copy these patches into your workspace's root
manifest, even when depending on Archivindex through a local path. Keep the revisions matched to
the Archivindex checkout you use.

```toml
[patch.crates-io]
wreq = { git = "https://github.com/travisbrown/wreq", rev = "e9c8922e22e9f2533df275f2b0b81f7b3ccbf3ae" }
wreq-util = { git = "https://github.com/travisbrown/wreq-util", rev = "659cb7787b62361923d4f5784c9673f79170fea4" }
btls = { git = "https://github.com/0x676e67/btls", rev = "bfa08724cc51908c0697129ae73951361ec1a662" }
btls-sys = { git = "https://github.com/0x676e67/btls", rev = "bfa08724cc51908c0697129ae73951361ec1a662" }
tokio-btls = { git = "https://github.com/0x676e67/btls", rev = "bfa08724cc51908c0697129ae73951361ec1a662" }
http2 = { git = "https://github.com/0x676e67/http2", rev = "ddb99c6db7222b1c3b9c72d1286b22b1dfb32918" }
netty = { git = "https://github.com/0x676e67/netty", rev = "921432bf5d3a7531d9764c4c0e81f9e5a29e5d0f" }
```

## Validation

See the [workspace development instructions](../../README.md#development) and
[CI workflow](../../.github/workflows/ci.yml) for build and validation commands. To run the response
capture benchmarks:

```console
cargo bench -p archivindex-http-client --locked --bench response_capture
```
