# archivindex-http

Parse stored HTTP/1 messages and extract their bodies without an HTTP client or async runtime.
The parser reads request and response metadata without changing the original bytes, and it
handles the repeated and folded headers found in archived captures.

Body extraction removes chunk framing and trailers while preserving content coding such as gzip.
Strict framing detects incomplete chunked bodies. An optional inference policy also handles
archives whose chunk framing was removed without updating the headers, as in older Common Crawl
captures. Inference can leave incomplete framing untouched or mistake decoded content for chunks.

This crate works on one message at a time; it does not find message boundaries in a network stream
or decompress content. For live capture, use
[`archivindex-http-client`](../archivindex-http-client/), which applies transport limits and records
complete or truncated exchanges.

See the [API documentation](https://docs.rs/archivindex-http) for parsing examples and framing
policies.

## License

This crate is licensed under either the [MIT License][mit] or the
[Apache License, Version 2.0][apache-2.0], at your option.

[apache-2.0]: https://www.apache.org/licenses/LICENSE-2.0
[mit]: https://opensource.org/license/mit
