# archivindex-lines

Read lines with size limits and source locations for errors.

Intended for index files and other line-oriented archive data, this crate pairs each UTF-8 line
with its source name and line number. Parsers can attach a short excerpt to an error without
copying every successful line, and a configurable size limit bounds memory use for oversized
records.

The crate wraps a buffered reader and handles blank lines, but leaves record parsing to the caller.
The models in [`archivindex-cdx`](../archivindex-cdx/) are one example of such a parser.

See the [API documentation](https://docs.rs/archivindex-lines) for line-reading and error-reporting
examples.

## License

This crate is licensed under either the [MIT License][mit] or the
[Apache License, Version 2.0][apache-2.0], at your option.

[apache-2.0]: https://www.apache.org/licenses/LICENSE-2.0
[mit]: https://opensource.org/license/mit
