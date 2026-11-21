# archivindex-serde

String deserialization helpers for [Serde][serde], shared by Archivindex data models.

The borrowing helpers keep references into the input where the format allows it, even for strings
inside optional fields and sequences. This lets you parse many records without allocating every
text field. Serialization is unaffected.

Another helper deserializes a string through a type's `FromStr` implementation, with errors that
describe the expected value.

See the [API documentation](https://docs.rs/archivindex-serde) for field attributes and examples.

## License

This crate is licensed under either the [MIT License][mit] or the
[Apache License, Version 2.0][apache-2.0], at your option.

[apache-2.0]: https://www.apache.org/licenses/LICENSE-2.0
[mit]: https://opensource.org/license/mit
[serde]: https://serde.rs
