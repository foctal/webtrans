# Protocol decoder fuzzing

Install cargo-fuzz and a nightly Rust toolchain. From the workspace root, run:

```sh
rustup toolchain install nightly
cargo install cargo-fuzz
cargo +nightly fuzz run connect
```

The other targets are `varint`, `qpack_huffman`, `frame`, `settings`, and
`capsule`. The seed corpus includes truncated frames, oversized lengths,
duplicate settings, and non-canonical variable-length integers. Files with a
`hex:` prefix contain hexadecimal data. Other inputs are read as raw bytes.
