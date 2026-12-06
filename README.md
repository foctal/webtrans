[crates-badge]: https://img.shields.io/crates/v/webtrans.svg
[crates-url]: https://crates.io/crates/webtrans
[doc-url]: https://docs.rs/webtrans
[examples-url]: https://github.com/foctal/webtrans/tree/main/webtrans/examples

# webtrans [![Crates.io][crates-badge]][crates-url]

WebTransport clients and servers for Rust, with browser client support on
WebAssembly. The minimum supported Rust version is 1.88.

## Installation

The latest published webtrans release is available on [crates.io][crates-url].
For the default Quinn backend, add:

```toml
[dependencies]
webtrans = "0.7"
```

To select Quion instead:

```toml
[dependencies]
webtrans = { version = "0.7", default-features = false, features = ["quion"] }
```

Both backends expose `ClientBuilder`, `ServerBuilder`, and `Session`. If both
features are enabled, the top-level types use Quinn and the Quion backend is
available through `webtrans::quion`. The source tree uses Quion 0.3. Applications
using its transport types can import them through `webtrans_quion::quion`.

The native crates implement Tokio stream I/O and the traits in `webtrans-trait`.
They use ring by default. To use AWS-LC, depend directly on `webtrans-quinn` or
`webtrans-quion` with `default-features = false, features = ["aws-lc-rs"]`.
See the [API documentation][doc-url] for transport-specific methods and errors.

## Native client

```rust,no_run
use std::time::Duration;
use url::Url;
use webtrans::ClientBuilder;

async fn connect() -> Result<(), Box<dyn std::error::Error>> {
    let client = ClientBuilder::new()
        .with_dns_timeout(Duration::from_secs(5))
        .with_handshake_timeout(Duration::from_secs(10))
        .with_system_roots()?;
    let session = client.connect(Url::parse("https://example.com/echo")?).await?;
    let (mut send, mut recv) = session.open_bi().await?;
    send.write_all(b"hello").await?;
    send.finish()?;
    let reply = recv.read_to_end(1024).await?;
    assert_eq!(reply, b"hello");
    Ok(())
}
```

Use system roots for public servers or pin the leaf certificate or its SHA-256
hash for a private deployment.

## Native server

Configure the listening address, TLS certificate chain, and key with
`ServerBuilder`. Each accepted request must be completed with `Request::ok` or
`Request::close`. Check the target URL and allowlisted browser origins before
accepting. Native clients may omit Origin. Origin identifies a browser page
and does not authenticate a native client.

Set a handshake timeout and a pending-handshake limit for public listeners.
Use `with_transport_config` to set QUIC stream, flow-control, and datagram
limits. Also bound application concurrency and message sizes. A custom Quion
configuration replaces the builder's datagram and reliable-reset settings.
The Quion builder manages the UDP driver. When using `webtrans_quion::Server::new`,
the caller must run the endpoint's driver.

The [echo programs][examples-url] support both backends. To try them locally,
run these commands in separate terminals. The flag explicitly accepts the
example server's ephemeral self-signed certificate.

```sh
cargo run -p webtrans --example echo-server
cargo run -p webtrans --example echo-client -- --tls-disable-verify
```

For a pinned certificate, pass `--tls-cert` and `--tls-key` to the server
and `--tls-cert` to the client. Add `--no-default-features --features quion`
before `--example` to exercise Quion.

## Browser clients

Use a secure context and a browser with the WebTransport API. In a consuming
project, enable the required web-sys bindings in `.cargo/config.toml`:

```toml
[target.wasm32-unknown-unknown]
rustflags = ["--cfg=web_sys_unstable_apis"]
```

The repository includes a Trunk demo in `webtrans-wasm-demo`. Generate a
short-lived certificate with `devcert/generate.sh` or `devcert/generate.ps1`,
then start the server from the workspace root:

```sh
cargo run -p webtrans --example echo-server -- --tls-cert devcert/localhost.crt --tls-key devcert/localhost.key
```

Run `trunk serve` in the demo directory, open
`http://127.0.0.1:8080`, and paste the fingerprint from `devcert/localhost.hex`
into the certificate hash field. Use the server's `--allowed-origin` option
when serving the demo from another origin.

## Wire compatibility

The native backends support a single WebTransport session per HTTP/3 connection
and use the draft-16 handshake and stream formats. They also accept the legacy
upgrade token. The handshake expects the peer's control stream first and uses
static QPACK. Quion enables RESET_STREAM_AT by default and falls back to ordinary
resets with older peers. Check `Session::reset_stream_at_negotiated()` for the
connection's negotiated capability. Quinn uses ordinary resets. Older browsers support only
eight-bit stream error codes. The transport traits expose the full code when
the browser supports it.

## License

Licensed under either the [MIT license](https://github.com/foctal/webtrans/blob/main/LICENSE-MIT) or the [Apache License, Version 2.0](https://github.com/foctal/webtrans/blob/main/LICENSE-APACHE), at your option.
