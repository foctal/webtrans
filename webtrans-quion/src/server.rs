//! Server-side helpers for WebTransport over Quion.

use std::sync::Arc;
use std::{num::NonZeroUsize, time::Duration};

use futures::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
#[cfg(any(feature = "ring", feature = "aws-lc-rs"))]
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use url::Url;

#[cfg(any(feature = "ring", feature = "aws-lc-rs"))]
use crate::{CongestionControl, crypto};
use crate::{Connect, ServerError, Session, Settings};

#[cfg(any(feature = "ring", feature = "aws-lc-rs"))]
/// Construct a WebTransport [Server] using sensible defaults.
///
/// This is optional; advanced users may use [Server::new] directly.
pub struct ServerBuilder {
    provider: crypto::Provider,
    addr: std::net::SocketAddr,
    transport: quion::TransportConfig,
    handshake_timeout: Option<Duration>,
    max_pending_handshakes: NonZeroUsize,
}

#[cfg(any(feature = "ring", feature = "aws-lc-rs"))]
impl Default for ServerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(any(feature = "ring", feature = "aws-lc-rs"))]
impl ServerBuilder {
    /// Create a server builder with sensible defaults.
    pub fn new() -> Self {
        Self {
            provider: crypto::default_provider(),
            addr: std::net::SocketAddr::from(([0_u16; 8], 443)),
            transport: crate::default_transport_config(),
            handshake_timeout: None,
            max_pending_handshakes: NonZeroUsize::MAX,
        }
    }

    /// Listen on the specified address.
    pub fn with_addr(self, addr: std::net::SocketAddr) -> Self {
        Self { addr, ..self }
    }

    /// Enable the specified congestion controller.
    pub fn with_congestion_control(mut self, algorithm: CongestionControl) -> Self {
        self.transport.set_congestion_algorithm(match algorithm {
            CongestionControl::Default | CongestionControl::LowLatency => {
                quion::CongestionAlgorithm::NewReno
            }
            CongestionControl::Throughput => quion::CongestionAlgorithm::Cubic,
        });

        self
    }

    /// Replace the QUIC transport configuration.
    ///
    /// Use this to bound receive windows, stream admission, datagram buffers,
    /// idle time, and other per-connection resources.
    /// This also replaces the default datagram and RESET_STREAM_AT settings.
    pub fn with_transport_config(mut self, transport: quion::TransportConfig) -> Self {
        self.transport = transport;
        self
    }

    /// Limit the combined QUIC, HTTP/3 SETTINGS, and CONNECT handshake duration.
    pub fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = Some(timeout);
        self
    }

    /// Limit the number of handshakes retained before accepting another connection.
    pub fn with_max_pending_handshakes(mut self, limit: NonZeroUsize) -> Self {
        self.max_pending_handshakes = limit;
        self
    }

    /// Supply a certificate used for TLS.
    pub fn with_certificate(
        self,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<Server, ServerError> {
        let mut config = rustls::ServerConfig::builder_with_provider(self.provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_no_client_auth()
            .with_single_cert(chain, key)?;

        config.alpn_protocols = vec![crate::ALPN.as_bytes().to_vec()]; // Required ALPN.

        self.bind(config)
    }

    fn bind(self, config: rustls::ServerConfig) -> Result<Server, ServerError> {
        let config = quion::ServerConfig::builder()
            .with_rustls_config(config)
            .with_transport_config(self.transport)
            .build()?;
        let server = if self.addr.is_ipv6() && self.addr.ip().is_unspecified() {
            let socket = bind_dual_stack(self.addr)
                .map_err(|error| ServerError::IoError(Arc::new(error)))?;
            quion::Endpoint::server_from_socket(config, socket)?
        } else {
            quion::Endpoint::server(config, self.addr)?
        };

        let driver = Arc::new(server.spawn_default_server_udp_driver(65_535)?);
        Ok(Server::with_accept_limits(
            server,
            driver,
            self.handshake_timeout,
            self.max_pending_handshakes,
        ))
    }

    /// Supply certificates for multiple hostnames using SNI.
    pub fn with_certificates(
        self,
        certificates: Vec<(String, Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
    ) -> Result<Server, ServerError> {
        let mut resolver = rustls::server::ResolvesServerCertUsingSni::new();

        for (name, chain, key) in certificates {
            let certified = rustls::sign::CertifiedKey::from_der(chain, key, &self.provider)?;
            resolver.add(&name, certified)?;
        }

        let mut config = rustls::ServerConfig::builder_with_provider(self.provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(resolver));

        config.alpn_protocols = vec![crate::ALPN.as_bytes().to_vec()];

        self.bind(config)
    }
}

#[cfg(any(feature = "ring", feature = "aws-lc-rs"))]
fn bind_dual_stack(addr: std::net::SocketAddr) -> std::io::Result<std::net::UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV6,
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    socket.set_only_v6(false)?;
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

/// A WebTransport server that accepts new sessions.
pub struct Server {
    endpoint: quion::Endpoint,
    driver: Option<Arc<dyn Send + Sync>>,
    accept: FuturesUnordered<BoxFuture<'static, Result<Request, ServerError>>>,
    handshake_timeout: Option<Duration>,
    max_pending_handshakes: NonZeroUsize,
}

impl Server {
    /// Manually create a new server with a preconfigured endpoint.
    ///
    /// The caller must keep the endpoint's UDP driver running. Builders manage
    /// this driver automatically, including while accepted sessions remain alive.
    ///
    /// NOTE: The ALPN must be set to `crate::ALPN` for WebTransport to work.
    pub fn new(endpoint: quion::Endpoint) -> Self {
        Self {
            endpoint,
            driver: None,
            accept: Default::default(),
            handshake_timeout: None,
            max_pending_handshakes: NonZeroUsize::MAX,
        }
    }

    #[cfg(any(feature = "ring", feature = "aws-lc-rs"))]
    fn with_accept_limits(
        endpoint: quion::Endpoint,
        driver: Arc<dyn Send + Sync>,
        handshake_timeout: Option<Duration>,
        max_pending_handshakes: NonZeroUsize,
    ) -> Self {
        Self {
            endpoint,
            driver: Some(driver),
            accept: Default::default(),
            handshake_timeout,
            max_pending_handshakes,
        }
    }

    /// Return the local address on which the server endpoint is listening.
    pub fn local_addr(&self) -> Result<std::net::SocketAddr, std::io::Error> {
        Ok(self.endpoint.local_addr())
    }

    /// Accept a new WebTransport session request from a client.
    ///
    /// Returns `None` after the endpoint is closed. Handshake failures are
    /// returned to the caller instead of being silently discarded.
    pub async fn accept(&mut self) -> Option<Result<Request, ServerError>> {
        loop {
            tokio::select! {
                res = self.endpoint.accept(), if self.accept.len() < self.max_pending_handshakes.get() => {
                    let conn = res?;
                    let timeout = self.handshake_timeout;
                    let driver = self.driver.clone();
                    self.accept.push(Box::pin(async move {
                        let handshake = async move {
                            let conn = conn.await?;
                            let mut request = Request::accept(conn).await?;
                            request.driver = driver;
                            Ok(request)
                        };
                        match timeout {
                            Some(timeout) => tokio::time::timeout(timeout, handshake)
                                .await
                                .map_err(|_| ServerError::HandshakeTimeout)?,
                            None => handshake.await,
                        }
                    }));
                }
                Some(res) = self.accept.next() => {
                    return Some(res);
                }
            }
        }
    }
}

/// A mostly complete WebTransport handshake awaiting server accept/reject based on URL.
pub struct Request {
    driver: Option<Arc<dyn Send + Sync>>,
    conn: Option<quion::Connection>,
    settings: Option<Settings>,
    connect: Option<Connect>,
    url: Url,
}

impl Request {
    /// Accept a new WebTransport session from a client.
    pub async fn accept(conn: quion::Connection) -> Result<Self, ServerError> {
        let guard = crate::HandshakeGuard::new(&conn);
        // Perform the HTTP/3 handshake by sending/receiving SETTINGS frames.
        let settings = Settings::connect(&conn, false).await?;

        // Accept the CONNECT request but defer the response.
        let connect = Connect::accept(&conn).await?;

        // Return the request while retaining settings/connect streams.
        let url = connect.url().clone();
        guard.complete();
        Ok(Self {
            driver: None,
            conn: Some(conn),
            settings: Some(settings),
            connect: Some(connect),
            url,
        })
    }

    /// Return the URL provided by the client.
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Return the Origin header, when supplied by the client.
    ///
    /// Check browser origins against the application's allowlist before accepting.
    pub fn origin(&self) -> Option<&str> {
        self.connect.as_ref()?.origin.as_deref()
    }

    /// Accept the session and return a 200 OK response.
    pub async fn ok(mut self) -> Result<Session, ServerError> {
        let mut connect = self
            .connect
            .take()
            .ok_or(ServerError::RequestAlreadyCompleted)?;
        connect.respond(http::StatusCode::OK).await?;
        let conn = self
            .conn
            .take()
            .ok_or(ServerError::RequestAlreadyCompleted)?;
        let settings = self
            .settings
            .take()
            .ok_or(ServerError::RequestAlreadyCompleted)?;
        Ok(Session::with_driver(
            conn,
            settings,
            connect,
            self.driver.take(),
        ))
    }

    /// Reject the session and return the provided HTTP status code.
    pub async fn close(mut self, status: http::StatusCode) -> Result<(), ServerError> {
        let mut connect = self
            .connect
            .take()
            .ok_or(ServerError::RequestAlreadyCompleted)?;
        connect.reject(status).await?;
        Ok(())
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        let Some(mut connect) = self.connect.take() else {
            return;
        };

        // Keep the handshake resources alive until the explicit response has
        // been sent. A dropped request is a server-side failure, not a silent
        // cancellation, so use 500 rather than making the client wait for EOF.
        let driver = self.driver.take();
        let conn = self.conn.take();
        let settings = self.settings.take();
        let url = self.url.clone();
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::error!(
                %url,
                "dropped unanswered WebTransport request outside a Tokio runtime; \
                 unable to send the automatic rejection"
            );
            return;
        };

        runtime.spawn(async move {
            if let Err(error) = connect
                .reject(http::StatusCode::INTERNAL_SERVER_ERROR)
                .await
            {
                tracing::warn!(
                    %url,
                    %error,
                    "failed to send automatic rejection for dropped WebTransport request"
                );
            } else {
                tracing::warn!(
                    %url,
                    status = http::StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                    "automatically rejected dropped unanswered WebTransport request"
                );
            }
            drop((conn, settings, driver));
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builder_records_handshake_admission_limits() {
        let limit = NonZeroUsize::new(17).unwrap();
        let builder = ServerBuilder::new()
            .with_handshake_timeout(Duration::from_secs(9))
            .with_max_pending_handshakes(limit);
        assert_eq!(builder.handshake_timeout, Some(Duration::from_secs(9)));
        assert_eq!(builder.max_pending_handshakes, limit);
    }
}
