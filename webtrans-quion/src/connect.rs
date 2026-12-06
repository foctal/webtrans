//! HTTP/3 CONNECT request/response handling for WebTransport sessions.

use webtrans_proto::{ConnectRequest, ConnectResponse, VarInt};

use thiserror::Error;
use url::Url;

#[derive(Error, Debug, Clone)]
pub enum ConnectError {
    #[error("quic stream was closed early")]
    UnexpectedEnd,

    #[error("protocol error: {0}")]
    ProtoError(#[from] webtrans_proto::ConnectError),

    #[error("connection error")]
    ConnectionError(#[from] quion::ConnectionError),

    #[error("read error")]
    ReadError(#[from] quion::ReadError),

    #[error("write error")]
    WriteError(#[from] quion::WriteError),

    #[error("http error status: {0}")]
    ErrorStatus(http::StatusCode),
}

pub struct Connect {
    // The CONNECT request sent by the client.
    request: ConnectRequest,
    pub(super) origin: Option<String>,

    // Keep references to send/recv streams so they remain open until drop.
    send: quion::SendStream,

    #[allow(dead_code)]
    recv: quion::RecvStream,
}

impl Connect {
    pub async fn accept(conn: &quion::Connection) -> Result<Self, ConnectError> {
        // Accept the stream used for the HTTP CONNECT request.
        // Any other request type is treated as an error.
        let (send, mut recv) = conn.accept_bi().await?;

        let (request, origin) = ConnectRequest::read_with_origin(&mut recv).await?;
        tracing::debug!("received CONNECT request: {request:?}");

        // The request decoded successfully, so we can respond.
        Ok(Self {
            request,
            origin,
            send,
            recv,
        })
    }

    // Called by the server to send a response to the client.
    pub async fn respond(&mut self, status: http::StatusCode) -> Result<(), ConnectError> {
        let resp = ConnectResponse { status };

        tracing::debug!("sending CONNECT response: {resp:?}");
        resp.write(&mut self.send).await?;

        Ok(())
    }

    pub async fn reject(&mut self, status: http::StatusCode) -> Result<(), ConnectError> {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        tokio::time::timeout_at(deadline, self.respond(status))
            .await
            .map_err(|_| {
                webtrans_proto::ConnectError::from(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "timed out writing CONNECT rejection",
                ))
            })??;
        self.send
            .finish()
            .map_err(|_| ConnectError::UnexpectedEnd)?;
        // Retain the control streams until the rejection is acknowledged or the deadline expires.
        let _ = tokio::time::timeout_at(deadline, self.send.stopped()).await;
        Ok(())
    }

    pub async fn open(conn: &quion::Connection, url: Url) -> Result<Self, ConnectError> {
        // Create a stream for sending the CONNECT request.
        let (mut send, mut recv) = conn.open_bi().await?;

        // Create a CONNECT request to send using HTTP/3.
        let request = ConnectRequest { url };

        tracing::debug!("sending CONNECT request: {request:?}");
        request.write(&mut send).await?;

        let response = loop {
            let response = ConnectResponse::read(&mut recv).await?;
            if !response.status.is_informational()
                || response.status == http::StatusCode::SWITCHING_PROTOCOLS
            {
                break response;
            }
        };
        tracing::debug!("received CONNECT response: {response:?}");

        if !response.status.is_success() {
            return Err(ConnectError::ErrorStatus(response.status));
        }

        Ok(Self {
            request,
            origin: None,
            send,
            recv,
        })
    }

    // The session ID is the stream ID of the CONNECT request.
    pub fn session_id(&self) -> VarInt {
        let stream_id = self.send.id().expect("connected streams have IDs").0;
        VarInt::try_from(stream_id.into_inner()).unwrap()
    }

    // The URL from the CONNECT request.
    pub fn url(&self) -> &Url {
        &self.request.url
    }

    pub(super) fn into_inner(self) -> (quion::SendStream, quion::RecvStream) {
        (self.send, self.recv)
    }
}
