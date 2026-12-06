use crate::Error;
use bytes::Buf;
use futures_io::AsyncWrite;
use js_sys::{Reflect, Uint8Array};
use std::{
    future::{Future, poll_fn},
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};
use wasm_bindgen::JsValue;
use wasm_bindgen_futures::JsFuture;
use web_sys::{WebTransportSendStream, WritableStreamDefaultWriter};

/// A byte stream sent to the remote peer.
pub struct SendStream {
    stream: WebTransportSendStream,
    writer: WritableStreamDefaultWriter,
    pending: Option<JsFuture>,
    is_closed: bool,
}

impl SendStream {
    pub(super) fn new(stream: WebTransportSendStream) -> Result<Self, Error> {
        let writer = WritableStreamDefaultWriter::new(&stream)?;
        Ok(Self {
            stream,
            writer,
            pending: None,
            is_closed: false,
        })
    }

    fn poll_pending(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        if let Some(future) = &mut self.pending {
            let result = ready!(Pin::new(future).poll(cx));
            self.pending = None;
            if let Err(error) = result {
                self.is_closed = true;
                return Poll::Ready(Err(error.into()));
            }
        }
        Poll::Ready(Ok(()))
    }

    fn poll_chunk(&mut self, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<Result<usize, Error>> {
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }
        ready!(self.poll_pending(cx))?;
        if self.is_closed {
            return Poll::Ready(Err(Error::Unknown("stream is already closed".into())));
        }
        let chunk = &bytes[..bytes.len().min(64 * 1024)];
        self.pending = Some(
            self.writer
                .write_with_chunk(&Uint8Array::from(chunk))
                .into(),
        );
        Poll::Ready(Ok(chunk.len()))
    }

    /// Write all bytes and wait for the browser to accept the final chunk.
    pub async fn write(&mut self, mut buf: &[u8]) -> Result<(), Error> {
        while !buf.is_empty() {
            self.write_buf(&mut buf).await?;
        }
        poll_fn(|cx| self.poll_pending(cx)).await
    }

    /// Queue the next chunk and advance the buffer by the number of bytes accepted.
    pub async fn write_buf<B: Buf>(&mut self, buf: &mut B) -> Result<usize, Error> {
        let size = poll_fn(|cx| self.poll_chunk(cx, buf.chunk())).await?;
        buf.advance(size);
        Ok(size)
    }

    fn abort(&mut self, reason: &JsValue) {
        self.is_closed = true;
        self.pending = Some(self.writer.abort_with_reason(reason).into());
    }

    /// Reset the stream with a local diagnostic message.
    pub fn reset(&mut self, reason: &str) {
        self.abort(&reason.into());
    }

    /// Close the stream after flushing pending writes.
    pub fn finish(&mut self) -> Result<(), Error> {
        if !self.is_closed {
            if self.pending.is_some() {
                return Err(Error::Unknown("flush pending writes before finish".into()));
            }
            self.pending = Some(self.writer.close().into());
            self.is_closed = true;
        }
        Ok(())
    }

    /// Set the browser send order. Higher values are sent first.
    pub fn set_priority(&mut self, priority: i32) -> Result<(), Error> {
        Reflect::set(&self.stream, &"sendOrder".into(), &priority.into())
            .map(|_| ())
            .map_err(Into::into)
    }

    /// Wait for stream closure and return the peer's stream error code, if any.
    pub async fn closed(&self) -> Result<Option<u8>, Error> {
        crate::error::stream_closed(self.writer.closed()).await
    }
}

impl Drop for SendStream {
    fn drop(&mut self) {
        if !self.is_closed {
            if self.pending.is_some() {
                self.reset("dropped with pending write");
            } else {
                let _ = self.finish();
            }
        }
        self.writer.release_lock();
    }
}

impl AsyncWrite for SendStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_chunk(cx, buf)
            .map_err(|e| io::Error::other(e.to_string()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_pending(cx)
            .map_err(|e| io::Error::other(e.to_string()))
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.as_mut().poll_flush(cx))?;
        self.finish().map_err(|e| io::Error::other(e.to_string()))?;
        self.poll_flush(cx)
    }
}

#[cfg(target_family = "wasm")]
impl webtrans_trait::SendStream for SendStream {
    type Error = Error;

    async fn write(&mut self, buf: &[u8]) -> Result<usize, Self::Error> {
        Self::write(self, buf).await?;
        Ok(buf.len())
    }

    fn set_priority(&mut self, order: u8) {
        let _ = Self::set_priority(self, -i32::from(order));
    }

    fn finish(&mut self) -> Result<(), Self::Error> {
        Self::finish(self)
    }

    fn reset(&mut self, code: u32) {
        self.abort(&crate::error::stream_reason(code));
    }

    async fn closed(&mut self) -> Result<(), Self::Error> {
        JsFuture::from(self.writer.closed()).await?;
        Ok(())
    }
}

#[cfg(all(test, target_arch = "wasm32"))]
mod tests {
    use super::*;
    use futures::{io::AsyncWriteExt, poll};
    use wasm_bindgen::prelude::*;
    use wasm_bindgen_test::*;

    #[wasm_bindgen(inline_js = "
        export function controlledWriter() {
            let release;
            const gate = new Promise(resolve => { release = resolve; });
            const chunks = [];
            const stream = new WritableStream({write(chunk) {
                chunks.push(Array.from(chunk));
                return chunks.length === 1 ? gate : Promise.resolve();
            }});
            stream.release = release;
            stream.chunks = chunks;
            return stream;
        }
        export function releaseWriter(stream) { stream.release(); }
        export function writtenBytes(stream) { return new Uint8Array(stream.chunks.flat()); }
    ")]
    extern "C" {
        fn controlledWriter() -> web_sys::WritableStream;
        fn releaseWriter(stream: &web_sys::WritableStream);
        fn writtenBytes(stream: &web_sys::WritableStream) -> Uint8Array;
    }

    #[wasm_bindgen_test(async)]
    async fn trait_reset_preserves_browser_error_code() {
        use webtrans_trait::Error as _;
        let raw = controlledWriter();
        let mut stream = SendStream::new(raw.unchecked_into()).unwrap();
        webtrans_trait::SendStream::reset(&mut stream, 42);
        let err = webtrans_trait::SendStream::closed(&mut stream)
            .await
            .unwrap_err();
        assert_eq!(err.stream_error(), Some(42));
    }

    #[wasm_bindgen_test(async)]
    async fn buffered_write_reports_acceptance_before_waiting_for_js() {
        let raw = controlledWriter();
        let mut stream = SendStream::new(raw.clone().unchecked_into()).unwrap();
        let mut first = Box::pin(AsyncWriteExt::write(&mut stream, b"first"));
        assert!(matches!(poll!(first.as_mut()), Poll::Ready(Ok(5))));
        drop(first);
        {
            let mut next = Box::pin(AsyncWriteExt::write(&mut stream, b"discarded"));
            assert!(poll!(next.as_mut()).is_pending());
        }
        assert!(stream.finish().is_err());
        releaseWriter(&raw);
        assert_eq!(AsyncWriteExt::write(&mut stream, b"x").await.unwrap(), 1);
        stream.flush().await.unwrap();
        assert_eq!(writtenBytes(&raw).to_vec(), b"firstx");
        AsyncWriteExt::close(&mut stream).await.unwrap();
    }
}
