use crate::Error;
use bytes::{BufMut, Bytes};
use futures_io::AsyncRead;
use js_sys::Uint8Array;
use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;
use web_sys::{ReadableStreamDefaultReader, ReadableStreamReadResult, WebTransportReceiveStream};

/// A byte stream received from the remote peer.
pub struct RecvStream {
    reader: ReadableStreamDefaultReader,
    eof: bool,
    buffer: Bytes,
    pending: Option<JsFuture>,
}

impl RecvStream {
    pub(super) fn new(stream: WebTransportReceiveStream) -> Result<Self, Error> {
        Ok(Self {
            reader: ReadableStreamDefaultReader::new(&stream)?,
            eof: false,
            buffer: Bytes::new(),
            pending: None,
        })
    }

    /// Read at most the specified number of bytes. Cancelling retains the pending read.
    pub async fn read(&mut self, max: usize) -> Result<Option<Bytes>, Error> {
        std::future::poll_fn(|cx| self.poll_chunk(cx, max)).await
    }

    /// Fill the available space with the next chunk and advance the buffer.
    pub async fn read_buf<B: BufMut>(&mut self, buf: &mut B) -> Result<Option<usize>, Error> {
        let Some(chunk) = self.read(buf.remaining_mut()).await? else {
            return Ok(None);
        };
        let size = chunk.len();
        buf.put(chunk);
        Ok(Some(size))
    }

    fn cancel(&mut self, reason: &JsValue) {
        if !self.eof {
            self.eof = true;
            self.pending = None;
            self.buffer = Bytes::new();
            drop(JsFuture::from(self.reader.cancel_with_reason(reason)));
        }
    }

    /// Stop reading with a local diagnostic message.
    pub fn stop(&mut self, reason: &str) {
        self.cancel(&reason.into());
    }

    /// Wait for stream closure and return the peer's stream error code, if any.
    pub async fn closed(&self) -> Result<Option<u8>, Error> {
        crate::error::stream_closed(self.reader.closed()).await
    }

    fn poll_chunk(
        &mut self,
        cx: &mut Context<'_>,
        max: usize,
    ) -> Poll<Result<Option<Bytes>, Error>> {
        if max == 0 {
            return Poll::Ready(Ok(Some(Bytes::new())));
        }
        for _ in 0..16 {
            if !self.buffer.is_empty() {
                let size = max.min(self.buffer.len());
                return Poll::Ready(Ok(Some(self.buffer.split_to(size))));
            }
            if self.eof {
                return Poll::Ready(Ok(None));
            }
            let pending = self
                .pending
                .get_or_insert_with(|| self.reader.read().into());
            let result = ready!(Pin::new(pending).poll(cx));
            self.pending = None;
            let result: ReadableStreamReadResult = match result {
                Ok(value) => value.unchecked_into(),
                Err(error) => {
                    self.eof = true;
                    return Poll::Ready(Err(error.into()));
                }
            };
            if result.get_done() == Some(true) {
                self.eof = true;
                return Poll::Ready(Ok(None));
            }
            self.buffer = Bytes::from(result.get_value().unchecked_into::<Uint8Array>().to_vec());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl Drop for RecvStream {
    fn drop(&mut self) {
        self.stop("dropped");
        self.reader.release_lock();
    }
}

impl AsyncRead for RecvStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        match self.poll_chunk(cx, buf.len()) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(io::Error::other(error.to_string()))),
            Poll::Ready(Ok(None)) => Poll::Ready(Ok(0)),
            Poll::Ready(Ok(Some(chunk))) => {
                buf[..chunk.len()].copy_from_slice(&chunk);
                Poll::Ready(Ok(chunk.len()))
            }
        }
    }
}

#[cfg(target_family = "wasm")]
impl webtrans_trait::RecvStream for RecvStream {
    type Error = Error;

    async fn read(&mut self, dst: &mut [u8]) -> Result<Option<usize>, Self::Error> {
        let chunk = match Self::read(self, dst.len()).await? {
            Some(chunk) => chunk,
            None => return Ok(None),
        };

        let size = chunk.len();
        dst[..size].copy_from_slice(&chunk);

        Ok(Some(size))
    }

    fn stop(&mut self, code: u32) {
        self.cancel(&crate::error::stream_reason(code));
    }

    async fn closed(&mut self) -> Result<(), Self::Error> {
        JsFuture::from(self.reader.closed()).await?;
        Ok(())
    }
}

#[cfg(all(test, target_arch = "wasm32"))]
mod tests {
    use super::*;
    use futures::{io::AsyncReadExt, poll};
    use wasm_bindgen::prelude::*;
    use wasm_bindgen_test::*;

    #[wasm_bindgen(inline_js = "
        export function controlledReader() {
            let controller;
            const stream = new ReadableStream({start(c) { controller = c; }});
            stream.controller = controller;
            return stream;
        }
        export function deliver(stream) {
            stream.controller.enqueue(new Uint8Array([1,2,3,4]));
            stream.controller.close();
        }
    ")]
    extern "C" {
        fn controlledReader() -> web_sys::ReadableStream;
        fn deliver(stream: &web_sys::ReadableStream);
    }

    #[wasm_bindgen_test(async)]
    async fn cancelled_read_can_resume_through_either_api() {
        let raw = controlledReader();
        let mut stream = RecvStream::new(raw.clone().unchecked_into()).unwrap();
        assert_eq!(stream.read(0).await.unwrap().unwrap().len(), 0);
        {
            let mut pending = Box::pin(stream.read(2));
            assert!(poll!(pending.as_mut()).is_pending());
        }
        deliver(&raw);
        let mut first = [0; 1];
        AsyncReadExt::read_exact(&mut stream, &mut first)
            .await
            .unwrap();
        assert_eq!(first, [1]);
        assert_eq!(stream.read(2).await.unwrap().unwrap().as_ref(), &[2, 3]);
        assert_eq!(stream.read(2).await.unwrap().unwrap().as_ref(), &[4]);
        assert!(stream.read(2).await.unwrap().is_none());
        assert!(stream.read(2).await.unwrap().is_none());
    }
}
