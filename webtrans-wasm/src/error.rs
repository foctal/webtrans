use wasm_bindgen::prelude::*;

/// A WebTransport error classified by source.
#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error("webtransport session closed: code={code} reason={reason}")]
    /// Session closed cleanly with application-provided details.
    SessionClosed {
        /// Application close code.
        code: u32,
        /// Application close reason.
        reason: String,
    },

    #[error("webtransport session error: {0:?}")]
    Session(web_sys::WebTransportError),

    #[error("webtransport stream error: {0:?}")]
    Stream(web_sys::WebTransportError),

    #[error("web streams error: {0:?}")]
    Streams(#[from] web_streams::Error),

    #[error("unknown error: {0:?}")]
    Unknown(JsValue),
}

impl Error {
    /// Return the stream error code if it fits in eight bits.
    pub fn code(&self) -> Option<u8> {
        match self {
            Error::SessionClosed { .. } => None,
            Error::Session(e) | Error::Stream(e) => {
                browser_stream_code(e).and_then(|code| u8::try_from(code).ok())
            }
            _ => None,
        }
    }
}

impl From<JsValue> for Error {
    /// Convert a generic `JsValue` into a `WebTransportError` when possible, otherwise `Error::Unknown`.
    fn from(v: JsValue) -> Self {
        if let Some(e) = v.dyn_ref::<web_sys::WebTransportError>().cloned() {
            match e.source() {
                web_sys::WebTransportErrorSource::Stream => Error::Stream(e),
                web_sys::WebTransportErrorSource::Session => Error::Session(e),
                _ => Error::Unknown(v),
            }
        } else {
            Error::Unknown(v)
        }
    }
}

#[cfg(target_family = "wasm")]
impl webtrans_trait::Error for Error {
    fn session_error(&self) -> Option<(u32, String)> {
        match self {
            Error::SessionClosed { code, reason } => Some((*code, reason.clone())),
            Error::Session(err) => browser_stream_code(err).map(|code| (code, format!("{err:?}"))),
            _ => None,
        }
    }

    fn stream_error(&self) -> Option<u32> {
        match self {
            Error::Stream(err) => browser_stream_code(err),
            _ => None,
        }
    }
}

pub(crate) async fn stream_closed(promise: js_sys::Promise) -> Result<Option<u8>, Error> {
    match wasm_bindgen_futures::JsFuture::from(promise).await {
        Ok(_) => Ok(None),
        Err(value) => {
            let error = Error::from(value);
            error.code().map(Some).ok_or(error)
        }
    }
}

#[cfg(target_family = "wasm")]
pub(crate) fn stream_reason(code: u32) -> JsValue {
    let options = web_sys::WebTransportErrorOptions::new();
    options.set_source(web_sys::WebTransportErrorSource::Stream);
    let make_error = || -> Result<JsValue, JsValue> {
        js_sys::Reflect::set(&options, &"streamErrorCode".into(), &code.into())?;
        if let Ok(error) = web_sys::WebTransportError::new_with_message_and_options("", &options)
            && browser_stream_code(&error) == Some(code)
        {
            return Ok(error.into());
        }
        // Older browsers take a single options dictionary.
        let constructor: js_sys::Function =
            js_sys::Reflect::get(&js_sys::global(), &"WebTransportError".into())?.dyn_into()?;
        js_sys::Reflect::construct(&constructor, &js_sys::Array::of1(&options))
    };
    make_error().unwrap_or_else(|error| error)
}

fn browser_stream_code(error: &web_sys::WebTransportError) -> Option<u32> {
    js_sys::Reflect::get(error, &"streamErrorCode".into())
        .ok()?
        .as_f64()
        .map(|code| code as u32)
}
