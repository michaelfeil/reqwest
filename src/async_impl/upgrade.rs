use std::pin::Pin;
use std::task::{self, Poll};
use std::{fmt, io};

use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// An upgraded HTTP connection.
pub struct Upgraded {
    inner: TokioIo<hyper::upgrade::Upgraded>,
    #[cfg(feature = "http2")]
    _h2_flight: Option<std::sync::Arc<super::http2_pool::Flight>>,
}

impl AsyncRead for Upgraded {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Upgraded {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

impl fmt::Debug for Upgraded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Upgraded").finish()
    }
}

impl From<hyper::upgrade::Upgraded> for Upgraded {
    fn from(inner: hyper::upgrade::Upgraded) -> Self {
        Upgraded {
            inner: TokioIo::new(inner),
            #[cfg(feature = "http2")]
            _h2_flight: None,
        }
    }
}

impl super::response::Response {
    /// Consumes the response and returns a future for a possible HTTP upgrade.
    pub async fn upgrade(self) -> crate::Result<Upgraded> {
        let mut response = self.res;
        #[cfg(feature = "http2")]
        let h2_flight = response
            .extensions_mut()
            .remove::<std::sync::Arc<super::http2_pool::Flight>>();
        let upgrade = hyper::upgrade::on(&mut response);
        drop(response);
        let upgraded = upgrade.await.map(Upgraded::from).map_err(crate::error::upgrade)?;
        #[cfg(feature = "http2")]
        let upgraded = Upgraded {
            _h2_flight: h2_flight,
            ..upgraded
        };
        Ok(upgraded)
    }
}
