use std::{cell::RefCell, sync::Arc};

use tokio::io::{AsyncRead, AsyncWrite};

/// Splits an I/O object into two read and write wrapper types
#[inline]
pub fn io_wrap<Io>(io: Io) -> (IoWrapRead<Io>, IoWrapWrite<Io>) {
    let inner = Arc::new(RefCell::new(io));
    (
        IoWrapRead {
            inner: Arc::clone(&inner),
        },
        IoWrapWrite { inner },
    )
}

/// Joins two read and write wrapper types into an I/O object. Panics when types lead to different I/O types
#[inline]
pub fn io_join<Io>(r: IoWrapRead<Io>, w: IoWrapWrite<Io>) -> Io {
    if !Arc::ptr_eq(&r.inner, &w.inner) {
        panic!("reader and writer wrappers belongs to different objects");
    }

    drop(w);
    Arc::into_inner(r.inner)
        .expect("invalid I/O wrapper state")
        .into_inner()
}

/// An internal I/O wrapper type used for sharing I/O via a RefCell (read side)
pub struct IoWrapRead<Io> {
    inner: Arc<RefCell<Io>>,
}

/// An internal I/O wrapper type used for sharing I/O via a RefCell (write side)
pub struct IoWrapWrite<Io> {
    inner: Arc<RefCell<Io>>,
}

impl<Io> IoWrapWrite<Io> {
    /// Borrows the internal I/O type for use in zerocopy
    ///
    /// # Safety
    ///
    /// This function is intended to access the I/O from within the zerocopy context.
    /// The caller must make sure to not perform an use-after-free function, nor use
    /// other built-in write functions from I/O type.
    #[allow(clippy::mut_from_ref)]
    #[inline]
    pub unsafe fn borrow_for_zerocopy(&self) -> &mut Io {
        &mut *self.inner.as_ptr()
    }
}

impl<Io> AsyncRead for IoWrapRead<Io>
where
    Io: AsyncRead + Unpin + 'static,
{
    #[inline]
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut *self.inner.borrow_mut()).poll_read(cx, buf)
    }
}

impl<Io> AsyncWrite for IoWrapWrite<Io>
where
    Io: AsyncWrite + Unpin + 'static,
{
    #[inline]
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut *self.inner.borrow_mut()).poll_write(cx, buf)
    }

    #[inline]
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut *self.inner.borrow_mut()).poll_flush(cx)
    }

    #[inline]
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut *self.inner.borrow_mut()).poll_shutdown(cx)
    }

    #[inline]
    fn poll_write_vectored(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut *self.inner.borrow_mut()).poll_write_vectored(cx, bufs)
    }

    #[inline]
    fn is_write_vectored(&self) -> bool {
        self.inner.borrow().is_write_vectored()
    }
}

unsafe impl<Io: Send> Send for IoWrapRead<Io> {}
unsafe impl<Io: Sync> Sync for IoWrapRead<Io> {}

unsafe impl<Io: Send> Send for IoWrapWrite<Io> {}
unsafe impl<Io: Sync> Sync for IoWrapWrite<Io> {}
