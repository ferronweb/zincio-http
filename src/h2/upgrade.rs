use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use bytes::{Buf, Bytes};
use futures_util::StreamExt;
use tokio::io::{AsyncWrite, ReadBuf};

use crate::upgrade_bridge::UpgradedSendStreamBridge;

/// Splits a request stream into read and write halves for an upgrade.
#[inline]
pub(super) fn pair(
    inner_rx: kanal::AsyncReceiver<super::stream::BodyMsg>,
    inner_tx: kanal::AsyncSender<super::stream::StreamMsg>,
    reset_rx: kanal::AsyncReceiver<u32>,
    wake_tx: kanal::AsyncSender<()>,
) -> (H2Upgraded, UpgradedSendStreamTask) {
    let (send_stream, rx, error_tx) = UpgradedSendStreamBridge::channel();

    (
        H2Upgraded {
            send_stream,
            inner: Arc::new(inner_rx),
            inner_fut: None,
            buf: Bytes::new(),
        },
        UpgradedSendStreamTask {
            inner: Arc::new(inner_tx),
            inner_fut: None,
            rx: Arc::new(rx),
            rx_fut: None,
            error_tx: Some(error_tx),
            reset_rx,
            wake_tx,
            end: false,
        },
    )
}

/// The read half of an upgraded stream.
pub(super) struct H2Upgraded {
    send_stream: UpgradedSendStreamBridge,
    inner_fut: Option<kanal::ReceiveStream<'static, super::stream::BodyMsg>>,
    // In an `Arc`, so the borrow held by `inner_fut` holds when the half moves.
    inner: Arc<kanal::AsyncReceiver<super::stream::BodyMsg>>,
    buf: Bytes,
}

impl tokio::io::AsyncRead for H2Upgraded {
    #[inline]
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        read_buf: &mut ReadBuf<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        // The request may not have been fully read when the upgrade happened;
        // drain whatever the stream still holds as raw bytes.
        if self.buf.is_empty() {
            self.buf = loop {
                let fut = if let Some(fut) = &mut self.inner_fut {
                    fut
                } else {
                    let stream = self.inner.stream();
                    // SAFETY: the stream borrows the receiver inside the `Arc`, which
                    // keeps its address when `self` moves and is dropped after `inner_fut`.
                    let stream = unsafe {
                        std::mem::transmute::<
                            kanal::ReceiveStream<'_, super::stream::BodyMsg>,
                            kanal::ReceiveStream<'static, super::stream::BodyMsg>,
                        >(stream)
                    };
                    self.inner_fut = Some(stream);
                    self.inner_fut.as_mut().expect("inner_fut is Some")
                };
                match fut.poll_next_unpin(cx) {
                    Poll::Ready(None) | Poll::Ready(Some(super::stream::BodyMsg::EndStream)) => {
                        self.inner_fut = None;
                        return Poll::Ready(Ok(()));
                    }
                    Poll::Ready(Some(super::stream::BodyMsg::Data(buf)))
                        if !buf.has_remaining() =>
                    {
                        self.inner_fut = None;
                        continue;
                    }
                    Poll::Ready(Some(super::stream::BodyMsg::Data(mut buf))) => {
                        self.inner_fut = None;
                        break buf.copy_to_bytes(buf.remaining());
                    }
                    Poll::Ready(Some(super::stream::BodyMsg::Trailers(_))) => {
                        self.inner_fut = None;
                        return Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "client sent unexpected trailers",
                        )));
                    }

                    Poll::Pending => return Poll::Pending,
                }
            };
        }
        let cnt = std::cmp::min(self.buf.len(), read_buf.remaining());
        read_buf.put_slice(&self.buf[..cnt]);
        self.buf.advance(cnt);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for H2Upgraded {
    #[inline]
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, std::io::Error>> {
        Pin::new(&mut self.send_stream).poll_write(cx, buf)
    }

    #[inline]
    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        Pin::new(&mut self.send_stream).poll_flush(cx)
    }

    #[inline]
    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        Pin::new(&mut self.send_stream).poll_shutdown(cx)
    }
}

/// Drives the send half of an upgraded stream.
pub(super) struct UpgradedSendStreamTask {
    inner_fut: Option<Pin<Box<kanal::SendFuture<'static, super::stream::StreamMsg>>>>,
    // In an `Arc`, so the borrow held by `inner_fut` holds when the task moves.
    inner: Arc<kanal::AsyncSender<super::stream::StreamMsg>>,
    #[allow(clippy::type_complexity)]
    rx_fut: Option<Pin<Box<kanal::ReceiveFuture<'static, Box<[u8]>>>>>,
    // In an `Arc`, so the borrow held by `rx_fut` holds when the task moves.
    rx: Arc<kanal::AsyncReceiver<Box<[u8]>>>,
    error_tx: Option<oneshot::Sender<std::io::Error>>,
    reset_rx: kanal::AsyncReceiver<u32>,
    wake_tx: kanal::AsyncSender<()>,
    end: bool,
}

impl UpgradedSendStreamTask {
    #[inline]
    fn tick(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), std::io::Error>> {
        let this = self.get_mut();
        let mut flush = false;

        // Manual `select()` over the in-flight send future and the consumer's
        // write channel, so the task lives no longer than necessary.
        loop {
            if let Some(mut fut) = this.inner_fut.take() {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(Ok(())) => {
                        if !this.end {
                            flush = true;
                        }
                    }
                    Poll::Ready(Err(_)) => {
                        return Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "request stream closed",
                        )));
                    }
                    Poll::Pending => {
                        this.inner_fut = Some(fut);
                        if flush {
                            let _ = this.wake_tx.try_send(());
                        }
                        return Poll::Pending;
                    }
                }
            }

            if this.end {
                return Poll::Ready(Ok(()));
            }

            match std::pin::pin!(this.reset_rx.recv()).poll(cx) {
                Poll::Ready(_) => {
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "request stream reset",
                    )))
                }
                Poll::Pending => {}
            }

            let rx_fut = if let Some(fut) = &mut this.rx_fut {
                fut
            } else {
                let fut = this.rx.recv();
                // SAFETY: the future borrows the receiver inside the `Arc`, which
                // keeps its address when `self` moves and is dropped after `rx_fut`.
                let fut = unsafe {
                    std::mem::transmute::<
                        kanal::ReceiveFuture<'_, Box<[u8]>>,
                        kanal::ReceiveFuture<'static, Box<[u8]>>,
                    >(fut)
                };
                this.rx_fut = Some(Box::pin(fut));
                this.rx_fut.as_mut().expect("rx_fut is Some")
            };

            match std::pin::pin!(rx_fut).poll(cx) {
                Poll::Ready(Ok(cursor)) => {
                    this.rx_fut = None;
                    if cursor.is_empty() {
                        continue; // Nothing to send...
                    }
                    let msg = super::stream::StreamMsg::Data {
                        data: Bytes::from_owner(cursor),
                        end_stream: false,
                    };
                    let inner_fut = this.inner.send(msg);
                    // SAFETY: the future borrows the sender inside the `Arc`, which keeps
                    // its address when `self` moves and is dropped after `inner_fut`.
                    let inner_fut = unsafe {
                        std::mem::transmute::<
                            kanal::SendFuture<'_, super::stream::StreamMsg>,
                            kanal::SendFuture<'static, super::stream::StreamMsg>,
                        >(inner_fut)
                    };
                    this.inner_fut = Some(Box::pin(inner_fut));
                }
                Poll::Ready(Err(_)) => {
                    this.rx_fut = None;
                    let msg = super::stream::StreamMsg::Data {
                        data: Bytes::new(),
                        end_stream: true,
                    };
                    let inner_fut = this.inner.send(msg);
                    // SAFETY: the future borrows the sender inside the `Arc`, which keeps
                    // its address when `self` moves and is dropped after `inner_fut`.
                    let inner_fut = unsafe {
                        std::mem::transmute::<
                            kanal::SendFuture<'_, super::stream::StreamMsg>,
                            kanal::SendFuture<'static, super::stream::StreamMsg>,
                        >(inner_fut)
                    };
                    this.inner_fut = Some(Box::pin(inner_fut));
                    this.end = true;
                }
                Poll::Pending => {
                    if flush {
                        let _ = this.wake_tx.try_send(());
                    }
                    return Poll::Pending;
                }
            }
        }
    }
}

impl Future for UpgradedSendStreamTask {
    type Output = ();

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.as_mut().tick(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(()),
            Poll::Ready(Err(err)) => {
                if let Some(tx) = self.error_tx.take() {
                    let _ = tx.send(err);
                }
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::h2::stream::{BodyMsg, StreamMsg};
    use tokio::io::AsyncRead;

    #[test]
    fn pending_waits_survive_moving_the_halves() {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let (body_tx, body_rx) = kanal::bounded_async(8);
        let (msg_tx, msg_rx) = kanal::bounded_async(8);
        let (_reset_tx, reset_rx) = kanal::bounded_async(1);
        let (wake_tx, _wake_rx) = kanal::bounded_async(1);
        let (upgraded, task) = pair(body_rx, msg_tx, reset_rx, wake_tx);
        let (mut upgraded, mut task) = (Box::new(upgraded), Box::new(task));

        let mut buf = [0u8; 8];
        let mut read_buf = ReadBuf::new(&mut buf);
        assert!(Pin::new(&mut *upgraded)
            .poll_read(&mut cx, &mut read_buf)
            .is_pending());
        assert!(Pin::new(&mut *task).tick(&mut cx).is_pending());

        let (moved_upgraded, moved_task) = (*upgraded, *task);
        let (mut upgraded, mut task) = (Box::new(moved_upgraded), Box::new(moved_task));
        body_tx
            .try_send(BodyMsg::Data(Bytes::from_static(b"in")))
            .unwrap();
        assert!(Pin::new(&mut *upgraded)
            .poll_read(&mut cx, &mut read_buf)
            .is_ready());
        assert_eq!(read_buf.filled(), b"in");
        assert!(Pin::new(&mut *upgraded)
            .poll_write(&mut cx, b"out")
            .is_ready());
        assert!(Pin::new(&mut *task).tick(&mut cx).is_pending());
        assert!(matches!(
            msg_rx.try_recv(),
            Ok(Some(StreamMsg::Data { .. }))
        ));
    }
}
