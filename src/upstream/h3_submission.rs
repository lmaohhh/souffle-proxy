//! Submission-aware h3 QUIC adapter. A task-scoped flag follows the request's
//! newly opened bidi stream, not a connection-global counter. Waiting for QUIC
//! stream capacity and rejected header construction are known-unsent; handing a
//! queued HEADERS frame to the transport is submitted/ambiguous, never refundable.
use bytes::Bytes;
use h3::quic::{self, ConnectionErrorIncoming, StreamErrorIncoming, WriteBuf};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    task::{Context, Poll},
};

tokio::task_local! { static SUBMISSION: Arc<AtomicBool>; }

pub(super) struct Reservation<'a> {
    allowance: Option<&'a mut crate::codex::controller::Allowance>,
    marker: Arc<AtomicBool>,
}
impl<'a> Reservation<'a> {
    pub(super) fn new(
        allowance: Option<&'a mut crate::codex::controller::Allowance>,
    ) -> Result<Self, &'static str> {
        let mut allowance = allowance;
        if let Some(allowance) = allowance.as_deref_mut() {
            allowance.submitted()?;
        }
        // Construct the refundable owner only AFTER successful reservation.
        Ok(Self {
            allowance,
            marker: Arc::new(AtomicBool::new(false)),
        })
    }
    pub(super) async fn scope<F: std::future::Future>(&self, future: F) -> F::Output {
        SUBMISSION.scope(self.marker.clone(), future).await
    }
}
impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !self.marker.load(Ordering::Acquire) {
            if let Some(allowance) = self.allowance.as_deref_mut() {
                allowance.refund_known_unsent();
            }
        }
    }
}

pub(super) struct Connection(pub(super) h3_quinn::Connection);
#[derive(Clone)]
pub(super) struct OpenStreams(h3_quinn::OpenStreams);
pub(crate) struct Bidi<T> {
    inner: T,
    marker: Option<Arc<AtomicBool>>,
    queued: bool,
}
impl<T> Bidi<T> {
    fn new(inner: T) -> Self {
        Self {
            inner,
            marker: SUBMISSION.try_with(Arc::clone).ok(),
            queued: false,
        }
    }
}
impl quic::OpenStreams<Bytes> for Connection {
    type SendStream = h3_quinn::SendStream<Bytes>;
    type BidiStream = Bidi<h3_quinn::BidiStream<Bytes>>;
    fn poll_open_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, StreamErrorIncoming>> {
        self.0
            .poll_open_bidi(cx)
            .map(|result| result.map(Bidi::new))
    }
    fn poll_open_send(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::SendStream, StreamErrorIncoming>> {
        self.0.poll_open_send(cx)
    }
    fn close(&mut self, code: h3::error::Code, reason: &[u8]) {
        <h3_quinn::Connection as quic::OpenStreams<Bytes>>::close(&mut self.0, code, reason);
    }
}
impl quic::Connection<Bytes> for Connection {
    type RecvStream = h3_quinn::RecvStream;
    type OpenStreams = OpenStreams;
    fn poll_accept_recv(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::RecvStream, ConnectionErrorIncoming>> {
        <h3_quinn::Connection as quic::Connection<Bytes>>::poll_accept_recv(&mut self.0, cx)
    }
    fn poll_accept_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, ConnectionErrorIncoming>> {
        self.0
            .poll_accept_bidi(cx)
            .map(|result| result.map(Bidi::new))
    }
    fn opener(&self) -> Self::OpenStreams {
        OpenStreams(<h3_quinn::Connection as quic::Connection<Bytes>>::opener(
            &self.0,
        ))
    }
}
impl quic::OpenStreams<Bytes> for OpenStreams {
    type SendStream = h3_quinn::SendStream<Bytes>;
    type BidiStream = Bidi<h3_quinn::BidiStream<Bytes>>;
    fn poll_open_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, StreamErrorIncoming>> {
        self.0
            .poll_open_bidi(cx)
            .map(|result| result.map(Bidi::new))
    }
    fn poll_open_send(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::SendStream, StreamErrorIncoming>> {
        self.0.poll_open_send(cx)
    }
    fn close(&mut self, code: h3::error::Code, reason: &[u8]) {
        <h3_quinn::OpenStreams as quic::OpenStreams<Bytes>>::close(&mut self.0, code, reason);
    }
}
impl<T: quic::SendStream<Bytes>> quic::SendStream<Bytes> for Bidi<T> {
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        if self.queued {
            if let Some(marker) = self.marker.take() {
                marker.store(true, Ordering::Release);
            }
        }
        self.inner.poll_ready(cx)
    }
    fn send_data<D: Into<WriteBuf<Bytes>>>(&mut self, data: D) -> Result<(), StreamErrorIncoming> {
        self.inner.send_data(data)?;
        self.queued = true;
        Ok(())
    }
    fn poll_finish(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        self.inner.poll_finish(cx)
    }
    fn reset(&mut self, code: u64) {
        self.inner.reset(code);
    }
    fn send_id(&self) -> quic::StreamId {
        self.inner.send_id()
    }
}
impl<T: quic::RecvStream> quic::RecvStream for Bidi<T> {
    type Buf = T::Buf;
    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Self::Buf>, StreamErrorIncoming>> {
        self.inner.poll_data(cx)
    }
    fn stop_sending(&mut self, code: u64) {
        self.inner.stop_sending(code);
    }
    fn recv_id(&self) -> quic::StreamId {
        self.inner.recv_id()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codex::controller::Allowance;
    #[tokio::test]
    async fn canceled_capacity_wait_refunds_but_handed_off_headers_never_do() {
        let mut allowance = Allowance::new(20);
        {
            let reservation = Reservation::new(Some(&mut allowance)).unwrap();
            assert!(tokio::time::timeout(
                std::time::Duration::from_millis(1),
                reservation.scope(std::future::pending::<()>())
            )
            .await
            .is_err());
        }
        assert_eq!(allowance.used(), 0);
        {
            let reservation = Reservation::new(Some(&mut allowance)).unwrap();
            reservation
                .scope(async {
                    SUBMISSION.with(|marker| marker.store(true, Ordering::Release));
                })
                .await;
        }
        assert_eq!(allowance.used(), 1);
    }
    struct FakeSend;
    impl quic::SendStream<Bytes> for FakeSend {
        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
            Poll::Pending
        }
        fn send_data<D: Into<WriteBuf<Bytes>>>(&mut self, _: D) -> Result<(), StreamErrorIncoming> {
            Ok(())
        }
        fn poll_finish(&mut self, _: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
            Poll::Ready(Ok(()))
        }
        fn reset(&mut self, _: u64) {}
        fn send_id(&self) -> quic::StreamId {
            quic::StreamId::try_from(0).unwrap()
        }
    }
    #[tokio::test]
    async fn adapter_marks_only_a_queued_header_handoff_not_stream_readiness() {
        use quic::SendStream;
        let flag = Arc::new(AtomicBool::new(false));
        SUBMISSION
            .scope(flag.clone(), async {
                let mut stream = Bidi::new(FakeSend);
                let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
                assert!(stream.poll_ready(&mut cx).is_pending());
                assert!(!flag.load(Ordering::Acquire));
                stream.queued = true; // Authored seam: h3 has successfully queued a HEADERS frame.
                assert!(!flag.load(Ordering::Acquire));
                assert!(stream.poll_ready(&mut cx).is_pending());
                assert!(flag.load(Ordering::Acquire));
            })
            .await;
    }

    #[test]
    fn refused_reservation_never_refunds_an_older_submission() {
        let mut allowance = Allowance::new(1);
        allowance.submitted().unwrap();
        assert!(Reservation::new(Some(&mut allowance)).is_err());
        assert_eq!(allowance.used(), 1);
        assert_eq!(allowance.remaining(), 0);
    }

    #[tokio::test]
    async fn concurrent_task_scopes_do_not_share_submission_authority() {
        let a = Arc::new(AtomicBool::new(false));
        let b = Arc::new(AtomicBool::new(false));
        tokio::join!(
            SUBMISSION.scope(a.clone(), async {
                tokio::task::yield_now().await;
                SUBMISSION.with(|flag| flag.store(true, Ordering::Release));
            }),
            SUBMISSION.scope(b.clone(), async {
                tokio::task::yield_now().await;
            })
        );
        assert!(a.load(Ordering::Acquire));
        assert!(!b.load(Ordering::Acquire));
    }
}
