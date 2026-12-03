//! Times sampled updates up to the moment their bytes leave tonic for h2.
//!
//! tonic's encoder packs queued updates into one buffer and hands it to h2 only once it reaches
//! its yield threshold (32 KiB) or the update stream has nothing ready. An update encoded early
//! in a burst therefore waits for the ones encoded after it. `FilteredUpdate::encode_raw` queues
//! each sampled update with [`metrics::await_handoff`]; this body wrapper records them all when
//! the frame that holds them is returned to hyper.
//!
//! The encode runs synchronously inside the inner `poll_frame`, on this thread, so a thread-local
//! queue cleared before the call and drained after it holds exactly that frame's updates.

use {
    crate::metrics,
    futures::future::{MapOk, TryFutureExt},
    http::{Request, Response},
    hyper::body::{Frame, SizeHint},
    pin_project::pin_project,
    std::{
        pin::Pin,
        task::{Context, Poll},
    },
    tonic::codegen::{Body as HttpBody, Service},
    tower_layer::Layer,
};

/// Wraps a gRPC service so its response bodies record [`metrics::observe_handoff`].
#[derive(Debug, Clone, Copy, Default)]
pub struct HandoffTimingLayer;

impl<S> Layer<S> for HandoffTimingLayer {
    type Service = HandoffTimed<S>;

    fn layer(&self, service: S) -> Self::Service {
        HandoffTimed(service)
    }
}

#[derive(Debug, Clone)]
pub struct HandoffTimed<S>(S);

type WrapBody<B> = fn(Response<B>) -> Response<HandoffTimedBody<B>>;

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for HandoffTimed<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>>,
{
    type Response = Response<HandoffTimedBody<ResBody>>;
    type Error = S::Error;
    type Future = MapOk<S::Future, WrapBody<ResBody>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: Request<ReqBody>) -> Self::Future {
        let wrap: WrapBody<ResBody> = |response| response.map(HandoffTimedBody);
        self.0.call(request).map_ok(wrap)
    }
}

#[pin_project]
#[derive(Debug)]
pub struct HandoffTimedBody<B>(#[pin] B);

impl<B: HttpBody> HttpBody for HandoffTimedBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        metrics::clear_awaiting_handoff();
        let polled = self.project().0.poll_frame(cx);
        if matches!(polled, Poll::Ready(Some(Ok(_)))) {
            metrics::observe_handoff();
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.0.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        bytes::Bytes,
        prost_types::Timestamp,
        std::time::{Duration, SystemTime},
    };

    /// A body whose single frame "encodes" one sampled update, as tonic's encoder would.
    struct EncodesOneUpdate(bool);

    impl HttpBody for EncodesOneUpdate {
        type Data = Bytes;
        type Error = std::convert::Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            if std::mem::replace(&mut self.0, true) {
                return Poll::Ready(None);
            }
            let created_at = Timestamp::from(SystemTime::now() - Duration::from_millis(1));
            metrics::await_handoff("block_footer", created_at);
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"frame")))))
        }
    }

    #[test]
    fn records_updates_when_their_frame_is_handed_over_and_drops_stale_ones() {
        // Queued outside any wrapped body (e.g. a test's encode_to_vec): must not be counted.
        metrics::await_handoff("block_footer", Timestamp::from(SystemTime::now()));
        let before = metrics::handoff_count("block_footer");

        let mut body = HandoffTimedBody(EncodesOneUpdate(false));
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(
            Pin::new(&mut body).poll_frame(&mut cx),
            Poll::Ready(Some(Ok(_)))
        ));
        assert_eq!(metrics::handoff_count("block_footer"), before + 1);

        assert!(matches!(
            Pin::new(&mut body).poll_frame(&mut cx),
            Poll::Ready(None)
        ));
        assert_eq!(metrics::handoff_count("block_footer"), before + 1);
    }
}
