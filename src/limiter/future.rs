//! The unboxed request-execution state machine for the rate-limit Service.

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use http::{Request, Response};
use pin_project_lite::pin_project;
use tower_service::Service;

use super::{
    RateLimitConfig, RateLimitError,
    policy::{PolicyDecision, RateLimitPolicy, ResponseMetadata, append_context},
    response::{MiddlewareResponse, ResponseFactory, append_inner_response_headers},
    store::PolicyFailureMode,
};

pin_project! {
    #[project = StateProj]
    #[project_replace = StateProjReplace]
    enum State<ReqBody, Inner, P, F>
    where
        Inner: Service<Request<ReqBody>>,
        P: RateLimitPolicy,
    {
        Policy {
            #[pin]
            future: P::Future,
            request: Request<ReqBody>,
            inner: Inner,
            config: Arc<RateLimitConfig>,
            factory: F,
        },
        Inner {
            #[pin]
            future: Inner::Future,
            metadata: Option<ResponseMetadata>,
        },
        Ready {
            response: MiddlewareResponse<ReqBody>,
            factory: F,
        },
        Done,
    }
}

pin_project! {
    /// Response future for [`super::RateLimit`].
    pub struct ResponseFuture<ReqBody, Inner, P, F>
    where
        Inner: Service<Request<ReqBody>>,
        P: RateLimitPolicy,
    {
        #[pin]
        state: State<ReqBody, Inner, P, F>,
    }
}

impl<ReqBody, Inner, P, F> ResponseFuture<ReqBody, Inner, P, F>
where
    Inner: Service<Request<ReqBody>>,
    P: RateLimitPolicy,
{
    pub(crate) fn new(
        request: Request<ReqBody>,
        inner: Inner,
        future: P::Future,
        config: Arc<RateLimitConfig>,
        factory: F,
    ) -> Self {
        Self {
            state: State::Policy {
                request,
                future,
                inner,
                config,
                factory,
            },
        }
    }

    pub(crate) fn error(request: Request<ReqBody>, error: RateLimitError, factory: F) -> Self {
        Self {
            state: State::Ready {
                response: MiddlewareResponse::Error(request, error),
                factory,
            },
        }
    }

    pub(crate) fn skipped(future: Inner::Future) -> Self {
        Self {
            state: State::Inner { future, metadata: None },
        }
    }
}

impl<ReqBody, ResBody, Inner, P, F> Future for ResponseFuture<ReqBody, Inner, P, F>
where
    Inner: Service<Request<ReqBody>, Response = Response<ResBody>>,
    P: RateLimitPolicy,
    F: ResponseFactory<ReqBody, ResBody>,
{
    type Output = Result<Response<ResBody>, Inner::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();

        loop {
            match this.state.as_mut().project() {
                StateProj::Policy { future, .. } => {
                    let result = ready!(future.poll(cx));
                    let StateProjReplace::Policy {
                        request,
                        mut inner,
                        config,
                        factory,
                        ..
                    } = this.state.as_mut().project_replace(State::Done)
                    else {
                        unreachable!("rate-limit future state changed while polling Policy")
                    };

                    let next_state = match result {
                        Err(error) => {
                            #[cfg(feature = "tracing")]
                            trace_policy_failure(
                                &error,
                                config.policy_failure_mode,
                                &config.policy_name,
                                config.policy_failure_tracing_level,
                            );
                            if config.policy_failure_mode == PolicyFailureMode::Allow {
                                State::Inner {
                                    future: inner.call(request),
                                    metadata: None,
                                }
                            } else {
                                State::Ready {
                                    response: MiddlewareResponse::Error(request, error),
                                    factory,
                                }
                            }
                        },
                        Ok(decision) => {
                            let policy_decision = PolicyDecision::new(Arc::clone(&config.policy_name), decision);
                            let metadata = ResponseMetadata::new(policy_decision, config.rate_limit_fields);
                            if decision.is_rate_limited() {
                                State::Ready {
                                    response: MiddlewareResponse::RateLimited(request, metadata),
                                    factory,
                                }
                            } else {
                                let mut request = request;
                                append_context(&mut request, &metadata);
                                State::Inner {
                                    future: inner.call(request),
                                    metadata: Some(metadata),
                                }
                            }
                        },
                    };
                    this.state.as_mut().project_replace(next_state);
                },
                StateProj::Inner { future, .. } => {
                    let result = ready!(future.poll(cx));
                    let StateProjReplace::Inner { metadata, .. } = this.state.as_mut().project_replace(State::Done)
                    else {
                        unreachable!("rate-limit future state changed while polling inner Service")
                    };
                    return Poll::Ready(result.map(|response| append_inner_response_headers(response, metadata)));
                },
                StateProj::Ready { .. } => {
                    let StateProjReplace::Ready { response, factory } =
                        this.state.as_mut().project_replace(State::Done)
                    else {
                        unreachable!("rate-limit future state changed while returning response")
                    };
                    return Poll::Ready(Ok(response.finalize(&factory)));
                },
                StateProj::Done { .. } => panic!("rate-limit response future polled after completion"),
            }
        }
    }
}

#[cfg(feature = "tracing")]
fn trace_policy_failure(
    error: &RateLimitError,
    failure_mode: PolicyFailureMode,
    policy_name: &str,
    level: tracing::Level,
) {
    let failure_mode = match failure_mode {
        PolicyFailureMode::Reject => "reject",
        PolicyFailureMode::Allow => "allow",
    };

    macro_rules! emit {
        ($level:expr) => {
            tracing::event!(
                target: "tower_rate_limiter::policy",
                $level,
                event = "policy_failure",
                policy_name,
                failure_mode,
                error_code = error.code(),
                "rate-limit Policy failed"
            )
        };
    }

    match level {
        tracing::Level::ERROR => emit!(tracing::Level::ERROR),
        tracing::Level::WARN => emit!(tracing::Level::WARN),
        tracing::Level::INFO => emit!(tracing::Level::INFO),
        tracing::Level::DEBUG => emit!(tracing::Level::DEBUG),
        tracing::Level::TRACE => emit!(tracing::Level::TRACE),
    }
}
