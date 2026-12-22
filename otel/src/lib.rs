// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Request-scoped tracing for the control plane
//!
//! Only [`trace_root`] starts a trace.  [`trace_remote`] continues a trace that
//! another service started, and [`trace_child`] does nothing unless it is called
//! while a traced operation is active, as do `tracing` spans in our own crates.
//! Finished spans are written to the service's log.  Spans record that an
//! operation failed, but not the error message, which may contain customer
//! data.

use dropshot::HttpError;
use http::HeaderMap;
use opentelemetry::Context;
use opentelemetry::KeyValue;
use opentelemetry::global;
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::FutureExt;
use opentelemetry::trace::Span as _;
use opentelemetry::trace::SpanContext;
use opentelemetry::trace::SpanKind;
use opentelemetry::trace::Status;
use opentelemetry::trace::TraceContextExt;
use opentelemetry::trace::TraceId;
use opentelemetry::trace::Tracer;
use opentelemetry::trace::TracerProvider;
use opentelemetry_http::HeaderExtractor;
use opentelemetry_http::HeaderInjector;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use scopeguard::ScopeGuard;
use std::borrow::Cow;
use std::time::Duration;
use std::time::SystemTime;
use tracing::Instrument;
use tracing::Span;
use tracing::subscriber::SetGlobalDefaultError;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::Layer;
use tracing_subscriber::Registry;
use tracing_subscriber::filter::dynamic_filter_fn;
use tracing_subscriber::layer::SubscriberExt;

pub mod exporter;
pub mod log;

pub use opentelemetry;

const SCOPE: &str = "omicron";
const CANCELLED: &str = "cancelled";

const TRACED_CRATES: [&str; 3] = ["illumos_utils", "nexus", "omicron"];

/// Sends this process's spans, including those made with `tracing`, to
/// `provider`
pub fn install(
    provider: SdkTracerProvider,
) -> Result<(), SetGlobalDefaultError> {
    let layer = tracing_opentelemetry::layer()
        .with_tracer(provider.tracer(SCOPE))
        .with_location(false)
        .with_target(false)
        .with_threads(false)
        .with_tracked_inactivity(false)
        .with_filter(dynamic_filter_fn(|metadata, _| {
            metadata.is_span()
                && TRACED_CRATES
                    .iter()
                    .any(|name| metadata.target().starts_with(name))
                && current_span_context().is_some()
        }));
    global::set_tracer_provider(provider);
    tracing::subscriber::set_global_default(Registry::default().with(layer))
}

/// Marks the current `tracing` span as failed
pub fn fail_span() {
    Span::current().set_status(Status::error(""));
}

/// Runs `future` in `span`, recording whether it failed or was cancelled
pub async fn in_span<T, E>(
    span: Span,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let guard = scopeguard::guard(span.clone(), |span| {
        span.set_attribute(CANCELLED, true);
        span.set_status(Status::error(""));
    });
    let result = future.instrument(span).await;
    let span = ScopeGuard::into_inner(guard);
    if result.is_err() {
        span.set_status(Status::error(""));
    }
    result
}

/// Records a span for an operation that has already finished
pub fn record_span(
    parent: &Context,
    name: impl Into<Cow<'static, str>>,
    start: SystemTime,
    duration: Duration,
    ok: bool,
    attributes: Vec<KeyValue>,
) {
    let tracer = global::tracer(SCOPE);
    let mut span = tracer
        .span_builder(name)
        .with_start_time(start)
        .with_attributes(attributes)
        .start_with_context(&tracer, parent);
    if !ok {
        span.set_status(Status::error(""));
    }
    span.end_with_timestamp(start + duration);
}

/// Returns a context that identifies the active span without keeping it open
pub fn current_context() -> Context {
    let span_context = Context::current().span().span_context().clone();
    Context::new().with_remote_span_context(span_context)
}

/// Returns the id of the active trace, if there is one
pub fn current_trace_id() -> Option<TraceId> {
    current_span_context().map(|span| span.trace_id())
}

fn current_span_context() -> Option<SpanContext> {
    let context = Context::current();
    let span = context.span();
    let span_context = span.span_context();
    span_context.is_sampled().then(|| span_context.clone())
}

/// Records the status of an HTTP response on the active span
///
/// An error response is a successful exchange as far as the HTTP client is
/// concerned, so the caller's `Result` does not reflect it.
pub fn record_http_status(status: u16) {
    let context = Context::current();
    let span = context.span();
    span.set_attribute(KeyValue::new(
        "http.response.status_code",
        i64::from(status),
    ));
    if status >= 400 {
        span.set_status(Status::error(""));
    }
}

/// Adds the active span's context to the headers of an outgoing request
pub fn inject_context(headers: &mut HeaderMap) {
    TraceContextPropagator::new().inject(&mut HeaderInjector(headers));
}

/// Handles a request as the root of a new trace
pub async fn trace_root<T>(
    name: impl Into<Cow<'static, str>>,
    future: impl Future<Output = Result<T, HttpError>>,
) -> Result<T, HttpError> {
    serve(&Context::new(), name, future).await
}

/// Handles a request as part of the caller's trace, if it sent one
pub async fn trace_remote<T>(
    headers: &HeaderMap,
    name: impl Into<Cow<'static, str>>,
    future: impl Future<Output = Result<T, HttpError>>,
) -> Result<T, HttpError> {
    let parent = TraceContextPropagator::new()
        .extract_with_context(&Context::new(), &HeaderExtractor(headers));
    if !parent.span().span_context().is_sampled() {
        return future.await;
    }
    serve(&parent, name, future).await
}

/// Runs one step of the active operation in its own span
pub async fn trace_step<T, E>(
    name: impl Into<Cow<'static, str>>,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    trace_child(name, SpanKind::Internal, Vec::new(), future).await
}

/// Runs `future` in a child of the active span, if there is one
pub async fn trace_child<T, E>(
    name: impl Into<Cow<'static, str>>,
    kind: SpanKind,
    attributes: Vec<KeyValue>,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    if current_trace_id().is_none() {
        return future.await;
    }
    run(&Context::current(), name, kind, attributes, future).await
}

async fn serve<T>(
    parent: &Context,
    name: impl Into<Cow<'static, str>>,
    future: impl Future<Output = Result<T, HttpError>>,
) -> Result<T, HttpError> {
    let context = start(parent, name, SpanKind::Server, Vec::new());
    let result = run_in(&context, future).await;
    let span = context.span();
    if let Err(error) = &result {
        let status = error.status_code.as_u16();
        span.set_attribute(KeyValue::new(
            "http.response.status_code",
            i64::from(status),
        ));
        if status >= 500 {
            span.set_status(Status::error(""));
        }
    }
    span.end();
    result
}

fn start(
    parent: &Context,
    name: impl Into<Cow<'static, str>>,
    kind: SpanKind,
    attributes: Vec<KeyValue>,
) -> Context {
    let tracer = global::tracer(SCOPE);
    let span = tracer
        .span_builder(name)
        .with_kind(kind)
        .with_attributes(attributes)
        .start_with_context(&tracer, parent);
    parent.with_span(span)
}

async fn run_in<T>(context: &Context, future: impl Future<Output = T>) -> T {
    let guard = scopeguard::guard((), |()| {
        let span = context.span();
        span.set_attribute(KeyValue::new(CANCELLED, true));
        span.set_status(Status::error(""));
    });
    let result = future.with_context(context.clone()).await;
    ScopeGuard::into_inner(guard);
    result
}

async fn run<T, E>(
    parent: &Context,
    name: impl Into<Cow<'static, str>>,
    kind: SpanKind,
    attributes: Vec<KeyValue>,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let context = start(parent, name, kind, attributes);
    let result = run_in(&context, future).await;
    if result.is_err() {
        context.span().set_status(Status::error(""));
    }
    context.span().end();
    result
}

#[cfg(test)]
mod test {
    use super::*;
    use opentelemetry_sdk::trace::InMemorySpanExporter;
    use opentelemetry_sdk::trace::SdkTracerProvider;

    #[tokio::test]
    async fn test_propagate_through_headers() {
        let exporter = InMemorySpanExporter::default();
        global::set_tracer_provider(
            SdkTracerProvider::builder()
                .with_simple_exporter(exporter.clone())
                .build(),
        );

        let mut headers = HeaderMap::new();
        inject_context(&mut headers);
        trace_remote(&headers, "untraced", async { Ok(()) }).await.unwrap();
        assert_eq!(exporter.get_finished_spans().unwrap(), []);

        trace_root("client", async {
            inject_context(&mut headers);
            Ok(())
        })
        .await
        .unwrap();
        trace_remote(&headers, "server", async {
            Err::<(), _>(HttpError::for_internal_error("oh no".to_string()))
        })
        .await
        .unwrap_err();
        trace_remote(&headers, "bad_request", async {
            Err::<(), _>(HttpError::for_bad_request(None, "no".to_string()))
        })
        .await
        .unwrap_err();

        let spans = exporter.get_finished_spans().unwrap();
        let [client, server, bad_request] = &spans[..] else {
            panic!("expected three spans, found {spans:?}");
        };
        for span in [server, bad_request] {
            assert_eq!(
                span.span_context.trace_id(),
                client.span_context.trace_id()
            );
            assert_eq!(span.parent_span_id, client.span_context.span_id());
        }
        assert_eq!(server.status, Status::error(""));
        assert_eq!(bad_request.status, Status::Unset);
    }
}
