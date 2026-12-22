// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Request-scoped tracing for the control plane
//!
//! Only [`trace_root`] starts a trace.  [`trace_child`] does nothing unless it
//! is called while a traced operation is active.  Spans record that an
//! operation failed, but not the error message, which may contain customer
//! data.

use opentelemetry::Context;
use opentelemetry::KeyValue;
use opentelemetry::global;
use opentelemetry::trace::FutureExt;
use opentelemetry::trace::SpanKind;
use opentelemetry::trace::Status;
use opentelemetry::trace::TraceContextExt;
use opentelemetry::trace::TraceId;
use opentelemetry::trace::Tracer;
use std::borrow::Cow;

pub use opentelemetry;

const SCOPE: &str = "omicron";

/// Returns a context that identifies the active span without keeping it open
pub fn current_context() -> Context {
    let span_context = Context::current().span().span_context().clone();
    Context::new().with_remote_span_context(span_context)
}

/// Returns the id of the active trace, if there is one
pub fn current_trace_id() -> Option<TraceId> {
    let context = Context::current();
    let span = context.span();
    let span_context = span.span_context();
    span_context.is_sampled().then(|| span_context.trace_id())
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

/// Runs `future` as the root of a new trace
pub async fn trace_root<T, E>(
    name: impl Into<Cow<'static, str>>,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    run(&Context::new(), name, SpanKind::Server, Vec::new(), future).await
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

async fn run<T, E>(
    parent: &Context,
    name: impl Into<Cow<'static, str>>,
    kind: SpanKind,
    attributes: Vec<KeyValue>,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let tracer = global::tracer(SCOPE);
    let span = tracer
        .span_builder(name)
        .with_kind(kind)
        .with_attributes(attributes)
        .start_with_context(&tracer, parent);
    let context = parent.with_span(span);
    let result = future.with_context(context.clone()).await;
    if result.is_err() {
        context.span().set_status(Status::error(""));
    }
    context.span().end();
    result
}
