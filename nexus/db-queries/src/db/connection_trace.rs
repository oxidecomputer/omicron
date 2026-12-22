// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Trace spans for database connections and the queries made with them

use diesel::Connection;
use diesel::connection::Instrumentation;
use diesel::connection::InstrumentationEvent;
use nexus_db_lookup::DbConnection;
use omicron_otel::OpenTelemetrySpanExt;
use omicron_otel::opentelemetry::Context;
use omicron_otel::opentelemetry::KeyValue;
use omicron_otel::opentelemetry::trace::TraceContextExt;
use std::sync::Arc;
use std::sync::Weak;
use std::time::SystemTime;
use tracing::Span;
use tracing::info_span;

/// A span that lasts from when a connection is requested until it is released
pub(super) struct ConnectionTrace {
    span: Span,
    held: Arc<()>,
}

impl ConnectionTrace {
    pub(super) fn start() -> ConnectionTrace {
        ConnectionTrace {
            span: info_span!("db connection"),
            held: Arc::new(()),
        }
    }

    /// Returns a span for the time spent waiting for the connection
    pub(super) fn claim_span(&self) -> Span {
        info_span!(parent: &self.span, "db claim")
    }

    /// Records the queries made with `conn` until this trace is dropped
    pub(super) fn trace_queries(&self, conn: &mut DbConnection) {
        let parent = self.span.context();
        if parent.has_active_span() {
            conn.set_instrumentation(QueryTracer {
                parent,
                held: Arc::downgrade(&self.held),
                started: Vec::new(),
            });
        }
    }
}

struct QueryTracer {
    parent: Context,
    held: Weak<()>,
    // Diesel may run a query to look up a type while it prepares another.
    started: Vec<SystemTime>,
}

impl Instrumentation for QueryTracer {
    fn on_connection_event(&mut self, event: InstrumentationEvent<'_>) {
        if self.held.strong_count() == 0 {
            return;
        }
        match event {
            InstrumentationEvent::StartQuery { .. } => {
                self.started.push(SystemTime::now());
            }
            InstrumentationEvent::FinishQuery { query, error, .. } => {
                let Some(start) = self.started.pop() else {
                    return;
                };
                let end = SystemTime::now();
                omicron_otel::record_span(
                    &self.parent,
                    "db query",
                    start,
                    end,
                    error.is_none(),
                    query_text(&query.to_string()),
                );
                // A query that was waiting for this one hasn't been sent yet.
                if let Some(waiting) = self.started.last_mut() {
                    *waiting = end;
                }
            }
            _ => {}
        }
    }
}

/// Returns the query's SQL without its bound values
///
/// Raw SQL has no list of bound values, and may contain them inline, so its
/// text is omitted.
fn query_text(query: &str) -> Vec<KeyValue> {
    query
        .split_once(" -- binds: ")
        .map(|(sql, _)| KeyValue::new("db.query.text", sql.to_string()))
        .into_iter()
        .collect()
}
