// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Trace spans for database claims and the slow queries made with them

use diesel::Connection;
use diesel::connection::Instrumentation;
use diesel::connection::InstrumentationEvent;
use nexus_db_lookup::DbConnection;
use omicron_otel::opentelemetry::Context;
use omicron_otel::opentelemetry::KeyValue;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use tracing::Span;
use tracing::field::Empty;
use tracing::info_span;

const SLOW_QUERY: Duration = Duration::from_millis(10);

#[derive(Default)]
struct Totals {
    queries: AtomicI64,
    query_us: AtomicI64,
}

/// A span that lasts from when a claim is requested until it is released
pub(super) struct ClaimTrace {
    span: Span,
    requested: Instant,
    totals: Arc<Totals>,
}

impl ClaimTrace {
    /// Returns `None` unless a traced operation is active
    pub(super) fn start() -> Option<ClaimTrace> {
        omicron_otel::current_trace_id()?;
        let span = info_span!(
            "db claim",
            wait_us = Empty,
            queries = Empty,
            query_us = Empty
        );
        Some(ClaimTrace {
            span,
            requested: Instant::now(),
            totals: Arc::default(),
        })
    }

    pub(super) fn claimed(&self, conn: &mut DbConnection) {
        self.span
            .record("wait_us", self.requested.elapsed().as_micros() as i64);
        conn.set_instrumentation(QueryTracer {
            parent: self.span.in_scope(omicron_otel::current_context),
            totals: Arc::downgrade(&self.totals),
            started: None,
        });
    }

    pub(super) fn failed(&self) {
        self.span.in_scope(omicron_otel::fail_span);
    }
}

impl Drop for ClaimTrace {
    fn drop(&mut self) {
        let Totals { queries, query_us } = &*self.totals;
        self.span.record("queries", queries.load(Ordering::Relaxed));
        self.span.record("query_us", query_us.load(Ordering::Relaxed));
    }
}

/// Does nothing once the claim that installed it has been released
struct QueryTracer {
    parent: Context,
    totals: Weak<Totals>,
    started: Option<(SystemTime, Instant)>,
}

impl Instrumentation for QueryTracer {
    fn on_connection_event(&mut self, event: InstrumentationEvent<'_>) {
        let Some(totals) = self.totals.upgrade() else {
            return;
        };
        match event {
            InstrumentationEvent::StartQuery { .. } => {
                self.started = Some((SystemTime::now(), Instant::now()));
            }
            InstrumentationEvent::FinishQuery { query, error, .. } => {
                let Some((start, started)) = self.started.take() else {
                    return;
                };
                let duration = started.elapsed();
                totals.queries.fetch_add(1, Ordering::Relaxed);
                totals
                    .query_us
                    .fetch_add(duration.as_micros() as i64, Ordering::Relaxed);
                if duration >= SLOW_QUERY {
                    omicron_otel::record_span(
                        &self.parent,
                        "db query",
                        start,
                        duration,
                        error.is_none(),
                        query_text(&query.to_string()),
                    );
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
