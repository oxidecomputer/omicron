// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Traces in the service's log

use crate::current_span_context;
use chrono::DateTime;
use chrono::SecondsFormat;
use chrono::Utc;
use opentelemetry::Context;
use opentelemetry::KeyValue;
use opentelemetry::trace::Status;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::Span;
use opentelemetry_sdk::trace::SpanData;
use opentelemetry_sdk::trace::SpanProcessor;
use slog::Drain;
use slog::KV;
use slog::Logger;
use slog::OwnedKVList;
use slog::Record;
use slog::Serializer;
use slog::info;
use slog::o;
use std::time::Duration;

const SPAN_TAG: &str = "span";

/// Adds the ids of the active trace and span to each log record
pub struct TraceIds<D>(pub D);

impl<D: Drain> Drain for TraceIds<D> {
    type Ok = D::Ok;
    type Err = D::Err;

    fn log(
        &self,
        record: &Record<'_>,
        values: &OwnedKVList,
    ) -> Result<D::Ok, D::Err> {
        match current_span_context() {
            Some(span) if record.tag() != SPAN_TAG => {
                let values = o!(
                    values.clone(),
                    "span_id" => span.span_id().to_string(),
                    "trace_id" => span.trace_id().to_string(),
                );
                self.0.log(record, &values.into())
            }
            _ => self.0.log(record, values),
        }
    }
}

struct Attributes(Vec<KeyValue>);

impl KV for Attributes {
    fn serialize(
        &self,
        _: &Record<'_>,
        serializer: &mut dyn Serializer,
    ) -> slog::Result {
        for KeyValue { key, value, .. } in &self.0 {
            serializer
                .emit_str(format!("span.{key}").into(), &value.as_str())?;
        }
        Ok(())
    }
}

/// Logs each span when it ends
#[derive(Debug)]
pub struct SpanLogger(pub Logger);

impl SpanProcessor for SpanLogger {
    fn on_start(&self, _: &mut Span, _: &Context) {}

    fn on_end(&self, span: SpanData) {
        let duration =
            span.end_time.duration_since(span.start_time).unwrap_or_default();
        let start = DateTime::<Utc>::from(span.start_time);
        info!(
            self.0,
            #SPAN_TAG,
            "span finished";
            "span" => %span.name,
            "trace_id" => %span.span_context.trace_id(),
            "span_id" => %span.span_context.span_id(),
            "parent_id" => %span.parent_span_id,
            "start" => start.to_rfc3339_opts(SecondsFormat::Micros, true),
            "duration_us" => duration.as_micros() as u64,
            "ok" => !matches!(span.status, Status::Error { .. }),
            Attributes(span.attributes),
        );
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::fail_span;
    use crate::in_span;
    use crate::install;
    use crate::trace_root;
    use crate::trace_step;
    use dropshot::HttpError;
    use opentelemetry_sdk::trace::SdkTracerProvider;
    use serde_json::Value;
    use std::io;
    use std::sync::Arc;
    use std::sync::Mutex;
    use tracing::info_span;
    use tracing::instrument;

    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Buffer {
        fn take(&self) -> Vec<Value> {
            let bytes = std::mem::take(&mut *self.0.lock().unwrap());
            serde_json::Deserializer::from_slice(&bytes)
                .into_iter()
                .map(Result::unwrap)
                .collect()
        }
    }

    #[instrument(skip_all, fields(zone = zone))]
    async fn boot(log: &Logger, zone: &str, secret: &str) {
        info!(log, "booting"; "len" => secret.len());
        trace_step("step", async { Ok::<_, ()>(()) }).await.unwrap();
        let cancelled = in_span(
            info_span!("cancelled"),
            std::future::pending::<Result<(), ()>>(),
        );
        tokio::time::timeout(Duration::from_millis(1), cancelled)
            .await
            .unwrap_err();
        fail_span();
    }

    #[tokio::test]
    async fn test_log_spans() {
        let buffer = Buffer::default();
        let drain = Mutex::new(slog_bunyan::default(buffer.clone())).fuse();
        let log = Logger::root(TraceIds(drain), o!("component" => "test"));
        install(
            SdkTracerProvider::builder()
                .with_span_processor(SpanLogger(log.clone()))
                .build(),
        )
        .unwrap();

        boot(&log, "z", "hunter2").await;
        let lines = buffer.take();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert_eq!(lines[0].get("trace_id"), None);

        trace_root("root", async {
            boot(&log, "z", "hunter2").await;
            Ok::<_, HttpError>(())
        })
        .await
        .unwrap();
        let lines = buffer.take();
        let [booting, step, cancelled, boot, root] = &lines[..] else {
            panic!("expected five lines, found {lines:?}");
        };
        assert_eq!(booting["msg"], "booting");
        assert_eq!(booting["component"], "test");
        assert_eq!(booting["span_id"], boot["span_id"]);
        for (line, name, parent, ok) in [
            (step, "step", boot, true),
            (cancelled, "cancelled", boot, false),
            (boot, "boot", root, false),
        ] {
            assert_eq!(line["span"], name);
            assert_eq!(line["parent_id"], parent["span_id"]);
            assert_eq!(line["ok"], ok);
        }
        assert_eq!(root["span"], "root");
        assert_eq!(boot["span.zone"], "z");
        assert_eq!(cancelled["span.cancelled"], "true");
        for line in &lines {
            assert_eq!(line["trace_id"], root["trace_id"]);
            assert!(!line.to_string().contains("hunter2"));
        }
    }
}
