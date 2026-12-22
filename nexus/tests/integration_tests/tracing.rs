// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Tests for request-scoped tracing

use nexus_test_utils::resource_helpers::create_default_ip_pools;
use nexus_test_utils::resource_helpers::create_instance;
use nexus_test_utils::resource_helpers::create_project;
use nexus_test_utils_macros::nexus_test;
use opentelemetry::global;
use opentelemetry::trace::SpanId;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use opentelemetry_sdk::trace::SdkTracerProvider;
use std::collections::BTreeSet;

type ControlPlaneTestContext =
    nexus_test_utils::ControlPlaneTestContext<omicron_nexus::Server>;

#[nexus_test]
async fn test_instance_create_trace(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;
    let exporter = InMemorySpanExporter::default();
    global::set_tracer_provider(
        SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build(),
    );

    create_default_ip_pools(client).await;
    create_project(client, "project").await;
    assert_eq!(exporter.get_finished_spans().unwrap(), []);

    create_instance(client, "project", "instance").await;
    let spans = exporter.get_finished_spans().unwrap();
    for span in &spans {
        eprintln!(
            "{} {} parent={}",
            span.span_context.span_id(),
            span.name,
            span.parent_span_id,
        );
    }

    let roots: Vec<_> = spans
        .iter()
        .filter(|span| span.parent_span_id == SpanId::INVALID)
        .collect();
    let [root] = roots[..] else {
        panic!("expected one root span, found {roots:?}");
    };
    assert_eq!(root.name, "instance_create");
    let find = |name: &str| {
        spans
            .iter()
            .find(|span| span.name == name)
            .unwrap_or_else(|| panic!("missing span {name:?}"))
    };
    let register = find("sled-agent vmm_register");
    let step = find("instance_start.ensure_registered");
    assert_eq!(register.parent_span_id, step.span_context.span_id());
    assert_eq!(step.parent_span_id, root.span_context.span_id());

    let saga_ids: BTreeSet<_> = spans
        .iter()
        .filter(|span| span.parent_span_id == root.span_context.span_id())
        .map(|step| {
            step.attributes
                .iter()
                .find(|attribute| attribute.key.as_str() == "saga.id")
                .unwrap_or_else(|| panic!("no saga id on {:?}", step.name))
                .value
                .to_string()
        })
        .collect();
    assert_eq!(saga_ids.len(), 2, "expected create and start sagas");

    assert!(spans.iter().all(|span| {
        span.span_context.trace_id() == root.span_context.trace_id()
    }));
}
