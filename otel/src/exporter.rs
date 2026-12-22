// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Export of trace spans to the service's log and, if the control plane has an
//! OpenTelemetry collector, to the collector

use crate::install;
use crate::log::SpanLogger;
use async_trait::async_trait;
use bytes::Bytes;
use internal_dns_resolver::ResolveError;
use internal_dns_resolver::Resolver;
use internal_dns_types::names::ServiceName;
use omicron_common::http_client::internal_http_client_builder;
use opentelemetry::KeyValue;
use opentelemetry_http::HttpClient;
use opentelemetry_http::HttpError;
use opentelemetry_otlp::SpanExporter;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_otlp::WithHttpConfig;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::SdkTracerProvider;
use slog::Logger;
use slog::o;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use std::fmt;
use std::time::Duration;
use tokio::runtime::Handle;

const EXPORT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
struct CollectorClient {
    client: reqwest::Client,
    resolver: Resolver,
    runtime: Handle,
    log: Logger,
}

impl fmt::Debug for CollectorClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CollectorClient { .. }")
    }
}

impl CollectorClient {
    async fn send(
        self,
        request: http::Request<Bytes>,
    ) -> Result<http::Response<Bytes>, HttpError> {
        let address =
            self.resolver.lookup_socket_v6(ServiceName::OtelCollector).await?;
        let (parts, body) = request.into_parts();
        let response = self
            .client
            .post(format!("http://{address}{}", parts.uri.path()))
            .headers(parts.headers)
            .body(body)
            .send()
            .await?
            .error_for_status()?;
        let status = response.status();
        let mut result = http::Response::new(response.bytes().await?);
        *result.status_mut() = status;
        Ok(result)
    }
}

#[async_trait]
impl HttpClient for CollectorClient {
    // The exporter calls this from its own thread, outside the tokio runtime.
    async fn send_bytes(
        &self,
        request: http::Request<Bytes>,
    ) -> Result<http::Response<Bytes>, HttpError> {
        let result = self.runtime.spawn(self.clone().send(request)).await?;
        if let Err(error) = &result
            && !matches!(error.downcast_ref(), Some(ResolveError::NotFound(_)))
        {
            warn!(
                self.log,
                "failed to export trace spans";
                InlineErrorChain::new(&**error),
            );
        }
        result
    }
}

/// Begin exporting this process's trace spans
pub fn init(
    service_name: &'static str,
    instance_id: String,
    resolver: Resolver,
    log: &Logger,
) -> Result<(), String> {
    install(tracer_provider(service_name, instance_id, resolver, log)?).map_err(
        |error| {
            format!(
                "installing trace subscriber: {}",
                InlineErrorChain::new(&error)
            )
        },
    )
}

fn tracer_provider(
    service_name: &'static str,
    instance_id: String,
    resolver: Resolver,
    log: &Logger,
) -> Result<SdkTracerProvider, String> {
    let spans = SpanLogger(log.clone());
    let log = log.new(o!("component" => "TraceExporter"));
    let client = internal_http_client_builder()
        .connect_timeout(EXPORT_TIMEOUT)
        .timeout(EXPORT_TIMEOUT)
        .build()
        .map_err(|error| {
            format!(
                "building trace export client: {}",
                InlineErrorChain::new(&error)
            )
        })?;
    // `CollectorClient` replaces this host with an address from internal DNS.
    let exporter = SpanExporter::builder()
        .with_http()
        .with_http_client(CollectorClient {
            client,
            resolver,
            runtime: Handle::current(),
            log,
        })
        .with_endpoint("http://otel-collector/v1/traces")
        .build()
        .map_err(|error| {
            format!(
                "building trace exporter: {}",
                InlineErrorChain::new(&error)
            )
        })?;
    Ok(SdkTracerProvider::builder()
        .with_resource(
            Resource::builder()
                .with_service_name(service_name)
                .with_attribute(KeyValue::new(
                    "service.instance.id",
                    instance_id,
                ))
                .build(),
        )
        .with_span_processor(spans)
        .with_batch_exporter(exporter)
        .build())
}

#[cfg(test)]
mod test {
    use super::*;
    use httptest::Expectation;
    use httptest::matchers::request;
    use httptest::responders::status_code;
    use internal_dns_types::config::DnsConfigBuilder;
    use omicron_test_utils::dev::test_setup_log;
    use omicron_uuid_kinds::OmicronZoneUuid;
    use opentelemetry::trace::Span;
    use opentelemetry::trace::Tracer;
    use opentelemetry::trace::TracerProvider;
    use std::net::Ipv6Addr;
    use std::net::SocketAddrV6;
    use transient_dns_server::TransientDnsServer;

    #[tokio::test]
    async fn test_export_to_collector_in_dns() {
        let logctx = test_setup_log("test_export_to_collector_in_dns");
        let mut collector = httptest::ServerBuilder::new()
            .bind_addr((Ipv6Addr::LOCALHOST, 0).into())
            .run()
            .unwrap();
        collector.expect(
            Expectation::matching(request::method_path("POST", "/v1/traces"))
                .respond_with(status_code(200)),
        );

        let dns = TransientDnsServer::new(&logctx.log).await.unwrap();
        let mut config = DnsConfigBuilder::new();
        config
            .host_zone_with_one_backend(
                OmicronZoneUuid::new_v4(),
                ServiceName::OtelCollector,
                SocketAddrV6::new(
                    Ipv6Addr::LOCALHOST,
                    collector.addr().port(),
                    0,
                    0,
                ),
            )
            .unwrap();
        dns.initialize_with_config(
            &logctx.log,
            &config.build_full_config_for_initial_generation(),
        )
        .await
        .unwrap();
        let resolver = Resolver::new_from_addrs(
            logctx.log.clone(),
            &[dns.dns_server.sole_local_address().unwrap()],
        )
        .unwrap();

        let provider =
            tracer_provider("test", "test".to_string(), resolver, &logctx.log)
                .unwrap();
        provider.tracer("test").start("span").end();
        tokio::task::spawn_blocking(move || provider.force_flush())
            .await
            .unwrap()
            .unwrap();

        collector.verify_and_clear();
        logctx.cleanup_successful();
    }
}
