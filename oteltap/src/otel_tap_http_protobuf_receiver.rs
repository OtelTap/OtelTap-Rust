use std::future::Future;
use std::io;
use std::sync::mpsc;
use std::sync::Arc;

use opentelemetry_proto::tonic::common::v1::InstrumentationScope;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs};
use opentelemetry_proto::tonic::metrics::v1::{Metric, ResourceMetrics};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, Span};
use oteltap_core::OtelReceiver;
use tokio_stream::Stream;

use crate::OtelTapHttpProtobufReceiverSettings;
use crate::resource_telemetry_dispatcher::ResourceTelemetryDispatcher;

/// Listens for OTLP telemetry in http/protobuf format on a given port.
/// Streams it, and lets you await specific spans, log records and metrics.
/// Optionally prints it into standard output and re-emits it to given endpoints.
///
/// Dropping it stops the receiver, ends all streams and resolves all pending awaiters with `None`.
pub struct OtelTapHttpProtobufReceiver {
    receiver: OtelReceiver,
    trace_dispatcher: Arc<ResourceTelemetryDispatcher<ResourceSpans>>,
    log_dispatcher: Arc<ResourceTelemetryDispatcher<ResourceLogs>>,
    metric_dispatcher: Arc<ResourceTelemetryDispatcher<ResourceMetrics>>,
}

impl OtelTapHttpProtobufReceiver {

    /// Starts the receiver on the current Tokio runtime. Must be called from within a Tokio runtime.
    pub async fn start(settings: &OtelTapHttpProtobufReceiverSettings) -> io::Result<Self> {

        let (traces_sender, traces_receiver) = mpsc::channel();
        let (logs_sender, logs_receiver) = mpsc::channel();
        let (metrics_sender, metrics_receiver) = mpsc::channel();

        let receiver = OtelReceiver::start_async(
            settings.http_port,
            vec![traces_sender],
            vec![logs_sender],
            vec![metrics_sender],
            settings.reemit_traces_to_url.as_deref(),
            settings.reemit_logs_to_url.as_deref(),
            settings.reemit_metrics_to_url.as_deref(),
            settings.listen_on_all_interfaces,
        ).await?;

        Ok(Self {
            receiver,
            trace_dispatcher: ResourceTelemetryDispatcher::start_forwarding(traces_receiver, settings.print_traces_as_ndjson),
            log_dispatcher: ResourceTelemetryDispatcher::start_forwarding(logs_receiver, settings.print_logs_as_ndjson),
            metric_dispatcher: ResourceTelemetryDispatcher::start_forwarding(metrics_receiver, settings.print_metrics_as_ndjson),
        })
    }

    /// The HTTP port the receiver actually listens on (useful when started with `http_port` = 0)
    pub fn http_port(&self) -> u16 {
        self.receiver.port()
    }

    /// Streams all received traces (spans grouped with their resource and instrumentation scopes).
    /// Includes everything received after this call, even before the stream is first polled.
    pub fn stream_traces(&self) -> impl Stream<Item = ResourceSpans> + Send + Unpin + use<> {
        self.trace_dispatcher.subscribe()
    }

    /// Streams all received logs (log records grouped with their resource and instrumentation scopes).
    /// Includes everything received after this call, even before the stream is first polled.
    pub fn stream_logs(&self) -> impl Stream<Item = ResourceLogs> + Send + Unpin + use<> {
        self.log_dispatcher.subscribe()
    }

    /// Streams all received metrics (metrics grouped with their resource and instrumentation scopes).
    /// Includes everything received after this call, even before the stream is first polled.
    pub fn stream_metrics(&self) -> impl Stream<Item = ResourceMetrics> + Send + Unpin + use<> {
        self.metric_dispatcher.subscribe()
    }

    /// Awaits a span that matches the given predicate, which also receives the span's resource and instrumentation scope
    /// (`None` if not provided by the sender). Only spans received after this call are matched, and each span completes
    /// at most one awaiter (the earliest registered matching one).
    ///
    /// Resolves to `None` if the receiver is dropped first. To cancel, drop the future; to time out, use e.g. `tokio::time::timeout()`.
    pub fn await_trace<P>(&self, predicate: P) -> impl Future<Output = Option<Span>> + Send + use<P>
    where
        P: Fn(&Span, Option<&Resource>, Option<&InstrumentationScope>) -> bool + Send + 'static,
    {
        self.trace_dispatcher.await_item(Box::new(predicate))
    }

    /// Awaits a log record that matches the given predicate. Same semantics as [`Self::await_trace`].
    pub fn await_log<P>(&self, predicate: P) -> impl Future<Output = Option<LogRecord>> + Send + use<P>
    where
        P: Fn(&LogRecord, Option<&Resource>, Option<&InstrumentationScope>) -> bool + Send + 'static,
    {
        self.log_dispatcher.await_item(Box::new(predicate))
    }

    /// Awaits a metric that matches the given predicate. Same semantics as [`Self::await_trace`].
    pub fn await_metric<P>(&self, predicate: P) -> impl Future<Output = Option<Metric>> + Send + use<P>
    where
        P: Fn(&Metric, Option<&Resource>, Option<&InstrumentationScope>) -> bool + Send + 'static,
    {
        self.metric_dispatcher.await_item(Box::new(predicate))
    }
}

impl Drop for OtelTapHttpProtobufReceiver {

    fn drop(&mut self) {

        // Ending streams and awaiters right away. The OtelReceiver (a field) is dropped right after this,
        // which stops listening and disconnects its channels, which in turn ends the forwarding threads.
        self.trace_dispatcher.close();
        self.log_dispatcher.close();
        self.metric_dispatcher.close();
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use std::time::Duration;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::logs::v1::ScopeLogs;
    use opentelemetry_proto::tonic::metrics::v1::ScopeMetrics;
    use opentelemetry_proto::tonic::trace::v1::ScopeSpans;
    use prost::Message;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio_stream::StreamExt;

    // Fails the test instead of hanging, if the expected telemetry never arrives
    async fn within<T>(future: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(5), future).await.expect("timed out")
    }

    // Sends an OTLP/HTTP protobuf POST to the receiver and returns the response's status line
    async fn post(port: u16, path: &str, body: Vec<u8>) -> String {

        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let head = format!(
            "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(&body).await.unwrap();

        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        String::from_utf8_lossy(&response).lines().next().unwrap_or_default().to_string()
    }

    // A ResourceSpans with a single span of the given name
    fn resource_spans(span_name: &str) -> ResourceSpans {
        ResourceSpans {
            scope_spans: vec![ScopeSpans { spans: vec![Span { name: span_name.into(), ..Default::default() }], ..Default::default() }],
            ..Default::default()
        }
    }

    async fn post_spans(port: u16, resource_spans: ResourceSpans) {
        let body = ExportTraceServiceRequest { resource_spans: vec![resource_spans] }.encode_to_vec();
        assert_eq!(post(port, "/v1/traces", body).await, "HTTP/1.1 200 OK");
    }

    #[tokio::test]
    async fn streams_and_awaiters_receive_posted_telemetry() {

        // Port 0 (the default) lets the OS choose a free port, which http_port() then reports
        let receiver = OtelTapHttpProtobufReceiver::start(&Default::default()).await.unwrap();
        let port = receiver.http_port();
        assert_ne!(port, 0);

        let mut traces = receiver.stream_traces();
        let mut logs = receiver.stream_logs();
        let mut metrics = receiver.stream_metrics();

        // The trace awaiter also checks that predicates get the item's resource and scope
        let span = receiver.await_trace(|span, resource, scope| {
            span.name == "test span"
                && resource.is_some_and(|r| r.dropped_attributes_count == 7)
                && scope.is_some_and(|s| s.name == "test scope")
        });
        let log = receiver.await_log(|log, _, _| log.severity_text == "INFO");
        let metric = receiver.await_metric(|metric, _, _| metric.name == "test metric");

        let resource_spans = ResourceSpans {
            resource: Some(Resource { dropped_attributes_count: 7, ..Default::default() }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope { name: "test scope".into(), ..Default::default() }),
                spans: vec![Span { name: "test span".into(), ..Default::default() }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let resource_logs = ResourceLogs {
            scope_logs: vec![ScopeLogs { log_records: vec![LogRecord { severity_text: "INFO".into(), ..Default::default() }], ..Default::default() }],
            ..Default::default()
        };
        let resource_metrics = ResourceMetrics {
            scope_metrics: vec![ScopeMetrics { metrics: vec![Metric { name: "test metric".into(), ..Default::default() }], ..Default::default() }],
            ..Default::default()
        };

        post_spans(port, resource_spans.clone()).await;
        let body = ExportLogsServiceRequest { resource_logs: vec![resource_logs.clone()] }.encode_to_vec();
        assert_eq!(post(port, "/v1/logs", body).await, "HTTP/1.1 200 OK");
        let body = ExportMetricsServiceRequest { resource_metrics: vec![resource_metrics.clone()] }.encode_to_vec();
        assert_eq!(post(port, "/v1/metrics", body).await, "HTTP/1.1 200 OK");

        // Streams yield Resource* messages as received, awaiters yield the matching individual items
        assert_eq!(within(traces.next()).await, Some(resource_spans));
        assert_eq!(within(logs.next()).await, Some(resource_logs));
        assert_eq!(within(metrics.next()).await, Some(resource_metrics));

        assert_eq!(within(span).await.unwrap().name, "test span");
        assert_eq!(within(log).await.unwrap().severity_text, "INFO");
        assert_eq!(within(metric).await.unwrap().name, "test metric");
    }

    #[tokio::test]
    async fn awaiters_complete_in_order_once_per_span() {

        let receiver = OtelTapHttpProtobufReceiver::start(&Default::default()).await.unwrap();
        let port = receiver.http_port();

        // A cancelled (dropped) awaiter must not swallow a span meant for the others
        drop(receiver.await_trace(|_, _, _| true));

        let first = receiver.await_trace(|_, _, _| true);
        let second = receiver.await_trace(|_, _, _| true);

        // Both awaiters match any span, yet each span completes only one of them, the earliest registered first
        post_spans(port, resource_spans("first")).await;
        post_spans(port, resource_spans("second")).await;

        assert_eq!(within(first).await.unwrap().name, "first");
        assert_eq!(within(second).await.unwrap().name, "second");
    }

    #[tokio::test]
    async fn drop_ends_streams_and_pending_awaiters() {

        let receiver = OtelTapHttpProtobufReceiver::start(&Default::default()).await.unwrap();

        let mut traces = receiver.stream_traces();
        let span = receiver.await_trace(|_, _, _| true);

        // Streams and awaiters outlive the receiver, and get completed when it's dropped
        drop(receiver);

        assert_eq!(within(traces.next()).await, None);
        assert_eq!(within(span).await, None);
    }
}
