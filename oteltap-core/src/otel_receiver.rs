use std::io::{Error, ErrorKind};
use std::sync::{Arc};
use std::sync::mpsc::Sender;
use std::{convert::Infallible, net::SocketAddr};

use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, StatusCode};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
use opentelemetry_proto::tonic::metrics::v1::Metric;
use prost::Message;
use tokio::net::TcpListener;
use tokio::runtime::{Handle, Runtime};
use tokio::task::JoinSet;
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest,
    ExportTraceServiceResponse
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest,
    ExportLogsServiceResponse
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest,
    ExportMetricsServiceResponse
};

use crate::otel_reemitter::OtelReemitter;

// Embedded OTLP receiver. Listens for http/protobuf requests on a given port and forwards telemetry data to the provided senders.
// Optionally, re-emits the data to another endpoint.
pub struct OtelReceiver {

    // Our own tokio  runtime
    #[allow(dead_code)]
    runtime: Runtime,
}

impl OtelReceiver {

    pub fn start(
        port: u16,
        traces_senders: Vec<Sender<ResourceSpans>>,
        logs_senders: Vec<Sender<LogRecord>>,
        metrics_senders: Vec<Sender<Metric>>,
        reemit_traces_to: Option<&str>,
        reemit_logs_to: Option<&str>,
        reemit_metrics_to: Option<&str>,
        listen_on_all_interfaces: bool,
    ) -> std::io::Result<Self> {

        let trace_reemitter = reemit_traces_to.map(OtelReemitter::new).transpose()?;
        let logs_reemitter = reemit_logs_to.map(OtelReemitter::new).transpose()?;
        let metrics_reemitter = reemit_metrics_to.map(OtelReemitter::new).transpose()?;

        if Handle::try_current().is_ok() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "OtelReceiver::start() should be called from a non-async context",
            ));
        }

        let addr = if listen_on_all_interfaces {
            SocketAddr::from(([0, 0, 0, 0], port))
        } else {
            SocketAddr::from(([127, 0, 0, 1], port))
        };

        // Synchronously try to start listening, return an error if it fails (e.g., port already in use)
        let runtime = Runtime::new()?;
        let listener = runtime.block_on(TcpListener::bind(addr))?;

        // Serving requests in the thread pool
        runtime.spawn(Self::serve(
            listener,
            Arc::from(traces_senders),
            Arc::from(logs_senders),
            Arc::from(metrics_senders),
            trace_reemitter.map(Arc::new),
            logs_reemitter.map(Arc::new),
            metrics_reemitter.map(Arc::new),
        ));

        Ok(Self { runtime })
    }

    // Serve incoming connections and spawn a new task for each connection
    async fn serve(
        listener: TcpListener,
        traces_senders: Arc<[Sender<ResourceSpans>]>,
        logs_senders: Arc<[Sender<LogRecord>]>,
        metrics_senders: Arc<[Sender<Metric>]>,
        trace_reemitter: Option<Arc<OtelReemitter>>,
        logs_reemitter: Option<Arc<OtelReemitter>>,
        metrics_reemitter: Option<Arc<OtelReemitter>>,
    ) {

        // Connection tasks are owned by this set rather than spawned independently.
        // Dropping serve() (e.g. by aborting its task) drops the set, which aborts all connections and their senders,
        // so keep-alive connections can't keep the channels open.
        let mut connection_tasks = JoinSet::new();

        loop {

            let (stream, _) = match listener.accept().await {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("Failed to accept connection: {}", e);
                    continue;
                },
            };

            // Remove finished connections, so that the set doesn't grow indefinitely.
            while connection_tasks.try_join_next().is_some() {}

            let traces_senders = traces_senders.clone();
            let logs_senders = logs_senders.clone();
            let metrics_senders = metrics_senders.clone();

            let trace_reemitter = trace_reemitter.clone();
            let logs_reemitter = logs_reemitter.clone();
            let metrics_reemitter = metrics_reemitter.clone();

            let io = TokioIo::new(stream);
            connection_tasks.spawn(async move {

                if let Err(err) = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(
                        io,
                        service_fn(|r| Self::handle(
                            r,
                            traces_senders.clone(),
                            logs_senders.clone(),
                            metrics_senders.clone(),
                            trace_reemitter.clone(),
                            logs_reemitter.clone(),
                            metrics_reemitter.clone())
                        )
                    )
                    .await
                {
                    eprintln!("Connection error: {}", err);
                }
            });
        }
    }

    // Handle incoming HTTP requests and route them to the appropriate handler based on the request path
    async fn handle(
        req: Request<Incoming>,
        traces_senders: Arc<[Sender<ResourceSpans>]>,
        logs_senders: Arc<[Sender<LogRecord>]>,
        metrics_senders: Arc<[Sender<Metric>]>,
        trace_reemitter: Option<Arc<OtelReemitter>>,
        logs_reemitter: Option<Arc<OtelReemitter>>,
        metrics_reemitter: Option<Arc<OtelReemitter>>,
    ) -> Result<Response<Full<Bytes>>, Infallible> {

        match(req.method(), req.uri().path()) {
            (&hyper::Method::POST, "/v1/traces") => 
                Self::handle_traces(req, traces_senders.clone(), trace_reemitter.clone()).await,
            (&hyper::Method::POST, "/v1/logs") => 
                Self::handle_logs(req, logs_senders.clone(), logs_reemitter.clone()).await,
            (&hyper::Method::POST, "/v1/metrics") => 
                Self::handle_metrics(req, metrics_senders.clone(), metrics_reemitter.clone()).await,
            _ =>
                Ok(Self::string_response(StatusCode::NOT_FOUND, "Not Found"))
        }
    }

    // Handle incoming trace requests, decode the request body, and send each ResourceSpans to the provided senders
    async fn handle_traces(
        req: Request<Incoming>,
        senders: Arc<[Sender<ResourceSpans>]>,
        reemitter: Option<Arc<OtelReemitter>>
    ) -> Result<Response<Full<Bytes>>, Infallible> {

        let request_bytes = match req.collect().await {
            Ok(c) => c.to_bytes(),
            Err(_) => {
                return Ok(Self::string_response(StatusCode::BAD_REQUEST, "Failed to read trace request body"));
            }
        };

        let trace_request = match ExportTraceServiceRequest::decode(request_bytes.clone()) {
            Ok(req) => req,
            Err(_) => {
                return Ok(Self::string_response(StatusCode::BAD_REQUEST, "Failed to decode trace request body"));
            }
        };

        // Pushing each ResourceSpans (with its resource and scopes intact) to all senders
        for resource_spans in trace_request.resource_spans {
            for sender in senders.iter() {
                let _ = sender.send(resource_spans.clone());
            }
        }

        // If a reemitter is provided, spawn a task to re-emit the request bytes. Intentionally non-blocking.
        if let Some(reemitter) = reemitter {
            tokio::spawn(async move {
                if let Err(e) = reemitter.reemit(request_bytes).await {
                    eprintln!("Failed to re-emit traces: {}", e);
                }
            });
        }

        Ok(Self::message_response(&ExportTraceServiceResponse::default()))
    }

    // Handle incoming log requests, decode the request body, and send the log records to the provided senders
    async fn handle_logs(
        req: Request<Incoming>,
        senders: Arc<[Sender<LogRecord>]>,
        reemitter: Option<Arc<OtelReemitter>>
    ) -> Result<Response<Full<Bytes>>, Infallible> {

        let request_bytes = match req.collect().await {
            Ok(c) => c.to_bytes(),
            Err(_) => {
                return Ok(Self::string_response(StatusCode::BAD_REQUEST, "Failed to read log request body"));
            }
        };

        let log_request = match ExportLogsServiceRequest::decode(request_bytes.clone()) {
            Ok(req) => req,
            Err(_) => {
                return Ok(Self::string_response(StatusCode::BAD_REQUEST, "Failed to decode log request body"));
            }
        };

        let logs: Vec<_> = log_request
            .resource_logs
            .iter()
            .flat_map(|rl| &rl.scope_logs)
            .flat_map(|sl| &sl.log_records)
            .collect();

        // Pushing the batch to all senders
        for log in logs {
            for sender in senders.iter() {
                let _ = sender.send(log.clone());
            }
        }

        // If a reemitter is provided, spawn a task to re-emit the request bytes. Intentionally non-blocking.
        if let Some(reemitter) = reemitter {
            tokio::spawn(async move {
                if let Err(e) = reemitter.reemit(request_bytes).await {
                    eprintln!("Failed to re-emit logs: {}", e);
                }
            });
        }

        Ok(Self::message_response(&ExportLogsServiceResponse::default()))
    }

    // Handle incoming metric requests, decode the request body, and send the metrics to the provided senders
    async fn handle_metrics(
        req: Request<Incoming>,
        senders: Arc<[Sender<Metric>]>,
        reemitter: Option<Arc<OtelReemitter>>
    ) -> Result<Response<Full<Bytes>>, Infallible> {

        let request_bytes = match req.collect().await {
            Ok(c) => c.to_bytes(),
            Err(_) => {
                return Ok(Self::string_response(StatusCode::BAD_REQUEST, "Failed to read metric request body"));
            }
        };

        let metric_request = match ExportMetricsServiceRequest::decode(request_bytes.clone()) {
            Ok(req) => req,
            Err(_) => {
                return Ok(Self::string_response(StatusCode::BAD_REQUEST, "Failed to decode metric request body"));
            }
        };

        let metrics: Vec<_> = metric_request
            .resource_metrics
            .iter()
            .flat_map(|rm| &rm.scope_metrics)
            .flat_map(|sc| &sc.metrics)
            .collect();

        // Pushing the batch to all senders
        for metric in metrics {
            for sender in senders.iter() {
                let _ = sender.send(metric.clone());
            }
        }

        // If a reemitter is provided, spawn a task to re-emit the request bytes. Intentionally non-blocking.
        if let Some(reemitter) = reemitter {
            tokio::spawn(async move {
                if let Err(e) = reemitter.reemit(request_bytes).await {
                    eprintln!("Failed to re-emit metrics: {}", e);
                }
            });
        }

        Ok(Self::message_response(&ExportMetricsServiceResponse::default()))
    }

    // Helper function to create a response with a protobuf message body
    fn message_response<T: Message>(body: &T) -> Response<Full<Bytes>> {
        Response::builder()
            .status(StatusCode::OK)
            .header(hyper::header::CONTENT_TYPE, "application/x-protobuf")
            .body(Full::new(Bytes::from(body.encode_to_vec())))
            .unwrap()
    }

    // Helper function to create a response with a string body
    fn string_response(status: StatusCode, body: &str) -> Response<Full<Bytes>> {
        Response::builder()
            .status(status)
            .body(Full::new(Bytes::from(body.to_string())))
            .unwrap()
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use opentelemetry_proto::tonic::{
        logs::v1::{ResourceLogs, ScopeLogs},
        metrics::v1::{ResourceMetrics, ScopeMetrics},
        trace::v1::{ScopeSpans, Span},
    };
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::sync::mpsc::channel;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(5);

    // Send a raw HTTP/1.1 request and return the full response for status, header, and body assertions.
    fn request(port: u16, method: &str, path: &str, body: &[u8]) -> String {

        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        let mut stream = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();

        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len(),
        )
        .unwrap();

        stream.write_all(body).unwrap();

        // The request asks the server to close the connection so EOF marks the end of the response.
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();

        response
    }

    #[test]
    fn routes_and_forwards_each_telemetry_signal() {

        let (trace_tx, trace_rx) = channel();
        let (second_trace_tx, second_trace_rx) = channel();
        let (log_tx, log_rx) = channel();
        let (metric_tx, metric_rx) = channel();

        let port = 4318;
        let _receiver = OtelReceiver::start(
            port,
            vec![trace_tx, second_trace_tx],
            vec![log_tx],
            vec![metric_tx],
            None,
            None,
            None,
            false,
        )
        .unwrap();

        let span = Span {
            name: "test span".into(),
            ..Default::default()
        };
        let log = LogRecord {
            severity_text: "INFO".into(),
            ..Default::default()
        };
        let metric = Metric {
            name: "test metric".into(),
            ..Default::default()
        };

        // Trace subscribers receive whole ResourceSpans, so the schema URL set here must come through intact.
        let resource_spans = ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![span],
                ..Default::default()
            }],
            schema_url: "test schema".into(),
            ..Default::default()
        };
        
        // OTLP nests records under resources and scopes; log and metric subscribers receive individual records.
        let traces = ExportTraceServiceRequest {
            resource_spans: vec![resource_spans.clone()],
        };
        let logs = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![log.clone()],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let metrics = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![metric.clone()],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        for (path, body) in [
            ("/v1/traces", traces.encode_to_vec()),
            ("/v1/logs", logs.encode_to_vec()),
            ("/v1/metrics", metrics.encode_to_vec()),
        ] {
            let response = request(port, "POST", path, &body);
            assert!(response.starts_with("HTTP/1.1 200 "), "{path}: {response}");
            assert!(response.contains("\r\ncontent-type: application/x-protobuf\r\n"));
        }

        // A successful HTTP response alone does not prove delivery or fan-out to both trace subscribers.
        assert_eq!(trace_rx.recv_timeout(TIMEOUT).unwrap(), resource_spans);
        assert_eq!(second_trace_rx.recv_timeout(TIMEOUT).unwrap(), resource_spans);
        assert_eq!(log_rx.recv_timeout(TIMEOUT).unwrap(), log);
        assert_eq!(metric_rx.recv_timeout(TIMEOUT).unwrap(), metric);
    }

    #[test]
    fn rejects_malformed_protobuf() {

        let (trace_tx, trace_rx) = channel();
        let port = 4319;
        let _receiver =
            OtelReceiver::start(port, vec![trace_tx], vec![], vec![], None, None, None, false)
                .unwrap();

        // A lone continuation byte is a truncated protobuf varint.
        for (path, signal) in [
            ("/v1/traces", "trace"),
            ("/v1/logs", "log"),
            ("/v1/metrics", "metric"),
        ] {
            let response = request(port, "POST", path, &[0x80]);
            assert!(response.starts_with("HTTP/1.1 400 "), "{path}: {response}");
            let (_, body) = response.split_once("\r\n\r\n").unwrap();
            assert_eq!(body, format!("Failed to decode {signal} request body"), "{path}");
        }

        // A decode failure must not produce a trace record for subscribers.
        assert_eq!(trace_rx.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty));
    }

    #[test]
    fn rejects_unknown_paths_and_unsupported_methods() {

        let port = 4320;
        let _receiver =
            OtelReceiver::start(port, vec![], vec![], vec![], None, None, None, false).unwrap();

        // Keep one half of the route valid in each case to check both dispatch conditions.
        for (method, path) in [("POST", "/v1/unknown"), ("GET", "/v1/traces")] {
            let response = request(port, method, path, &[]);
            assert!(response.starts_with("HTTP/1.1 404 "), "{method} {path}: {response}");
        }
    }

    #[tokio::test]
    async fn start_rejects_an_async_context() {

        // Startup blocks on its own runtime, so calling it from an active runtime must return an error.
        let result = OtelReceiver::start(0, vec![], vec![], vec![], None, None, None, false);

        assert!(matches!(result, Err(error) if error.kind() == ErrorKind::Unsupported));
    }
}
