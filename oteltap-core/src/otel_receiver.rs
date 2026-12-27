use std::io::{Error, ErrorKind, Read};
use std::sync::{Arc};
use std::sync::mpsc::Sender;
use std::{convert::Infallible, net::SocketAddr};

use http_body_util::{BodyExt, Full};
use flate2::read::GzDecoder;
use hyper::{Request, Response, StatusCode};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use opentelemetry_proto::tonic::logs::v1::ResourceLogs;
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
use opentelemetry_proto::tonic::metrics::v1::ResourceMetrics;
use prost::Message;
use tokio::net::TcpListener;
use tokio::runtime::{Handle, Runtime};
use tokio::task::{AbortHandle, JoinSet};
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

// Upper bound for a gzip-decompressed request body, protecting against decompression bombs.
// Protobuf messages are limited to 2 GiB, so no valid OTLP request can exceed this.
const MAX_DECOMPRESSED_BODY_SIZE: u64 = 2 * 1024 * 1024 * 1024;

// Embedded OTLP receiver. Listens for http/protobuf requests on a given port and forwards telemetry data to the provided senders.
// Optionally, re-emits the data to another endpoint.
pub struct OtelReceiver {

    // Our own tokio runtime, if started with start(). None if started with start_async(), which uses the caller's runtime.
    runtime: Option<Runtime>,

    // The serve() task. Aborting it drops all connections and, with them, the senders.
    server_task: AbortHandle,

    // The port actually listened on (differs from the requested one if port 0 was passed)
    port: u16,
}

impl OtelReceiver {

    // Returns the port the receiver actually listens on. Useful when started with port 0 (OS-assigned).
    pub fn port(&self) -> u16 {
        self.port
    }

    // Starts the receiver on its own tokio runtime. Must be called from a non-async context (use start_async() otherwise).
    pub fn start(
        port: u16,
        traces_senders: Vec<Sender<ResourceSpans>>,
        logs_senders: Vec<Sender<ResourceLogs>>,
        metrics_senders: Vec<Sender<ResourceMetrics>>,
        reemit_traces_to: Option<&str>,
        reemit_logs_to: Option<&str>,
        reemit_metrics_to: Option<&str>,
        listen_on_all_interfaces: bool,
    ) -> std::io::Result<Self> {

        if Handle::try_current().is_ok() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "OtelReceiver::start() should be called from a non-async context. Use start_async() instead",
            ));
        }

        // Synchronously try to start listening, return an error if it fails (e.g., port already in use).
        // The server task is spawned onto this runtime, and keeps running on its worker threads after block_on() returns.
        let runtime = Runtime::new()?;
        let mut receiver = runtime.block_on(Self::start_async(
            port,
            traces_senders,
            logs_senders,
            metrics_senders,
            reemit_traces_to,
            reemit_logs_to,
            reemit_metrics_to,
            listen_on_all_interfaces,
        ))?;

        receiver.runtime = Some(runtime);
        Ok(receiver)
    }

    // Starts the receiver on the current tokio runtime. Must be called from within a tokio runtime.
    pub async fn start_async(
        port: u16,
        traces_senders: Vec<Sender<ResourceSpans>>,
        logs_senders: Vec<Sender<ResourceLogs>>,
        metrics_senders: Vec<Sender<ResourceMetrics>>,
        reemit_traces_to: Option<&str>,
        reemit_logs_to: Option<&str>,
        reemit_metrics_to: Option<&str>,
        listen_on_all_interfaces: bool,
    ) -> std::io::Result<Self> {

        let trace_reemitter = reemit_traces_to.map(OtelReemitter::new).transpose()?;
        let logs_reemitter = reemit_logs_to.map(OtelReemitter::new).transpose()?;
        let metrics_reemitter = reemit_metrics_to.map(OtelReemitter::new).transpose()?;

        let addr = if listen_on_all_interfaces {
            SocketAddr::from(([0, 0, 0, 0], port))
        } else {
            SocketAddr::from(([127, 0, 0, 1], port))
        };

        let listener = TcpListener::bind(addr).await?;
        let port = listener.local_addr()?.port();

        // Serving requests in the background
        let server_task = tokio::spawn(Self::serve(
            listener,
            Arc::from(traces_senders),
            Arc::from(logs_senders),
            Arc::from(metrics_senders),
            trace_reemitter.map(Arc::new),
            logs_reemitter.map(Arc::new),
            metrics_reemitter.map(Arc::new),
        ));

        Ok(Self { runtime: None, server_task: server_task.abort_handle(), port })
    }

    // Serve incoming connections and spawn a new task for each connection
    async fn serve(
        listener: TcpListener,
        traces_senders: Arc<[Sender<ResourceSpans>]>,
        logs_senders: Arc<[Sender<ResourceLogs>]>,
        metrics_senders: Arc<[Sender<ResourceMetrics>]>,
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
        logs_senders: Arc<[Sender<ResourceLogs>]>,
        metrics_senders: Arc<[Sender<ResourceMetrics>]>,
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
            _ => {
                // Printing, so that a misconfigured exporter (e.g. one using OTLP/gRPC) doesn't fail silently.
                eprintln!("OtelTap: unsupported request {} {}. Only OTLP/HTTP protobuf POSTs to /v1/traces, /v1/logs and /v1/metrics are supported", req.method(), req.uri().path());
                Ok(Self::string_response(StatusCode::NOT_FOUND, "Not Found"))
            }
        }
    }

    // Reads the whole request body, decompressing it if it was sent with Content-Encoding: gzip
    // (OTLP/HTTP servers must accept both uncompressed and gzip-compressed requests).
    async fn read_body(req: Request<Incoming>) -> Result<Bytes, Response<Full<Bytes>>> {

        let encoding = req.headers()
            .get(hyper::header::CONTENT_ENCODING)
            .map(|v| v.to_str().unwrap_or_default().trim().to_ascii_lowercase());

        let gzipped = match encoding.as_deref() {
            None | Some("") | Some("identity") => false,
            Some("gzip") => true,
            Some(other) => {
                return Err(Self::string_response(
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    &format!("Unsupported Content-Encoding: {other}. Supported: gzip, identity")));
            }
        };

        let body = match req.collect().await {
            Ok(c) => c.to_bytes(),
            Err(_) => {
                return Err(Self::string_response(StatusCode::BAD_REQUEST, "Failed to read request body"));
            }
        };

        if !gzipped {
            return Ok(body);
        }

        // Capping the output, so that a small compressed body can't expand into unbounded memory.
        // A body cut off at the cap fails protobuf decoding at the next step.
        let mut decompressed = Vec::new();
        if GzDecoder::new(&body[..]).take(MAX_DECOMPRESSED_BODY_SIZE).read_to_end(&mut decompressed).is_err() {
            return Err(Self::string_response(StatusCode::BAD_REQUEST, "Failed to decompress request body"));
        }

        Ok(Bytes::from(decompressed))
    }

    // Handle incoming trace requests, decode the request body, and send each ResourceSpans to the provided senders
    async fn handle_traces(
        req: Request<Incoming>,
        senders: Arc<[Sender<ResourceSpans>]>,
        reemitter: Option<Arc<OtelReemitter>>
    ) -> Result<Response<Full<Bytes>>, Infallible> {

        // Captured before read_body() consumes the request, to be re-emitted along with the body.
        let headers = req.headers().clone();

        let request_bytes = match Self::read_body(req).await {
            Ok(b) => b,
            Err(response) => return Ok(response),
        };

        let trace_request = match ExportTraceServiceRequest::decode(request_bytes.clone()) {
            Ok(req) => req,
            Err(_) => {
                return Ok(Self::string_response(StatusCode::BAD_REQUEST, "Failed to decode trace request body"));
            }
        };

        // Pushing each ResourceSpans (with its resource and scopes intact) to all senders
        for rs in trace_request.resource_spans {
            for sender in senders.iter() {
                let _ = sender.send(rs.clone());
            }
        }

        // If a reemitter is provided, spawn a task to re-emit the request bytes. Intentionally non-blocking.
        if let Some(reemitter) = reemitter {
            tokio::spawn(async move {
                if let Err(e) = reemitter.reemit(request_bytes, headers).await {
                    eprintln!("Failed to re-emit traces: {}", e);
                }
            });
        }

        Ok(Self::message_response(&ExportTraceServiceResponse::default()))
    }

    // Handle incoming log requests, decode the request body, and send each ResourceLogs to the provided senders
    async fn handle_logs(
        req: Request<Incoming>,
        senders: Arc<[Sender<ResourceLogs>]>,
        reemitter: Option<Arc<OtelReemitter>>
    ) -> Result<Response<Full<Bytes>>, Infallible> {

        // Captured before read_body() consumes the request, to be re-emitted along with the body.
        let headers = req.headers().clone();

        let request_bytes = match Self::read_body(req).await {
            Ok(b) => b,
            Err(response) => return Ok(response),
        };

        let log_request = match ExportLogsServiceRequest::decode(request_bytes.clone()) {
            Ok(req) => req,
            Err(_) => {
                return Ok(Self::string_response(StatusCode::BAD_REQUEST, "Failed to decode log request body"));
            }
        };

        // Pushing each ResourceLogs (with its resource and scopes intact) to all senders
        for rl in log_request.resource_logs {
            for sender in senders.iter() {
                let _ = sender.send(rl.clone());
            }
        }

        // If a reemitter is provided, spawn a task to re-emit the request bytes. Intentionally non-blocking.
        if let Some(reemitter) = reemitter {
            tokio::spawn(async move {
                if let Err(e) = reemitter.reemit(request_bytes, headers).await {
                    eprintln!("Failed to re-emit logs: {}", e);
                }
            });
        }

        Ok(Self::message_response(&ExportLogsServiceResponse::default()))
    }

    // Handle incoming metric requests, decode the request body, and send each ResourceMetrics to the provided senders
    async fn handle_metrics(
        req: Request<Incoming>,
        senders: Arc<[Sender<ResourceMetrics>]>,
        reemitter: Option<Arc<OtelReemitter>>
    ) -> Result<Response<Full<Bytes>>, Infallible> {

        // Captured before read_body() consumes the request, to be re-emitted along with the body.
        let headers = req.headers().clone();

        let request_bytes = match Self::read_body(req).await {
            Ok(b) => b,
            Err(response) => return Ok(response),
        };

        let metric_request = match ExportMetricsServiceRequest::decode(request_bytes.clone()) {
            Ok(req) => req,
            Err(_) => {
                return Ok(Self::string_response(StatusCode::BAD_REQUEST, "Failed to decode metric request body"));
            }
        };

        // Pushing each ResourceMetrics (with its resource and scopes intact) to all senders
        for rm in metric_request.resource_metrics {
            for sender in senders.iter() {
                let _ = sender.send(rm.clone());
            }
        }

        // If a reemitter is provided, spawn a task to re-emit the request bytes. Intentionally non-blocking.
        if let Some(reemitter) = reemitter {
            tokio::spawn(async move {
                if let Err(e) = reemitter.reemit(request_bytes, headers).await {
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

impl Drop for OtelReceiver {

    fn drop(&mut self) {

        // Stops listening and drops all connections (and their senders, which disconnects the channels).
        // With start_async(), this happens asynchronously, next time the caller's runtime gets to the task.
        self.server_task.abort();

        if let Some(runtime) = self.runtime.take() {
            if Handle::try_current().is_ok() {
                // Dropping a runtime from within an async context panics, so shutting it down without waiting
                runtime.shutdown_background();
            }
            // Otherwise the runtime is dropped here, which drops all its tasks before returning
        }
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use opentelemetry_proto::tonic::{
        logs::v1::{LogRecord, ScopeLogs},
        metrics::v1::{Metric, ScopeMetrics},
        trace::v1::{ScopeSpans, Span},
    };
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::sync::mpsc::channel;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(5);

    // Send a raw HTTP/1.1 request and return the full response for status, header, and body assertions.
    fn request(port: u16, method: &str, path: &str, body: &[u8]) -> String {

        request_with_headers(port, method, path, "", body)
    }

    // Same as request(), with extra raw header lines (each ending with \r\n) added to the request.
    fn request_with_headers(port: u16, method: &str, path: &str, extra_headers: &str, body: &[u8]) -> String {

        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        let mut stream = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();

        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-protobuf\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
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

        // Subscribers receive whole ResourceSpans/ResourceLogs/ResourceMetrics, so the schema URLs set here must come through intact.
        let resource_spans = ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![span],
                ..Default::default()
            }],
            schema_url: "test schema".into(),
            ..Default::default()
        };
        let resource_logs = ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![log],
                ..Default::default()
            }],
            schema_url: "test schema".into(),
            ..Default::default()
        };
        let resource_metrics = ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![metric],
                ..Default::default()
            }],
            schema_url: "test schema".into(),
            ..Default::default()
        };
        
        let traces = ExportTraceServiceRequest {
            resource_spans: vec![resource_spans.clone()],
        };
        let logs = ExportLogsServiceRequest {
            resource_logs: vec![resource_logs.clone()],
        };
        let metrics = ExportMetricsServiceRequest {
            resource_metrics: vec![resource_metrics.clone()],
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
        assert_eq!(log_rx.recv_timeout(TIMEOUT).unwrap(), resource_logs);
        assert_eq!(metric_rx.recv_timeout(TIMEOUT).unwrap(), resource_metrics);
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

    #[test]
    fn accepts_gzip_and_rejects_unsupported_encodings() {

        let (trace_tx, trace_rx) = channel();
        let port = 4324;
        let _receiver =
            OtelReceiver::start(port, vec![trace_tx], vec![], vec![], None, None, None, false).unwrap();

        let resource_spans = ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span { name: "gzipped span".into(), ..Default::default() }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let body = ExportTraceServiceRequest { resource_spans: vec![resource_spans.clone()] }.encode_to_vec();

        // Compress the body the way OTLP exporters do with gzip compression enabled.
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(&body).unwrap();
        let gzipped = encoder.finish().unwrap();

        // A gzip body is decompressed before decoding and delivered like an uncompressed one.
        let response = request_with_headers(port, "POST", "/v1/traces", "Content-Encoding: gzip\r\n", &gzipped);
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert_eq!(trace_rx.recv_timeout(TIMEOUT).unwrap(), resource_spans);

        // A body claiming gzip that isn't valid gzip is a client error.
        let response = request_with_headers(port, "POST", "/v1/traces", "Content-Encoding: gzip\r\n", &body);
        assert!(response.starts_with("HTTP/1.1 400 "), "{response}");

        // Encodings other than gzip/identity are rejected with 415 instead of failing protobuf decoding.
        let response = request_with_headers(port, "POST", "/v1/traces", "Content-Encoding: br\r\n", &body);
        assert!(response.starts_with("HTTP/1.1 415 "), "{response}");

        // Rejected requests must not produce records for subscribers.
        assert_eq!(trace_rx.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty));
    }

    #[tokio::test]
    async fn start_rejects_an_async_context() {

        // Startup blocks on its own runtime, so calling it from an active runtime must return an error.
        let result = OtelReceiver::start(0, vec![], vec![], vec![], None, None, None, false);

        assert!(matches!(result, Err(error) if error.kind() == ErrorKind::Unsupported));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn start_async_serves_on_callers_runtime_and_disconnects_on_drop() {

        let (trace_tx, trace_rx) = channel();
        let receiver = OtelReceiver::start_async(0, vec![trace_tx], vec![], vec![], None, None, None, false)
            .await
            .unwrap();

        // The blocking test client and channel reads run off the runtime's worker threads.
        let port = receiver.port();
        let body = ExportTraceServiceRequest { resource_spans: vec![ResourceSpans::default()] }.encode_to_vec();
        let (response, received) = tokio::task::spawn_blocking(move || {
            let response = request(port, "POST", "/v1/traces", &body);
            (response, trace_rx.recv_timeout(TIMEOUT).map(|_| trace_rx))
        })
        .await
        .unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        let trace_rx = received.expect("no ResourceSpans received");

        // Dropping the receiver inside the runtime must not panic, and must eventually disconnect the channel.
        drop(receiver);
        let result = tokio::task::spawn_blocking(move || trace_rx.recv_timeout(TIMEOUT)).await.unwrap();
        assert_eq!(result, Err(std::sync::mpsc::RecvTimeoutError::Disconnected));
    }
}
