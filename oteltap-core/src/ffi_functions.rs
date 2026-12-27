use std::collections::BTreeMap;
use std::ffi::CStr;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;
use opentelemetry_proto::tonic::logs::v1::ResourceLogs;
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
use opentelemetry_proto::tonic::metrics::v1::ResourceMetrics;
use std::os::raw::c_char;
use std::sync::atomic::{AtomicU64, Ordering};
use prost::Message;

use crate::{OtelReceiver, OtelTapStatus};
use crate::ffi_functions_flags::*;

// Atomic counter for generating unique handles for OtelReceivers
static NEXT_HANDLE: AtomicU64 = AtomicU64::new(1);

// Static map of OtelReceivers, so that we can return opaque handles (safety)
static OTEL_RECEIVERS: Mutex<BTreeMap<u64, Mutex<OtelReceiver>>> = Mutex::new(BTreeMap::new());

// Stores the channel receiver and its associated data buffer.
pub(crate) struct ReceiverAndBuf<T> {
    receiver: Receiver<T>,
    buf: Option<Vec<u8>>,
    print_thread: Option<std::thread::JoinHandle<()>>,
}

type BufMap<T> = Mutex<BTreeMap<u64, Arc<Mutex<ReceiverAndBuf<T>>>>>;

// Separate maps for traces, logs and metrics, with a lock per handle in each map.
static TRACE_BUFS: BufMap<ResourceSpans> = Mutex::new(BTreeMap::new());
static LOG_BUFS: BufMap<ResourceLogs> = Mutex::new(BTreeMap::new());
static METRIC_BUFS: BufMap<ResourceMetrics> = Mutex::new(BTreeMap::new());

// Starts OtelTap receiver on the specified port, expecting http/protobuf format, with optional re-emission endpoints for traces, logs, and metrics.
// Returns opaque handle to the created receiver via out_handle, or an error code if failed.
#[unsafe(no_mangle)]
pub extern "C" fn oteltap_start_receiving_http_protobuf(
    port: u16,
    flags: u32,
    reemit_traces_to: *const c_char,
    reemit_logs_to: *const c_char,
    reemit_metrics_to: *const c_char,
    out_handle: *mut u64
) -> i32
{
    if out_handle.is_null() {
        return OtelTapStatus::InvalidArgument as i32;
    }

    let reemit_traces_to = match unsafe { c_style_string_to_rust_string(reemit_traces_to) } {
        Ok(v) => v,
        Err(status) => return status as i32,
    };

    let reemit_logs_to = match unsafe { c_style_string_to_rust_string(reemit_logs_to) } {
        Ok(v) => v,
        Err(status) => return status as i32,
    };

    let reemit_metrics_to = match unsafe { c_style_string_to_rust_string(reemit_metrics_to) } {
        Ok(v) => v,
        Err(status) => return status as i32,
    };

    // FFI channels
    let (trace_sender, trace_receiver) = mpsc::channel();
    let (log_sender, log_receiver) = mpsc::channel();
    let (metric_sender, metric_receiver) = mpsc::channel();

    let mut traces_senders = vec![trace_sender];
    let mut logs_senders = vec![log_sender];
    let mut metrics_senders = vec![metric_sender];

    // Shared opaque handle
    let handle = NEXT_HANDLE.fetch_add(1, Ordering::Relaxed);

    // Printing traces as NDJSON if the corresponding flag is set
    let print_traces_thread = if flags & OTELTAP_PRINT_TRACES_AS_NDJSON != 0 {

        // Starting trace printer thread
        let (sender, receiver) = mpsc::channel();
        traces_senders.push(sender);

        Some(std::thread::spawn(move || print_receiver(receiver, resource_spans_to_ndjson)))

    } else {
        None
    };

    // Printing logs as NDJSON if the corresponding flag is set
    let print_logs_thread = if flags & OTELTAP_PRINT_LOGS_AS_NDJSON != 0 {

        // Starting log printer thread
        let (sender, receiver) = mpsc::channel();
        logs_senders.push(sender);

        Some(std::thread::spawn(move || print_receiver(receiver, resource_logs_to_ndjson)))

    } else {
        None
    };

    // Printing metrics as NDJSON if the corresponding flag is set
    let print_metrics_thread = if flags & OTELTAP_PRINT_METRICS_AS_NDJSON != 0 {

        // Starting metric printer thread
        let (sender, receiver) = mpsc::channel();
        metrics_senders.push(sender);

        Some(std::thread::spawn(move || print_receiver(receiver, resource_metrics_to_ndjson)))

    } else {
        None
    };

    // Starting the OtelReceiver and storing it in the global map
    let otel_receiver = match OtelReceiver::start(
        port,
        traces_senders,
        logs_senders,
        metrics_senders,
        reemit_traces_to.as_deref(),
        reemit_logs_to.as_deref(),
        reemit_metrics_to.as_deref(),
        flags & OTELTAP_LISTEN_ON_ALL_INTERFACES != 0
    ) {
        Ok(receiver) => receiver,
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => return OtelTapStatus::PortTaken as i32,
        Err(_) => return OtelTapStatus::StartFailed as i32,
    };
    OTEL_RECEIVERS.lock().unwrap().insert(handle, Mutex::new(otel_receiver));

    // Storing buffers, receivers, and printer threads in the global maps
    TRACE_BUFS.lock().unwrap().insert(handle, Arc::new(Mutex::new(ReceiverAndBuf { receiver: trace_receiver, buf: None, print_thread: print_traces_thread })));
    LOG_BUFS.lock().unwrap().insert(handle, Arc::new(Mutex::new(ReceiverAndBuf { receiver: log_receiver, buf: None, print_thread: print_logs_thread })));
    METRIC_BUFS.lock().unwrap().insert(handle, Arc::new(Mutex::new(ReceiverAndBuf { receiver: metric_receiver, buf: None, print_thread: print_metrics_thread })));

    unsafe { *out_handle = handle };

    OtelTapStatus::Ok as i32
}

// Stops the OtelTap receiver associated with the given handle, cleaning up resources.
#[unsafe(no_mangle)]
pub extern "C" fn oteltap_stop_receiving(handle: u64) -> i32 {

    let receiver = OTEL_RECEIVERS.lock().unwrap().remove(&handle);
    if let Some(receiver) = receiver {

        // Remove the poll entries first, so that polls arriving from now on get InvalidHandle.
        // Entries are removed one signal at a time, so e.g. a trace poll may already get InvalidHandle
        // while a log poll on the same handle still finds its entry.
        // Polls that have already found their entry keep it alive via their Arc clone. They may still
        // return queued (or, until the receiver is dropped, newly arrived) data, and if the channel is empty
        // they block until the drop below disconnects it (or until their timeout), then return Ok with no data.
        let trace_buf = TRACE_BUFS.lock().unwrap().remove(&handle);
        let log_buf = LOG_BUFS.lock().unwrap().remove(&handle);
        let metric_buf = METRIC_BUFS.lock().unwrap().remove(&handle);

        // Disconnect the senders before locking any poll entry or joining printer threads.
        // A poll blocked on an empty channel holds its entry's lock; disconnecting wakes it up,
        // so the locks below don't have to wait for that poll's full timeout.
        drop(receiver);

        // Any data still queued in the removed channels is discarded once the last Arc to each entry is dropped.
        // That also frees the buffer from the entry's last successful poll, invalidating the pointer returned to the caller.

        if let Some(t) = trace_buf {
            if let Some(print_thread) = t.lock().unwrap().print_thread.take() {
                let _ = print_thread.join();
            }
        }

        if let Some(l) = log_buf {
            if let Some(print_thread) = l.lock().unwrap().print_thread.take() {
                let _ = print_thread.join();
            }
        }

        if let Some(m) = metric_buf {
            if let Some(print_thread) = m.lock().unwrap().print_thread.take() {
                let _ = print_thread.join();
            }
        }

        OtelTapStatus::Ok as i32
    } else {
        OtelTapStatus::InvalidHandle as i32
    }
}

// Returns via out_port the port the receiver associated with the given handle actually listens on.
// Useful when the receiver was started with port 0, letting the OS choose a free port.
#[unsafe(no_mangle)]
pub extern "C" fn oteltap_get_port(handle: u64, out_port: *mut u16) -> i32 {

    if out_port.is_null() {
        return OtelTapStatus::InvalidArgument as i32;
    }

    match OTEL_RECEIVERS.lock().unwrap().get(&handle) {
        Some(receiver) => {
            unsafe { *out_port = receiver.lock().unwrap().port() };
            OtelTapStatus::Ok as i32
        },
        None => OtelTapStatus::InvalidHandle as i32,
    }
}

// Polls for a ResourceSpans (spans grouped with their resource and scopes) with a specified timeout in milliseconds.
// If received, encodes it into a protobuf byte vector and returns a pointer to it and its length.
#[unsafe(no_mangle)]
pub extern "C" fn oteltap_poll_trace(
    handle: u64,
    timeout_ms: u64,
    out_buf: *mut *mut u8,
    out_len: *mut usize
) -> i32 {

    internal_poll(handle, timeout_ms, out_buf, out_len, &TRACE_BUFS) as i32
}

// Polls for a ResourceLogs (log records grouped with their resource and scopes) with a specified timeout in milliseconds.
// If received, encodes it into a protobuf byte vector and returns a pointer to it and its length.
#[unsafe(no_mangle)]
pub extern "C" fn oteltap_poll_log(
    handle: u64,
    timeout_ms: u64,
    out_buf: *mut *mut u8,
    out_len: *mut usize
) -> i32 {

    internal_poll(handle, timeout_ms, out_buf, out_len, &LOG_BUFS) as i32
}

// Polls for a ResourceMetrics (metrics grouped with their resource and scopes) with a specified timeout in milliseconds.
// If received, encodes it into a protobuf byte vector and returns a pointer to it and its length.
#[unsafe(no_mangle)]
pub extern "C" fn oteltap_poll_metric(
    handle: u64,
    timeout_ms: u64,
    out_buf: *mut *mut u8,
    out_len: *mut usize
) -> i32 {

    internal_poll(handle, timeout_ms, out_buf, out_len, &METRIC_BUFS) as i32
}

// Converts a C-style null-terminated string to Rust String (which involves copying the data).
// A null pointer means the optional string was omitted.
unsafe fn c_style_string_to_rust_string(cs: *const c_char) -> Result<Option<String>, OtelTapStatus> {
    if cs.is_null() {
        return Ok(None);
    }
    match unsafe { CStr::from_ptr(cs).to_str() } {
        Ok(s) => Ok(Some(s.to_string())),
        Err(_) => Err(OtelTapStatus::InvalidArgument),
    }
}

fn internal_poll<T: Message>(
    handle: u64,
    timeout_ms: u64,
    out_buf: *mut *mut u8,
    out_len: *mut usize,
    bufs: &BufMap<T>
) -> OtelTapStatus {

    if out_buf.is_null() || out_len.is_null() {
        return OtelTapStatus::InvalidArgument;
    }

    // Release the map lock before waiting for this handle's entry or channel.
    let entry = bufs.lock().unwrap().get(&handle).cloned();
    let Some(entry) = entry else {
        return OtelTapStatus::InvalidHandle;
    };
    let mut buf = entry.lock().unwrap();

    unsafe {
        *out_len = 0;
        *out_buf = std::ptr::null_mut();
    }
    
    match buf.receiver.recv_timeout(Duration::from_millis(timeout_ms)) {
        Ok(v) => {

            let mut data = v.encode_to_vec();

            unsafe {
                *out_len = data.len();
                *out_buf = data.as_mut_ptr();
            }

            // To be dropped when we're called again.
            buf.buf = Some(data);
        },
        Err(RecvTimeoutError::Timeout) => {
        }, // Timeout occurred
        Err(RecvTimeoutError::Disconnected) => {
        } // Channel disconnected
    }

    OtelTapStatus::Ok // Successfully returned data or indicated no data available
}


fn print_receiver<T: Message, F>(receiver: Receiver<T>, serialize_fn: F)
where
    F: Fn(&T) -> Result<String, serde_json::Error>,
{
    // Continuously receive telemetry items from the channel and print them as NDJSON
    for item in receiver {
        match serialize_fn(&item) {
            Ok(json) if json.is_empty() => {}, // Nothing to print (e.g. a ResourceSpans without spans)
            Ok(json) => println!("{json}"),
            Err(e) => eprintln!("Failed to serialize telemetry to JSON: {}", e),
        }
    }
}

// Flattens a ResourceSpans into one NDJSON line per span: {"resource":...,"scope":...,"span":...}.
// Each line is self-contained, so it can be grepped/counted line by line, and lines stay short regardless of batch size.
fn resource_spans_to_ndjson(resource_spans: &ResourceSpans) -> Result<String, serde_json::Error> {

    let resource = serde_json::to_value(&resource_spans.resource)?;

    let mut lines = Vec::new();
    for scope_spans in &resource_spans.scope_spans {

        let scope = serde_json::to_value(&scope_spans.scope)?;

        for span in &scope_spans.spans {
            let span = serde_json::to_value(span)?;
            lines.push(serde_json::json!({ "resource": resource, "scope": scope, "span": span }).to_string());
        }
    }

    Ok(lines.join("\n"))
}

// Flattens a ResourceLogs into one NDJSON line per log record: {"resource":...,"scope":...,"log":...}.
// Same rationale as for spans: self-contained, greppable lines that stay short regardless of batch size.
fn resource_logs_to_ndjson(resource_logs: &ResourceLogs) -> Result<String, serde_json::Error> {

    let resource = serde_json::to_value(&resource_logs.resource)?;

    let mut lines = Vec::new();
    for scope_logs in &resource_logs.scope_logs {

        let scope = serde_json::to_value(&scope_logs.scope)?;

        for log in &scope_logs.log_records {
            let log = serde_json::to_value(log)?;
            lines.push(serde_json::json!({ "resource": resource, "scope": scope, "log": log }).to_string());
        }
    }

    Ok(lines.join("\n"))
}

// Flattens a ResourceMetrics into one NDJSON line per metric: {"resource":...,"scope":...,"metric":...}.
// Same rationale as for spans: self-contained, greppable lines that stay short regardless of batch size.
fn resource_metrics_to_ndjson(resource_metrics: &ResourceMetrics) -> Result<String, serde_json::Error> {

    let resource = serde_json::to_value(&resource_metrics.resource)?;

    let mut lines = Vec::new();
    for scope_metrics in &resource_metrics.scope_metrics {

        let scope = serde_json::to_value(&scope_metrics.scope)?;

        for metric in &scope_metrics.metrics {
            let metric = serde_json::to_value(metric)?;
            lines.push(serde_json::json!({ "resource": resource, "scope": scope, "metric": metric }).to_string());
        }
    }

    Ok(lines.join("\n"))
}

#[cfg(test)]
mod tests {

    use super::*;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ScopeLogs};
    use opentelemetry_proto::tonic::metrics::v1::{Metric, ScopeMetrics};
    use opentelemetry_proto::tonic::trace::v1::{ScopeSpans, Span};
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::ptr;
    use std::time::Instant;

    const OK: i32 = OtelTapStatus::Ok as i32;
    const PORT_TAKEN: i32 = OtelTapStatus::PortTaken as i32;
    const INVALID_HANDLE: i32 = OtelTapStatus::InvalidHandle as i32;
    const INVALID_ARGUMENT: i32 = OtelTapStatus::InvalidArgument as i32;

    const TIMEOUT: Duration = Duration::from_secs(5);

    // Signature shared by oteltap_poll_trace, oteltap_poll_log and oteltap_poll_metric.
    type PollFn = extern "C" fn(u64, u64, *mut *mut u8, *mut usize) -> i32;

    // Starts a receiver on the given port without re-emission, asserting success and returning its handle.
    fn start(port: u16, flags: u32) -> u64 {

        let mut handle = 0;
        let status = oteltap_start_receiving_http_protobuf(port, flags, ptr::null(), ptr::null(), ptr::null(), &mut handle);
        assert_eq!(status, OK);

        handle
    }

    // Polls like a foreign caller would: copies the Rust-owned buffer right away, since it's only valid until the next poll or stop.
    // Returns the status and the copied bytes, or None if no data was available.
    fn poll(poll_fn: PollFn, handle: u64, timeout_ms: u64) -> (i32, Option<Vec<u8>>) {

        let mut buf = ptr::null_mut();
        let mut len = 0;
        let status = poll_fn(handle, timeout_ms, &mut buf, &mut len);

        let data = if buf.is_null() {
            None
        } else {
            Some(unsafe { std::slice::from_raw_parts(buf, len) }.to_vec())
        };

        (status, data)
    }

    // POSTs a protobuf body to the receiver over raw HTTP/1.1 and returns the full response.
    fn post(port: u16, path: &str, body: &[u8]) -> String {

        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        let mut stream = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();

        write!(
            stream,
            "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len(),
        )
        .unwrap();
        stream.write_all(body).unwrap();

        // Connection: close makes EOF mark the end of the response.
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();

        response
    }

    #[test]
    fn start_rejects_invalid_arguments() {

        // A null out_handle leaves nowhere to return the handle.
        let status = oteltap_start_receiving_http_protobuf(4318, 0, ptr::null(), ptr::null(), ptr::null(), ptr::null_mut());
        assert_eq!(status, INVALID_ARGUMENT);

        // Re-emission endpoints must be valid UTF-8. This fails before any port is bound.
        let invalid_utf8 = b"\xff\0";
        let mut handle = 0;
        let status = oteltap_start_receiving_http_protobuf(
            4318,
            0,
            ptr::null(),
            invalid_utf8.as_ptr() as *const c_char,
            ptr::null(),
            &mut handle,
        );
        assert_eq!(status, INVALID_ARGUMENT);
        assert_eq!(handle, 0, "out_handle must not be written on failure");
    }

    #[test]
    fn start_fails_when_port_is_taken() {

        // Take the port first, so that the receiver can't bind to it.
        let port = 4321;
        let _occupied = TcpListener::bind(("127.0.0.1", port)).unwrap();

        let mut handle = 0;
        let status = oteltap_start_receiving_http_protobuf(port, 0, ptr::null(), ptr::null(), ptr::null(), &mut handle);
        assert_eq!(status, PORT_TAKEN);
    }

    #[test]
    fn polls_received_telemetry_and_rejects_stopped_handle() {

        let port = 4322;
        let handle = start(port, 0);

        // Nothing has been received yet, so a poll returns Ok with no data instead of an error.
        assert_eq!(poll(oteltap_poll_trace, handle, 0), (OK, None));

        // Null output pointers are rejected even for a valid handle.
        let mut len = 0;
        assert_eq!(oteltap_poll_trace(handle, 0, ptr::null_mut(), &mut len), INVALID_ARGUMENT);
        let mut buf = ptr::null_mut();
        assert_eq!(oteltap_poll_trace(handle, 0, &mut buf, ptr::null_mut()), INVALID_ARGUMENT);

        let resource_spans = ResourceSpans {
            scope_spans: vec![ScopeSpans { spans: vec![Span { name: "test span".into(), ..Default::default() }], ..Default::default() }],
            schema_url: "test schema".into(),
            ..Default::default()
        };
        let resource_logs = ResourceLogs {
            scope_logs: vec![ScopeLogs { log_records: vec![LogRecord { severity_text: "INFO".into(), ..Default::default() }], ..Default::default() }],
            schema_url: "test schema".into(),
            ..Default::default()
        };
        let resource_metrics = ResourceMetrics {
            scope_metrics: vec![ScopeMetrics { metrics: vec![Metric { name: "test metric".into(), ..Default::default() }], ..Default::default() }],
            schema_url: "test schema".into(),
            ..Default::default()
        };

        // Send one record per signal, nested in resource and scope as OTLP requires.
        let traces = ExportTraceServiceRequest {
            resource_spans: vec![resource_spans.clone()],
        };
        let logs = ExportLogsServiceRequest {
            resource_logs: vec![resource_logs.clone()],
        };
        let metrics = ExportMetricsServiceRequest {
            resource_metrics: vec![resource_metrics.clone()],
        };

        assert!(post(port, "/v1/traces", &traces.encode_to_vec()).starts_with("HTTP/1.1 200 "));
        assert!(post(port, "/v1/logs", &logs.encode_to_vec()).starts_with("HTTP/1.1 200 "));
        assert!(post(port, "/v1/metrics", &metrics.encode_to_vec()).starts_with("HTTP/1.1 200 "));

        // Each signal comes back as a whole ResourceSpans/ResourceLogs/ResourceMetrics, with its resource and scopes included.
        let timeout_ms = TIMEOUT.as_millis() as u64;

        let (status, data) = poll(oteltap_poll_trace, handle, timeout_ms);
        assert_eq!(status, OK);
        assert_eq!(ResourceSpans::decode(data.unwrap().as_slice()).unwrap(), resource_spans);

        let (status, data) = poll(oteltap_poll_log, handle, timeout_ms);
        assert_eq!(status, OK);
        assert_eq!(ResourceLogs::decode(data.unwrap().as_slice()).unwrap(), resource_logs);

        let (status, data) = poll(oteltap_poll_metric, handle, timeout_ms);
        assert_eq!(status, OK);
        assert_eq!(ResourceMetrics::decode(data.unwrap().as_slice()).unwrap(), resource_metrics);

        // Once stopped, the handle is gone: stopping or polling it again reports InvalidHandle.
        assert_eq!(oteltap_stop_receiving(handle), OK);
        assert_eq!(oteltap_stop_receiving(handle), INVALID_HANDLE);
        assert_eq!(poll(oteltap_poll_trace, handle, 0), (INVALID_HANDLE, None));
        assert_eq!(poll(oteltap_poll_log, handle, 0), (INVALID_HANDLE, None));
        assert_eq!(poll(oteltap_poll_metric, handle, 0), (INVALID_HANDLE, None));
    }

    #[test]
    fn get_port_returns_os_assigned_port() {

        // Port 0 lets the OS choose a free port, which get_port then reports.
        let handle = start(0, 0);

        let mut port = 0;
        assert_eq!(oteltap_get_port(handle, &mut port), OK);
        assert_ne!(port, 0);

        // The reported port is the one actually listened on: an empty trace request to it succeeds.
        let body = ExportTraceServiceRequest::default().encode_to_vec();
        assert!(post(port, "/v1/traces", &body).starts_with("HTTP/1.1 200 "));

        // A null out_port is rejected, and the port is no longer available once the handle is stopped.
        assert_eq!(oteltap_get_port(handle, ptr::null_mut()), INVALID_ARGUMENT);
        assert_eq!(oteltap_stop_receiving(handle), OK);
        assert_eq!(oteltap_get_port(handle, &mut port), INVALID_HANDLE);
    }

    #[test]
    fn stop_wakes_pending_poll_and_joins_printer_threads() {

        // Printer flags make stop also join the NDJSON printer threads.
        let flags = OTELTAP_PRINT_TRACES_AS_NDJSON | OTELTAP_PRINT_LOGS_AS_NDJSON | OTELTAP_PRINT_METRICS_AS_NDJSON;
        let handle = start(4323, flags);

        // Block a poll on the empty log channel with a timeout far longer than the test should take.
        let pending_poll = std::thread::spawn(move || poll(oteltap_poll_log, handle, 60_000));

        // Give the poll time to find its entry and start waiting before stopping.
        std::thread::sleep(Duration::from_millis(500));

        // Stopping disconnects the channel, which wakes the poll instead of waiting out its timeout.
        let started = Instant::now();
        assert_eq!(oteltap_stop_receiving(handle), OK);
        assert_eq!(pending_poll.join().unwrap(), (OK, None));
        assert!(started.elapsed() < TIMEOUT, "stop waited for the pending poll's timeout");
    }
}
