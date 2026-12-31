# OtelTap

**OtelTap** is an embeddable OTLP (OpenTelemetry Protocol) receiver for **end-to-end / integration tests**. Start it inside your test, point the system under test at it, and **await and assert on real telemetry** (traces, logs, metrics) — instead of guessing timing or mocking the OTel SDK.

[![Rust](https://github.com/OtelTap/OtelTap-Rust/actions/workflows/rust.yml/badge.svg)](https://github.com/OtelTap/OtelTap-Rust/actions/workflows/rust.yml)
[![Crates.io version](https://img.shields.io/crates/v/oteltap.svg)](https://crates.io/crates/oteltap)

## Quick start

Add the [`oteltap`](https://crates.io/crates/oteltap) crate and Tokio to your dev-dependencies:

```toml
[dev-dependencies]
oteltap = "2"
tokio = { version = "1", features = ["macros", "rt", "time"] }
```

Then, in a test:

```rust
use oteltap::{OtelTapHttpProtobufReceiver, OtelTapHttpProtobufReceiverSettings};
use std::time::Duration;

#[tokio::test]
async fn checkout_emits_a_span() {

    let receiver = OtelTapHttpProtobufReceiver::start(&OtelTapHttpProtobufReceiverSettings {
        print_traces_as_ndjson: true,
        ..Default::default() // http_port 0 lets the OS choose a free port, see receiver.http_port()
    }).await.unwrap();

    // Register before triggering the system under test. Only telemetry received afterwards is matched.
    let span = receiver.await_trace(|span, _resource, _scope| span.name == "checkout");

    // ... point the system under test at http://localhost:{receiver.http_port()} and exercise it ...

    let span = tokio::time::timeout(Duration::from_secs(10), span).await
        .expect("timed out")
        .expect("receiver stopped");

    assert_eq!(span.status.unwrap().code, 1); // STATUS_CODE_OK
}
```

## Features

- **Receives** OTLP/HTTP (protobuf) traces, logs, and metrics on a local port.
- **Awaits** specific items: `await_trace()` / `await_log()` / `await_metric()` resolve to the first matching `Span` / `LogRecord` / `Metric`. Predicates also get the item's resource and instrumentation scope. Each item completes at most one awaiter, the earliest registered matching one.
- **Streams** everything: `stream_traces()` / `stream_logs()` / `stream_metrics()` return `Stream`s of `ResourceSpans` / `ResourceLogs` / `ResourceMetrics`, as received.
- **Prints incoming telemetry to the console as NDJSON**, one compact JSON object per span / log record / metric, together with its resource and instrumentation scope — handy for humans, CI logs, and AI coding agents tailing test output.
- **Re-emits** everything it receives to another OTLP/HTTP(S) endpoint, together with the original request headers (e.g. auth), so your usual pipelines/visualizers keep working unmodified while the tap is attached.

Dropping the receiver stops it, ends all streams, and resolves pending awaiters with `None`. The `opentelemetry-proto` types are re-exported as `oteltap::opentelemetry_proto`.

### Settings

`OtelTapHttpProtobufReceiverSettings` (all fields default to off / empty):

| Field | Meaning |
|---|---|
| `http_port` | Port to listen on, or `0` to let the OS choose a free one (see `receiver.http_port()`). |
| `listen_on_all_interfaces` | Listen on `0.0.0.0` instead of `127.0.0.1`. |
| `print_traces_as_ndjson` / `print_logs_as_ndjson` / `print_metrics_as_ndjson` | Print received items to standard output as NDJSON: `{"resource":...,"scope":...,"span":...}` (or `"log"` / `"metric"`). |
| `reemit_traces_to_url` / `reemit_logs_to_url` / `reemit_metrics_to_url` | Re-emit received data to this URL, e.g. `http://localhost:4318/v1/traces`. |

> **Note:** only the **OTLP/HTTP protobuf** transport is supported (`Content-Type: application/x-protobuf`) — this is the recommended encoding for OTLP over HTTP (the OTLP spec treats HTTP/JSON as debug-only). OTLP/gRPC is not implemented. Request bodies may be uncompressed or gzip-compressed (`Content-Encoding: gzip`); other encodings are rejected with `415 Unsupported Media Type`.

## Command-line interface

For quick manual checks (or shell scripts/CI steps) that don't need the Rust API, the `oteltap` crate also builds an `oteltap` binary (`cargo install oteltap`, or `cargo run -p oteltap --` from this repo):

```sh
# Listen on the default OTLP/HTTP port (4318), printing all telemetry as NDJSON until Ctrl+C:
oteltap

# Listen on a specific port, and exit 0 as soon as a matching span/log/metric is seen:
oteltap --port 4318 --await-span "(checkout|payment)"
oteltap --await-log "user .* logged in"
oteltap --await-metric "request_count"

# Ask the OS for a free port and print the actual listening port:
oteltap --port 0

# Listen on all IPv4 interfaces instead of only on loopback:
oteltap --listen-on-all-interfaces
```

`--await-span`/`--await-log`/`--await-metric` each take a regex, matched against the span name, the log record body, or the metric name. If several are given, the CLI exits as soon as *any one* of them matches, and prints the match as JSON. With none given, it runs until manually interrupted. If the receiver fails to start (e.g. the port is taken), it exits with code 1.

## Built for agentic AI development

OtelTap is designed with **AI coding agents ("copilots") as first-class users**, not just an afterthought. Telemetry is one of the richest sources of ground truth about what a system actually did — far more reliable than logs alone or guessing from source code — and OtelTap is built so an agent can close the loop on its own, without a human relaying data back and forth:

1. **Run** an integration/e2e test (or the CLI) that exercises the system under test.
2. **See telemetry instantly** in the console as NDJSON, right in the same tool-call output the agent already reads — no separate viewer, no polling a dashboard, no screenshots.
3. **Infer** what actually happened — which spans fired, what attributes/status/errors show up, what got logged, what metrics moved — directly from that structured output.
4. **Apply code changes** based on that evidence, immediately, and re-run to verify — all within the same agentic loop, with re-emission ensuring humans watching the normal observability stack still see the exact same picture.

## Other languages

Wrappers for other languages (.NET, Python, etc.) live in separate repos. They are built on top of the C FFI exposed by the `oteltap-core` crate — see [FFI reference](#ffi-reference) below if you are writing one.

## Building

- [Rust toolchain](https://rustup.rs/) — **Rust 1.88 or newer** is required, as some dependencies need it (`rustup update` if unsure).

This repo is a Cargo workspace. From its root:

```sh
cargo build --release
cargo test --workspace
```

## Project layout

```
Cargo.toml                 # Workspace root
oteltap/                   # Idiomatic Rust receiver (the primary API)
├── src/
│   ├── lib.rs             # Crate root
│   ├── main.rs            # `oteltap` CLI
│   ├── otel_tap_http_protobuf_receiver.rs           # Streams and awaiters on top of OtelReceiver
│   ├── otel_tap_http_protobuf_receiver_settings.rs  # Receiver settings
│   └── resource_telemetry_dispatcher.rs  # Fans received telemetry out to streams and awaiters
└── Cargo.toml
oteltap-core/              # Core engine and C FFI for other-language wrappers
├── include/
│   └── oteltap_status.h   # FFI status codes for C callers
├── src/
│   ├── lib.rs             # Crate root, re-exports OtelReceiver
│   ├── otel_receiver.rs   # Embedded hyper/tokio OTLP/HTTP server
│   ├── otel_reemitter.rs  # Forwards received OTLP payloads to another endpoint
│   ├── resource_telemetry.rs  # ResourceTelemetry trait: per-item iteration and NDJSON output
│   ├── ffi_functions.rs   # extern "C" FFI surface (start/stop/poll)
│   ├── ffi_functions_flags.rs  # FFI flag constants
│   └── otel_tap_status.rs # FFI status codes
└── Cargo.toml
```

## FFI reference

`oteltap-core` builds as both an `rlib` and a `cdylib` (`oteltap_core.dll` / `liboteltap_core.so` / `liboteltap_core.dylib` under `target/release/`), which other-language wrappers load to call the `oteltap_*` functions below. Most users should use one of those wrappers (or the `oteltap` crate) instead.

Each receiver is identified by an opaque `u64` handle, so one process can host multiple independent taps. Received items are fanned out into channels polled via FFI, to a background NDJSON printer thread, and (optionally) to re-emission endpoints.

All exported functions use the C ABI (`extern "C"`, `#[no_mangle]`) and return an `i32` status code (`0` = success, negative = error).

| Function | Purpose |
|---|---|
| `oteltap_start_receiving_http_protobuf(port, flags, reemit_traces_to, reemit_logs_to, reemit_metrics_to, out_handle)` | Starts a receiver on `port`. `flags` is a bitmask (see below) controlling console printing. Re-emit arguments are optional (nullable) C strings — a URL per signal type, or `NULL` to skip re-emission for that signal. Writes the new handle to `out_handle`. |
| `oteltap_stop_receiving(handle)` | Stops the receiver for `handle`, closes the listening socket, and waits for any in-flight printing to finish. |
| `oteltap_get_port(handle, out_port)` | Writes the port the receiver for `handle` actually listens on to `out_port` (a `uint16_t`). Useful when started with `port` = `0`, letting the OS pick a free port. |
| `oteltap_poll_trace(handle, timeout_ms, out_buf, out_len)` | Blocks up to `timeout_ms` for the next received `ResourceSpans` (spans grouped with their resource and instrumentation scopes), returned as a protobuf-encoded buffer (`out_buf`/`out_len`). |
| `oteltap_poll_log(handle, timeout_ms, out_buf, out_len)` | Same as above, for `ResourceLogs` (log records grouped with their resource and instrumentation scopes). |
| `oteltap_poll_metric(handle, timeout_ms, out_buf, out_len)` | Same as above, for `ResourceMetrics` (metrics grouped with their resource and instrumentation scopes). |

Polled data is returned as raw OTLP protobuf bytes (the same wire format `opentelemetry-proto` defines), so any caller with standard OTLP protobuf bindings for their language can decode it directly.

### Status codes

The named codes are defined by Rust's `OtelTapStatus` and published for FFI callers in [the C status header](oteltap-core/include/oteltap_status.h). Bindings should read the return value as a signed 32-bit integer and handle unknown values.

| Constant | Value | Meaning |
|---|---:|---|
| `OTELTAP_OK` | `0` | Success. For polling, a null buffer and zero length mean no record was returned. |
| `OTELTAP_START_FAILED` | `-1` | The receiver could not be started. |
| `OTELTAP_INVALID_HANDLE` | `-2` | No receiver exists for the supplied handle. |
| `OTELTAP_INVALID_ARGUMENT` | `-3` | A required output pointer was null or a supplied string was not valid UTF-8. |
| `OTELTAP_PORT_TAKEN` | `-4` | The receiver could not be started because the port is already in use. |

### Flags

`flags` is a bitmask passed to `oteltap_start_receiving_http_protobuf`, controlling which signal types get printed to the console as NDJSON, as well as other receiver behavior. Combine values with bitwise OR; pass `0` for the default behavior (no console printing, listen on `127.0.0.1` only).

| Constant | Value | Effect |
|---|---|---|
| `OTELTAP_PRINT_TRACES_AS_NDJSON` | `1 << 0` | Print each received span as one NDJSON line, together with its resource and instrumentation scope: `{"resource":...,"scope":...,"span":...}`. |
| `OTELTAP_PRINT_LOGS_AS_NDJSON` | `1 << 1` | Print each received log record as one NDJSON line, together with its resource and instrumentation scope: `{"resource":...,"scope":...,"log":...}`. |
| `OTELTAP_PRINT_METRICS_AS_NDJSON` | `1 << 2` | Print each received metric as one NDJSON line, together with its resource and instrumentation scope: `{"resource":...,"scope":...,"metric":...}`. |
| `OTELTAP_LISTEN_ON_ALL_INTERFACES` | `1 << 8` | Bind the receiver to `0.0.0.0:<port>` (all network interfaces) instead of the default `127.0.0.1:<port>`. |

These constants are defined in `oteltap-core/src/ffi_functions_flags.rs` and are reserved as a growing, extensible bitset — future flags (e.g. printing traces as human-readable Gantt charts) can be added as new bits without breaking existing callers or changing the function signature.

### Using `oteltap-core` from Rust

Lower-level than the `oteltap` crate: `OtelReceiver::start()` runs the receiver on its own Tokio runtime and must be called outside of one, while `OtelReceiver::start_async()` runs it on the caller's Tokio runtime. Received data is delivered via `std::sync::mpsc` channels. Dropping the receiver stops it and disconnects its channels. The `ResourceTelemetry` trait, implemented for `ResourceSpans`, `ResourceLogs` and `ResourceMetrics`, iterates over individual items and produces (`to_ndjson()`) the same per-record NDJSON lines the console printing uses.

## Status

This is an early-stage project; the API, FFI surface and error codes may still change.

## Contributing

Is very much welcomed.