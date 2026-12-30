//! Command-line interface for OtelTap.
//!
//! Starts OtelTapHttpProtobufReceiver on a given port, printing all received telemetry (traces, logs, metrics)
//! as NDJSON into stdout. Optionally awaits a specific span, log record, or metric (matched by a regex
//! against its name/body), exiting with code 0 as soon as a match is found.

use std::process::ExitCode;

use clap::Parser;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use oteltap::{OtelTapHttpProtobufReceiver, OtelTapHttpProtobufReceiverSettings};
use regex::Regex;
use tokio::task::JoinSet;

// Default OTLP HTTP/protobuf port, per the OpenTelemetry spec
const DEFAULT_OTLP_HTTP_PORT: u16 = 4318;

/// Starts an OTLP/HTTP (protobuf) receiver, printing all received telemetry (traces, logs, metrics) as NDJSON into stdout.
/// Optionally awaits a specific span, log record, or metric, exiting with code 0 as soon as a match is found.
#[derive(Parser)]
#[command(version)]
struct Args {

    /// HTTP port to listen on, or 0 for a free port
    #[arg(long, default_value_t = DEFAULT_OTLP_HTTP_PORT)]
    port: u16,

    /// Listen on all IPv4 interfaces (0.0.0.0) instead of only on loopback (127.0.0.1)
    #[arg(long)]
    listen_on_all_interfaces: bool,

    /// Exit 0 once a span whose name matches this regex is received
    #[arg(long, value_name = "REGEX")]
    await_span: Option<Regex>,

    /// Exit 0 once a log record whose body matches this regex is received
    #[arg(long, value_name = "REGEX")]
    await_log: Option<Regex>,

    /// Exit 0 once a metric whose name matches this regex is received
    #[arg(long, value_name = "REGEX")]
    await_metric: Option<Regex>,
}

#[tokio::main]
async fn main() -> ExitCode {

    let args = Args::parse();

    let settings = OtelTapHttpProtobufReceiverSettings {
        http_port: args.port,
        listen_on_all_interfaces: args.listen_on_all_interfaces,
        print_traces_as_ndjson: true,
        print_logs_as_ndjson: true,
        print_metrics_as_ndjson: true,
        ..Default::default()
    };

    let receiver = match OtelTapHttpProtobufReceiver::start(&settings).await {
        Ok(receiver) => receiver,
        Err(e) => {
            eprintln!("Failed to start receiving on port {}: {e}", args.port);
            return ExitCode::FAILURE;
        }
    };

    println!("Listening for OTLP/HTTP telemetry on port {}", receiver.http_port());

    // Each awaiter resolves to the matched item, serialized as pretty JSON (or None, if the receiver was dropped)
    let mut awaiters = JoinSet::new();

    if let Some(regex) = args.await_span {
        println!("Awaiting a span whose name matches '{regex}'...");
        let span = receiver.await_trace(move |span, _resource, _scope| regex.is_match(&span.name));
        awaiters.spawn(async move { span.await.map(|span| serde_json::to_string_pretty(&span)) });
    }
    if let Some(regex) = args.await_log {
        println!("Awaiting a log record whose body matches '{regex}'...");
        let log = receiver.await_log(move |log, _resource, _scope| regex.is_match(log_body(log)));
        awaiters.spawn(async move { log.await.map(|log| serde_json::to_string_pretty(&log)) });
    }
    if let Some(regex) = args.await_metric {
        println!("Awaiting a metric whose name matches '{regex}'...");
        let metric = receiver.await_metric(move |metric, _resource, _scope| regex.is_match(&metric.name));
        awaiters.spawn(async move { metric.await.map(|metric| serde_json::to_string_pretty(&metric)) });
    }

    if awaiters.is_empty() {
        // Nothing to await: just keep receiving (and printing) telemetry until interrupted (Ctrl+C)
        let _ = tokio::signal::ctrl_c().await;
        return ExitCode::SUCCESS;
    }

    // Exit as soon as any one of the requested spans/logs/metrics is matched (or on Ctrl+C)
    let matched = tokio::select! {
        result = awaiters.join_next() => result,
        _ = tokio::signal::ctrl_c() => return ExitCode::SUCCESS,
    };

    // Stopping first, so that the match is the last output
    drop(receiver);

    match matched {
        Some(Ok(Some(Ok(json)))) => {
            println!("Received a match:");
            println!("{json}");
        }
        Some(Ok(Some(Err(e)))) => eprintln!("Failed to serialize the match to JSON: {e}"),
        _ => {}
    }

    ExitCode::SUCCESS
}

// A log record's body as a string ("" if it isn't one), to match against
fn log_body(log: &opentelemetry_proto::tonic::logs::v1::LogRecord) -> &str {

    match log.body.as_ref().and_then(|body| body.value.as_ref()) {
        Some(Value::StringValue(body)) => body,
        _ => "",
    }
}
