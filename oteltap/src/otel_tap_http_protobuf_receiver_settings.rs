
/// Settings for [`OtelTapHttpProtobufReceiver`](crate::OtelTapHttpProtobufReceiver).
#[derive(Clone, Debug, Default)]
pub struct OtelTapHttpProtobufReceiverSettings {

    /// HTTP port number to listen on, or 0 (default) to let the OS choose a free port.
    pub http_port: u16,

    /// Should the receiver listen on all network interfaces. When false (default), listens only on loopback interface (127.0.0.1).
    pub listen_on_all_interfaces: bool,

    /// Should traces be printed into standard output (as NDJSON)
    pub print_traces_as_ndjson: bool,

    /// Should logs be printed into standard output (as NDJSON)
    pub print_logs_as_ndjson: bool,

    /// Should metrics be printed into standard output (as NDJSON)
    pub print_metrics_as_ndjson: bool,

    /// URL to re-emit traces to, e.g. http://localhost:4318/v1/traces
    pub reemit_traces_to_url: Option<String>,

    /// URL to re-emit logs to, e.g. http://localhost:4318/v1/logs
    pub reemit_logs_to_url: Option<String>,

    /// URL to re-emit metrics to, e.g. http://localhost:4318/v1/metrics
    pub reemit_metrics_to_url: Option<String>,
}
