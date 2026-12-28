use opentelemetry_proto::tonic::common::v1::InstrumentationScope;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs};
use opentelemetry_proto::tonic::metrics::v1::{Metric, ResourceMetrics};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, Span};

// What ResourceSpans, ResourceLogs and ResourceMetrics have in common
pub trait ResourceTelemetry: Clone + Send + 'static {

    // Span, LogRecord or Metric
    type Item: Clone + Send + 'static;

    // Calls f for each item, along with its resource and instrumentation scope (None if not provided by the sender)
    fn for_each_item(&self, f: impl FnMut(&Self::Item, Option<&Resource>, Option<&InstrumentationScope>));

    // Flattens into one NDJSON line per item: {"resource":...,"scope":...,"span|log|metric":...}.
    // Each line is self-contained, so it can be grepped/counted line by line, and lines stay short regardless of batch size.
    fn to_ndjson(&self) -> Result<String, serde_json::Error>;

    // Prints one NDJSON line per item into standard output
    fn print_as_ndjson(&self) {
        match self.to_ndjson() {
            Ok(lines) if lines.is_empty() => {}, // Nothing to print (e.g. a ResourceSpans without spans)
            Ok(lines) => println!("{lines}"),
            Err(e) => eprintln!("Failed to serialize telemetry to JSON: {e}"),
        }
    }
}

impl ResourceTelemetry for ResourceSpans {

    type Item = Span;

    fn for_each_item(&self, mut f: impl FnMut(&Span, Option<&Resource>, Option<&InstrumentationScope>)) {

        for spans in &self.scope_spans {
            for span in &spans.spans {
                f(span, self.resource.as_ref(), spans.scope.as_ref());
            }
        }
    }

    fn to_ndjson(&self) -> Result<String, serde_json::Error> {

        let resource = serde_json::to_value(&self.resource)?;

        let mut lines = Vec::new();
        for spans in &self.scope_spans {

            let scope = serde_json::to_value(&spans.scope)?;

            for span in &spans.spans {
                let span = serde_json::to_value(span)?;
                lines.push(serde_json::json!({ "resource": resource, "scope": scope, "span": span }).to_string());
            }
        }

        Ok(lines.join("\n"))
    }
}

impl ResourceTelemetry for ResourceLogs {

    type Item = LogRecord;

    fn for_each_item(&self, mut f: impl FnMut(&LogRecord, Option<&Resource>, Option<&InstrumentationScope>)) {

        for logs in &self.scope_logs {
            for log in &logs.log_records {
                f(log, self.resource.as_ref(), logs.scope.as_ref());
            }
        }
    }

    fn to_ndjson(&self) -> Result<String, serde_json::Error> {

        let resource = serde_json::to_value(&self.resource)?;

        let mut lines = Vec::new();
        for logs in &self.scope_logs {

            let scope = serde_json::to_value(&logs.scope)?;

            for log in &logs.log_records {
                let log = serde_json::to_value(log)?;
                lines.push(serde_json::json!({ "resource": resource, "scope": scope, "log": log }).to_string());
            }
        }

        Ok(lines.join("\n"))
    }
}

impl ResourceTelemetry for ResourceMetrics {

    type Item = Metric;

    fn for_each_item(&self, mut f: impl FnMut(&Metric, Option<&Resource>, Option<&InstrumentationScope>)) {

        for metrics in &self.scope_metrics {
            for metric in &metrics.metrics {
                f(metric, self.resource.as_ref(), metrics.scope.as_ref());
            }
        }
    }

    fn to_ndjson(&self) -> Result<String, serde_json::Error> {

        let resource = serde_json::to_value(&self.resource)?;

        let mut lines = Vec::new();
        for metrics in &self.scope_metrics {

            let scope = serde_json::to_value(&metrics.scope)?;

            for metric in &metrics.metrics {
                let metric = serde_json::to_value(metric)?;
                lines.push(serde_json::json!({ "resource": resource, "scope": scope, "metric": metric }).to_string());
            }
        }

        Ok(lines.join("\n"))
    }
}
