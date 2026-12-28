use opentelemetry_proto::tonic::logs::v1::ResourceLogs;
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
use opentelemetry_proto::tonic::metrics::v1::ResourceMetrics;

// Flattens a ResourceSpans into one NDJSON line per span: {"resource":...,"scope":...,"span":...}.
// Each line is self-contained, so it can be grepped/counted line by line, and lines stay short regardless of batch size.
pub fn resource_spans_to_ndjson(resource_spans: &ResourceSpans) -> Result<String, serde_json::Error> {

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
pub fn resource_logs_to_ndjson(resource_logs: &ResourceLogs) -> Result<String, serde_json::Error> {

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
pub fn resource_metrics_to_ndjson(resource_metrics: &ResourceMetrics) -> Result<String, serde_json::Error> {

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
