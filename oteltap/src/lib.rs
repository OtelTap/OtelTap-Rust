
mod otel_tap_http_protobuf_receiver;
mod otel_tap_http_protobuf_receiver_settings;
mod resource_telemetry_dispatcher;

pub use otel_tap_http_protobuf_receiver::OtelTapHttpProtobufReceiver;
pub use otel_tap_http_protobuf_receiver_settings::OtelTapHttpProtobufReceiverSettings;

// Re-exported, so that callers use exactly the same OTLP types the receiver produces
pub use opentelemetry_proto;
