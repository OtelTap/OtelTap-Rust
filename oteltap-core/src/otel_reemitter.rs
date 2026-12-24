
use std::time::Duration;
use hyper::body::Bytes;
use reqwest::{Client, Url};

// Forwards OTLP data to another endpoint, e.g., a collector or backend.
pub(crate) struct OtelReemitter {
    client: Client,
    endpoint: Url,
}

impl OtelReemitter {

    pub(crate) fn new(endpoint: &str) -> std::io::Result<Self> {

        let endpoint = Url::parse(endpoint)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;

        let client = Client::builder()
            .timeout(Duration::from_secs(10)) // TODO: Make this configurable
            .build()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;

        Ok(Self { client, endpoint })
    }

    // Re-emits the given OTLP data to the configured endpoint.
    pub(crate) async fn reemit(&self, data: Bytes) -> Result<(), reqwest::Error> {

        self.client
            .post(self.endpoint.clone())
            .header("Content-Type", "application/x-protobuf")
            .body(data)
            .send()
            .await?
            .error_for_status()?;

        Ok(())
    }   
}

#[cfg(test)]
mod tests {

    use super::OtelReemitter;
    use http_body_util::{BodyExt, Empty};
    use hyper::body::{Bytes, Incoming};
    use hyper::header::CONTENT_TYPE;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Method, Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::io::ErrorKind;
    use std::sync::mpsc;
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    // Answer one request on loopback and capture it for assertions without a real collector.
    async fn reemit_to_collector(
        data: Bytes,
        status: StatusCode,
    ) -> (Result<(), reqwest::Error>, Request<Bytes>) {

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1/traces?tenant=test", listener.local_addr().unwrap());
        let reemitter = OtelReemitter::new(&endpoint).unwrap();
        let (request_tx, request_rx) = mpsc::channel();

        let serve = async {

            let (stream, _) = listener.accept().await.unwrap();
            http1::Builder::new()
                .keep_alive(false)
                .serve_connection(
                    TokioIo::new(stream),
                    service_fn(|request: Request<Incoming>| async {
                        let (parts, body) = request.into_parts();
                        let body = body.collect().await?.to_bytes();
                        request_tx.send(Request::from_parts(parts, body)).unwrap();

                        let mut response = Response::new(Empty::<Bytes>::new());
                        *response.status_mut() = status;
                        Ok::<_, hyper::Error>(response)
                    }),
                )
                .await
                .unwrap();
        };

        let (result, ()) = timeout(Duration::from_secs(5), async {
            tokio::join!(reemitter.reemit(data), serve)
        })
        .await
        .expect("loopback collector request timed out");

        (result, request_rx.try_recv().expect("no request received"))
    }

    #[test]
    fn rejects_invalid_endpoint() {

        let error = OtelReemitter::new("not a URL")
            .err()
            .expect("invalid endpoint was accepted");

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn posts_protobuf_bytes_to_configured_endpoint() {

        let payload = Bytes::from_static(b"\x0a\x03\x00\x80\xff");
        let (result, request) = reemit_to_collector(payload.clone(), StatusCode::OK).await;

        result.unwrap();

        assert_eq!(request.method(), Method::POST);
        assert_eq!(request.uri().path_and_query().unwrap().as_str(), "/v1/traces?tenant=test");
        assert_eq!(request.headers()[CONTENT_TYPE], "application/x-protobuf");
        assert_eq!(request.body(), &payload);
    }

    #[tokio::test]
    async fn returns_errors_for_unsuccessful_collector_statuses() {
        
        for status in [StatusCode::BAD_REQUEST, StatusCode::SERVICE_UNAVAILABLE] {
            let (result, _) = reemit_to_collector(Bytes::new(), status).await;

            assert_eq!(result.expect_err("collector error was ignored").status(), Some(status));
        }
    }
}