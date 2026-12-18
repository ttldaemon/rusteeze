use std::{convert::Infallible, error::Error, sync::Arc, time::Duration};

use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Uri, Version, body::Incoming, header,
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use tokio::time::{sleep, timeout};

use crate::{backend::Backend, config::ProxyConfig, load_balancer::LoadBalancer};

type ProxyClient = Client<HttpConnector, Full<Bytes>>; // Incoming is a streaming body, once consumed cant be reused for retries
pub type BoxError = Box<dyn Error + Send + Sync>;
type ProxyBody = UnsyncBoxBody<Bytes, BoxError>;

struct ReplayableRequest {
    method: Method,
    uri: Uri,
    version: Version,
    headers: HeaderMap,
    body: Bytes,
}

enum BufferError {
    TooLarge,
    ReadFailed,
}

pub fn proxy_client() -> ProxyClient {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

fn full_body(text: String) -> ProxyBody {
    Full::new(Bytes::from(text))
        .map_err(|never: Infallible| match never {})
        .boxed_unsync()
}

async fn buffer_request(
    req: Request<Incoming>,
    max_size: usize,
) -> Result<ReplayableRequest, BufferError> {
    let (parts, mut incoming_body) = req.into_parts();

    let mut body_bytes = Vec::new();

    while let Some(frame_res) = incoming_body.frame().await {
        let frame = frame_res.map_err(|_| BufferError::ReadFailed)?;

        if let Ok(chunk) = frame.into_data() {
            // check limit before appending the chunk
            if body_bytes.len().saturating_add(chunk.len()) > max_size {
                return Err(BufferError::TooLarge);
            }

            body_bytes.extend_from_slice(&chunk);
        }
    }

    Ok(ReplayableRequest {
        method: parts.method,
        uri: parts.uri,
        version: parts.version,
        headers: parts.headers,
        body: Bytes::from(body_bytes),
    })
}

fn build_upstream_req(
    original_req: &ReplayableRequest,
    backend: &Backend,
) -> Result<Request<Full<Bytes>>, String> {
    let path_and_query = original_req
        .uri
        .path_and_query()
        .map(|value| value.as_str())
        .unwrap_or("/");

    let dest = format!("{}{}", backend.address, path_and_query);

    let dest_uri: Uri = dest
        .parse()
        .map_err(|error| format!("Invalid upstream URI: {}", error))?;

    let mut req = Request::new(Full::from(original_req.body.clone())); // bytes clone is cheap because rather than copying it just increments the reference count

    *req.method_mut() = original_req.method.clone();
    *req.uri_mut() = dest_uri.clone();
    *req.version_mut() = original_req.version;
    *req.headers_mut() = original_req.headers.clone();

    if let Some(authority) = dest_uri.authority() {
        let host_val = authority
            .as_str()
            .parse()
            .map_err(|error| format!("Invalid Host Header: {}", error))?;

        req.headers_mut().insert(header::HOST, host_val);
    }

    Ok(req)
}

fn is_retryable_method(method: &Method) -> bool {
    *method == Method::GET
        || *method == Method::HEAD
        || *method == Method::PUT
        || *method == Method::DELETE
        || *method == Method::OPTIONS
}

pub async fn proxy_request(
    request: Request<Incoming>,
    client: ProxyClient,
    load_balancer: Arc<LoadBalancer>,
    config: Arc<ProxyConfig>,
) -> Result<Response<ProxyBody>, Infallible> {
    let original = match buffer_request(request, config.max_request_body_bytes).await {
        Ok(request) => request,
        Err(BufferError::ReadFailed) => {
            let mut response = Response::new(full_body("Could not read request body".to_string()));

            *response.status_mut() = StatusCode::BAD_REQUEST;
            return Ok(response);
        }
        Err(BufferError::TooLarge) => {
            let mut response = Response::new(full_body("Request body too large".to_string()));

            *response.status_mut() = StatusCode::PAYLOAD_TOO_LARGE;
            return Ok(response);
        }
    };

    let max_attempts = if is_retryable_method(&original.method) {
        config.max_attempts
    } else {
        1
    };
    let upstream_timeout = Duration::from_millis(config.request_timeout_ms);

    let mut attempted_backends = Vec::new();

    let mut last_error_status = StatusCode::BAD_GATEWAY;
    let mut made_attempt = false;

    for attempt in 0..max_attempts {
        let backend_idx = match load_balancer.next_backend(&attempted_backends) {
            Some(idx) => idx,
            None => {
                if !made_attempt {
                    let mut res =
                        Response::new(full_body("No healthy backends available".to_string()));

                    *res.status_mut() = StatusCode::SERVICE_UNAVAILABLE;

                    return Ok(res);
                }
                break;
            }
        };

        attempted_backends.push(backend_idx);
        made_attempt = true;

        let backend = &load_balancer.backends[backend_idx];

        let backend_name = backend.name.clone();

        tracing::info!(
            attempt = attempt + 1,
            backend = %backend_name,
            "Selecting upstream backend"
        );

        let upstream_req = match build_upstream_req(&original, backend) {
            Ok(req) => req,
            Err(error) => {
                tracing::error!("[PROXY] Request construction failed: {}", error);

                let mut response = Response::new(full_body("Invalid upstream request".to_string()));

                *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;

                return Ok(response);
            }
        };

        // forward request to backend
        let result = timeout(upstream_timeout, client.request(upstream_req)).await;

        match result {
            Ok(Ok(upstream_res)) => {
                tracing::info!(
                    "[PROXY] {} returned {}",
                    backend_name,
                    upstream_res.status()
                );

                let (parts, body) = upstream_res.into_parts();

                let res = Response::from_parts(
                    parts,
                    body.map_err(|err| -> BoxError { Box::new(err) })
                        .boxed_unsync(),
                );

                return Ok(res);
            }

            Ok(Err(error)) => {
                tracing::error!(
                    backend = %backend_name,
                    error = %error,
                    "Upstream connection failed"
                );

                last_error_status = StatusCode::BAD_GATEWAY;

                load_balancer.mark_unhealthy(backend_idx);
            }

            // upstream timeout
            Err(_) => {
                tracing::warn!(
                    backend = %backend_name,
                    timeout_ms = config.request_timeout_ms,
                    "Upstream request timed out"
                );

                last_error_status = StatusCode::GATEWAY_TIMEOUT;

                load_balancer.mark_unhealthy(backend_idx);
            }
        };

        let another_backend_may_exist = attempted_backends.len() < load_balancer.backends.len();

        if attempt + 1 < max_attempts && another_backend_may_exist {
            let delay = config
                .retry_backoff_ms
                .saturating_mul(2_u64.pow(attempt as u32));
            tracing::debug!(delay, next_attempt = attempt + 2, "Waiting before retry");

            sleep(Duration::from_millis(delay)).await;
        }
    }

    let message = if last_error_status == StatusCode::GATEWAY_TIMEOUT {
        "All available upstream attempts timed out"
    } else {
        "All available upstream attempts failed"
    };
    let mut response = Response::new(full_body(message.to_string()));

    *response.status_mut() = last_error_status;

    Ok(response)
}
