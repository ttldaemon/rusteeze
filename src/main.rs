mod config;
mod backend;

use config::Config;
use colored_print::*;
use std::{
    convert::Infallible,
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Full, combinators::UnsyncBoxBody};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Uri, Version, body::Incoming, header,
    server::conn::http1, service::service_fn,
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioIo},
};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

const ADDR: &str = "127.0.0.1:8080"; // address of the rustgate
const MAX_BODY_SIZE: usize = 1024 * 1024;

type HealthClient = Client<HttpConnector, Empty<Bytes>>;
type ProxyClient = Client<HttpConnector, Full<Bytes>>; // Incoming is a streaming body, once consumed cant be reused for retries
type BoxError = Box<dyn Error + Send + Sync>;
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

#[derive(Debug)]
struct Backend {
    name: String,
    address: String,
    healthy: AtomicBool,
}

struct LoadBalancer {
    backends: Vec<Backend>,
    counter: AtomicUsize,
}

impl LoadBalancer {
    fn new(backends: Vec<Backend>) -> Result<Self, String> {
        if backends.is_empty() {
            return Err("At least one backend is required".to_string());
        }

        // validate backend addresses at the startup
        for backend in &backends {
            let uri: Uri = format!("http://{}", backend.address)
                .parse()
                .map_err(|e| format!("Invalid address for {} : {}", backend.name, e))?;

            if uri.scheme().is_none() || uri.authority().is_none() {
                return Err(format!("Invalid backend address: {}", backend.address));
            }
        }

        Ok(Self {
            backends,
            counter: AtomicUsize::new(0),
        })
    }

    fn next_backend(&self, excluded: &[usize]) -> Option<usize> {
        let len = self.backends.len();

        if len == 0 {
            return None;
        }

        let start = self.counter.fetch_add(1, Ordering::Relaxed);

        // search in round robin fashion, skipping any unhealthy server, if none of the server are healthy -> returning none
        for offset in 0..len {
            let idx = start.wrapping_add(offset) % len;

            if excluded.contains(&idx) {
                continue;
            }

            let backend = &self.backends[idx];

            if backend.healthy.load(Ordering::Relaxed) {
                return Some(idx);
            }
        }
        None
    }
}

fn is_retryable_method(method: &Method) -> bool {
    *method == Method::GET
        || *method == Method::HEAD
        || *method == Method::PUT
        || *method == Method::DELETE
        || *method == Method::OPTIONS
}

fn full_body(text: String) -> ProxyBody {
    Full::new(Bytes::from(text))
        .map_err(|never: Infallible| match never {})
        .boxed_unsync()
}

async fn check_backend_health(load_balancer: &LoadBalancer, client: &HealthClient) {
    for backend in &load_balancer.backends {
        let health_uri = format!("http://{}/health", backend.address).parse::<Uri>();

        let healthy = match health_uri {
            Ok(uri) => {
                match Request::get(uri).body(Empty::<Bytes>::new()) {
                    Ok(request) => {
                        // Bound the complete health-check operation,
                        // including reading its response body.
                        match timeout(Duration::from_secs(2), async {
                            let response =
                                client.request(request).await.map_err(|e| e.to_string())?;

                            let status_ok = response.status().is_success();

                            response
                                .into_body()
                                .collect()
                                .await
                                .map_err(|e| e.to_string())?;

                            Ok::<bool, String>(status_ok)
                        })
                        .await
                        {
                            Ok(Ok(status)) => status,
                            _ => false,
                        }
                    }
                    Err(_) => false,
                }
            }
            Err(_) => false,
        };

        let previous = backend.healthy.swap(healthy, Ordering::Relaxed);

        // Log only when the health status changes.
        if previous != healthy {
            if healthy {
                cprintln!("%g:[HEALTH]%_: {} is now HEALTHY", backend.name);
            } else {
                cprintln!("%r:[HEALTH]%_: {} is now UNHEALTHY", backend.name);
            }
        }

    }
}

async fn buffer_request(req: Request<Incoming>) -> Result<ReplayableRequest, BufferError> {
    let (parts, mut incoming_body) = req.into_parts();

    let mut body_bytes = Vec::new();

    while let Some(frame_res) = incoming_body.frame().await {
        let frame = frame_res.map_err(|_| BufferError::ReadFailed)?;

        if let Ok(chunk) = frame.into_data() {
            // check limit before appending the chunk
            if body_bytes.len().saturating_add(chunk.len()) > MAX_BODY_SIZE {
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

    let dest = format!("http://{}{}", backend.address, path_and_query);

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

async fn proxy_request(
    request: Request<Incoming>,
    client: ProxyClient,
    load_balancer: Arc<LoadBalancer>,
) -> Result<Response<ProxyBody>, Infallible> {
    let original = match buffer_request(request).await {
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

    const MAX_ATTEMPTS: usize = 3;
    const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(10);

    let max_attempts = if is_retryable_method(&original.method) {
        MAX_ATTEMPTS
    } else {
        1
    };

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

        println!(
            "[PROXY] Attempt {}: selecting {}",
            attempt + 1,
            backend_name
        );

        let upstream_req = match build_upstream_req(&original, backend) {
            Ok(req) => req,
            Err(error) => {
                eprintln!("[PROXY] Request construction failed: {}", error);

                let mut response = Response::new(full_body("Invalid upstream request".to_string()));

                *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;

                return Ok(response);
            }
        };

        // forward request to backend
        let result = timeout(UPSTREAM_TIMEOUT, client.request(upstream_req)).await;

        match result {
            Ok(Ok(upstream_res)) => {
                println!(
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
                eprintln!("[PROXY] {} failed: {}", backend_name, error);

                last_error_status = StatusCode::BAD_GATEWAY;

                load_balancer.backends[backend_idx]
                    .healthy
                    .store(false, Ordering::Relaxed);
            }

            // upstream timeout
            Err(_) => {
                eprintln!("[PROXY] {} timed out", backend_name);

                last_error_status = StatusCode::GATEWAY_TIMEOUT;

                load_balancer.backends[backend_idx]
                    .healthy
                    .store(false, Ordering::Relaxed);
            }
        };

        let another_backend_may_exist = attempted_backends.len() < load_balancer.backends.len();

        if attempt + 1 < max_attempts && another_backend_may_exist {
            let delay = 100_u64 * 2_u64.pow(attempt as u32); // time in millisecons
            println!("[PROXY] Waiting {} ms before retry", delay);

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

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {

    let config = Config::load("config.toml")?;
    
    println!("Configuration loaded successfully");
    println!("Listening address: {}", config.server.address);
    println!("Configured backends: {}", config.backends.len());
    
    let backends = vec![
        Backend {
            name: "server - a".to_string(),
            address: "127.0.0.1:9000".to_string(),
            healthy: AtomicBool::new(false),
        },
        Backend {
            name: "server - b".to_string(),
            address: "127.0.0.1:9001".to_string(),
            healthy: AtomicBool::new(false),
        },
        Backend {
            name: "server - c".to_string(),
            address: "127.0.0.1:9002".to_string(),
            healthy: AtomicBool::new(false),
        },
        Backend {
            name: "server - d".to_string(),
            address: "127.0.0.1:9003".to_string(),
            healthy: AtomicBool::new(false),
        },
        Backend {
            name: "server - e".to_string(),
            address: "127.0.0.1:9004".to_string(),
            healthy: AtomicBool::new(false),
        },
    ];

    // creating one shared HTTP client
    let client: ProxyClient = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let health_client: HealthClient =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());

    let load_balancer = Arc::new(LoadBalancer::new(backends)?);

    check_backend_health(&load_balancer, &health_client).await;

    // periodic background
    let monitor_load_bal = Arc::clone(&load_balancer);
    let monitor_client = health_client.clone();

    tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(5)).await;
            check_backend_health(&monitor_load_bal, &monitor_client).await;
        }
    });

    let listener = TcpListener::bind(ADDR).await?;

    println!("Rustgate is listening on {}", ADDR);

    loop {
        let (stream, address) = listener.accept().await?;

        println!("Client connected : {}", address);
        let client = client.clone();

        let load_balancer = Arc::clone(&load_balancer);
        tokio::spawn(async move {
            let io = TokioIo::new(stream);

            let service = service_fn(move |request| {
                let load_balancer = Arc::clone(&load_balancer);
                let client = client.clone();
                async move { proxy_request(request, client, load_balancer).await }
            });

            let connection = http1::Builder::new().serve_connection(io, service);

            if let Err(error) = connection.await {
                eprintln!("Connection error: {}", error);
            }
        });
    }
}
