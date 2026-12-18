use std::error::Error;
use std::fs::write;
use std::io;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::process::Stdio;
use std::time::Duration;

use tempfile::tempdir;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio::time::sleep;

// Get an available TCP port.
fn free_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct ChildGuard {
    child: Child,
}

// implementing drop for the Child because if assertion fails this should not let the process running in background
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

fn spawn_backend(listener: TcpListener, name: &'static str, res_delay: Duration) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = match listener.accept().await {
                Ok(connection) => connection,
                Err(_) => break,
            };

            println!("Backend started: {name}");

            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut buffer = [0u8; 1024];

                // Read HTTP request headers.
                loop {
                    let bytes_read = match socket.read(&mut buffer).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };

                    request.extend_from_slice(&buffer[..bytes_read]);

                    if request.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }

                let request_text = String::from_utf8_lossy(&request);


                let body = if request_text.starts_with("GET /health ") {
                    "ok"
                } else {
                    sleep(res_delay).await;
                    name
                };

                let response = format!(
                    "HTTP/1.1 200 OK\r\n\
                     Content-Length: {}\r\n\
                     Content-Type: text/plain\r\n\
                     Connection: close\r\n\
                     \r\n\
                     {}",
                    body.len(),
                    body
                );

                let _ = socket.write_all(response.as_bytes()).await;
            });
        }
    })
}

// Start a simple HTTP backend.
async fn start_backend(name: &'static str) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;

    let address = listener.local_addr()?;

    let handle = spawn_backend(listener, name, Duration::ZERO);

    Ok((address, handle))
}

async fn start_slow_backend(
    name: &'static str,
    delay: Duration,
) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;

    let address = listener.local_addr()?;

    let handle = spawn_backend(listener, name, delay);

    Ok((address, handle))
}

async fn restart_backend(address: SocketAddr, name: &'static str) -> io::Result<JoinHandle<()>> {
    let listener = TcpListener::bind(address).await?;
    Ok(spawn_backend(listener, name, Duration::ZERO))
}

#[tokio::test]
async fn proxy_round_robin() -> Result<(), Box<dyn Error>> {
    let (backend_a, backend_a_task) = start_backend("backend_a").await?;
    let (backend_b, backend_b_task) = start_backend("backend_b").await?;

    let server_port = free_port();

    let server_add = format!("127.0.0.1:{}", server_port);
    let proxy_url = format!("http://{}/", server_add);

    let config = format!(
        r#"
    [server]
    address = "{server_add}"

    [proxy]
    request_timeout_ms = 10000
    max_request_body_bytes = 1048576
    max_attempts = 3
    retry_backoff_ms = 100

    [health]
    check_interval_secs = 5
    check_timeout_ms = 2000

    [[backends]]
    name = "backend-a"
    address = "http://{backend_a}"

    [[backends]]
    name = "backend-b"
    address = "http://{backend_b}"
    "#
    );

    let temp_dir = tempdir()?;

    write(temp_dir.path().join("config.toml"), config)?; // created the testing config file

    // starting the proxy
    let child = Command::new(env!("CARGO_BIN_EXE_rusteeze"))
        .current_dir(temp_dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;

    let mut proxy_process = ChildGuard { child };

    let client = reqwest::Client::new();

    let mut ready = false;

    for _ in 0..100 {
        if let Ok(res) = client.get(&proxy_url).send().await {
            if res.status().is_success() {
                ready = true;
                break;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }

    assert!(ready, "Rusteeze is not ready yet");

    let mut responses = Vec::new();

    for _ in 0..4 {
        let res = client.get(&proxy_url).send().await?;

        assert!(res.status().is_success(), "Proxy request failed");

        let body = res.text().await?;

        responses.push(body);
    }

    // verifying round robin distribution

    let backend_a_count = responses
        .iter()
        .filter(|body| body.as_str() == "backend_a")
        .count();

    let backend_b_count = responses
        .iter()
        .filter(|body| body.as_str() == "backend_b")
        .count();

    assert_eq!(backend_a_count, 2);
    assert_eq!(backend_b_count, 2);

    proxy_process.child.kill().await?;
    let _ = proxy_process.child.wait().await?;

    backend_a_task.abort();
    backend_b_task.abort();

    println!("Integration test passed!!!");

    Ok(())
}

#[tokio::test]
async fn test_unhealthy_backend_skipped() -> Result<(), Box<dyn Error>> {
    let (backend_a, backend_a_task) = start_backend("backend-a").await?;

    let (backend_b, backend_b_task) = start_backend("backend-b").await?;

    let server_port = free_port();

    let server_address = format!("127.0.0.1:{}", server_port);

    let config = format!(
        r#"
    [server]
    address = "{server_address}"

    [proxy]
    request_timeout_ms = 10000
    max_request_body_bytes = 1048576
    max_attempts = 3
    retry_backoff_ms = 100

    [health]
    check_interval_secs = 1
    check_timeout_ms = 1000

    [[backends]]
    name = "backend-a"
    address = "http://{backend_a}"

    [[backends]]
    name = "backend-b"
    address = "http://{backend_b}"
    "#
    );

    let temp_dir = tempdir()?;

    std::fs::write(temp_dir.path().join("config.toml"), config)?;

    let child = Command::new(env!("CARGO_BIN_EXE_rusteeze"))
        .current_dir(temp_dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;

    let mut proxy_process = ChildGuard { child };

    let client = reqwest::Client::new();

    let proxy_url = format!("http://{}/", server_address);

    let mut ready = false;

    for _ in 0..100 {
        if let Ok(response) = client.get(&proxy_url).send().await {
            if response.status().is_success() {
                ready = true;
                break;
            }
        }

        sleep(Duration::from_millis(100)).await;
    }

    assert!(ready, "RustGate did not become ready");

    backend_a_task.abort();

    sleep(Duration::from_millis(2500)).await;

    for _ in 0..6 {
        let response = client.get(&proxy_url).send().await?;

        assert!(
            response.status().is_success(),
            "Request failed after backend crash"
        );

        let body = response.text().await?;

        assert_eq!(body, "backend-b", "RustGate should only use Backend B");
    }

    proxy_process.child.kill().await?;
    let _ = proxy_process.child.wait().await?;

    backend_b_task.abort();

    println!("Backend failover test passed!");

    Ok(())
}


#[tokio::test]
async fn backend_recovers_automatically() -> Result<(), Box<dyn Error>> {

    let (backend_a, backend_a_task) =
        start_backend("backend-a").await?;

    let (backend_b, backend_b_task) =
        start_backend("backend-b").await?;

    let server_port = free_port();

    let server_address =
        format!("127.0.0.1:{}", server_port);

    let proxy_url =
        format!("http://{}/", server_address);

    let config = format!(
        r#"
[server]
address = "{server_address}"

[proxy]
request_timeout_ms = 10000
max_request_body_bytes = 1048576
max_attempts = 3
retry_backoff_ms = 100

[health]
check_interval_secs = 1
check_timeout_ms = 1000

[[backends]]
name = "backend-a"
address = "http://{backend_a}"

[[backends]]
name = "backend-b"
address = "http://{backend_b}"
"#
    );

    let temp_dir = tempdir()?;

    write(
        temp_dir.path().join("config.toml"),
        config,
    )?;

    let child = Command::new(
        env!("CARGO_BIN_EXE_rusteeze")
    )
    .current_dir(temp_dir.path())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .spawn()?;

    let mut proxy_process = ChildGuard { child };

    let client = reqwest::Client::new();

    let mut ready = false;

    for _ in 0..100 {
        if let Ok(response) =
            client.get(&proxy_url).send().await
        {
            if response.status().is_success() {
                ready = true;
                break;
            }
        }

        sleep(Duration::from_millis(100)).await;
    }

    assert!(ready, "Rusteeze did not start");

    backend_a_task.abort();
    let _ = backend_a_task.await;

    println!("Backend A stopped");

    sleep(Duration::from_secs(3)).await;
    
    for _ in 0..4 {
        let response = client
            .get(&proxy_url)
            .send()
            .await?;

        assert!(response.status().is_success());

        let body = response.text().await?;

        assert_eq!(
            body,
            "backend-b",
            "Unhealthy Backend A should not receive traffic"
        );
    }

    println!("Failover verified");

    let _backend_a_restarted =
        restart_backend(backend_a, "backend-a").await?;

    println!("Backend A restarted");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);

    let mut seen_a = false;
    let mut seen_b = false;

    while tokio::time::Instant::now() < deadline
        && !(seen_a && seen_b)
    {
        let response = client
            .get(&proxy_url)
            .send()
            .await?;

        assert!(
            response.status().is_success(),
            "Request failed after backend recovery"
        );

        let body = response.text().await?;

        if body == "backend-a" {
            seen_a = true;
        } else if body == "backend-b" {
            seen_b = true;
        }

        sleep(Duration::from_millis(100)).await;
    }

    assert!(
        seen_a,
        "Backend A was not included after recovery"
    );

    assert!(
        seen_b,
        "Backend B stopped receiving traffic"
    );

    println!("Backend recovery verified!");

    proxy_process.child.kill().await?;
    let _ = proxy_process.child.wait().await?;

    backend_b_task.abort();

    println!("Recovery integration test passed!");

    Ok(())
}

#[tokio::test]
async fn slow_backend_returns_gateway_timeout(
) -> Result<(), Box<dyn Error>> {

    // Start a slow backend
    let (backend, backend_task) = start_slow_backend(
        "slow-backend",
        Duration::from_secs(5),
    )
    .await?;

    // Configure Rusteeze
    let server_port = free_port();

    let server_address =
        format!("127.0.0.1:{}", server_port);

    let proxy_url =
        format!("http://{}/", server_address);

    let config = format!(
        r#"
[server]
address = "{server_address}"

[proxy]
request_timeout_ms = 2000
max_request_body_bytes = 1048576
max_attempts = 1
retry_backoff_ms = 100

[health]
check_interval_secs = 30
check_timeout_ms = 1000

[[backends]]
name = "slow-backend"
address = "http://{backend}"
"#
    );

    let temp_dir = tempdir()?;

    write(
        temp_dir.path().join("config.toml"),
        config,
    )?;

    // Start Rusteeze
    let child = Command::new(
        env!("CARGO_BIN_EXE_rusteeze")
    )
    .current_dir(temp_dir.path())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .spawn()?;

    let mut proxy_process = ChildGuard { child };

    let client = reqwest::Client::new();

    // Wait for proxy readiness
    let mut ready = false;
   
    for _ in 0..100 {
        if TcpStream::connect(&server_address).await.is_ok() {
            ready = true;
            break;
        }
    
        sleep(Duration::from_millis(100)).await;
    }
    
    assert!(ready, "Rusteeze did not start");

    // Send request to slow backend
    let start = tokio::time::Instant::now();

    let response = client
        .get(&proxy_url)
        .send()
        .await?;

    let elapsed = start.elapsed();

    // Verify HTTP 504
    assert_eq!(
        response.status(),
        reqwest::StatusCode::GATEWAY_TIMEOUT
    );

    // Verify timeout happened around 2 seconds
    assert!(
        elapsed >= Duration::from_millis(1800),
        "Timeout happened too early: {:?}",
        elapsed
    );

    assert!(
        elapsed < Duration::from_secs(4),
        "Timeout took too long: {:?}",
        elapsed
    );

    // Cleanup
    proxy_process.child.kill().await?;
    let _ = proxy_process.child.wait().await?;

    backend_task.abort();

    println!(
        "Gateway timeout test passed in {:?}",
        elapsed
    );

    Ok(())
}