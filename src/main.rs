mod backend;
mod config;
mod error;
mod health;
mod load_balancer;
mod proxy;

use config::Config;

use std::{error::Error, sync::Arc, time::Duration};

use hyper::{Request, body::Incoming, server::conn::http1, service::service_fn};

use hyper_util::rt::TokioIo;

use tokio::{net::TcpListener, signal::ctrl_c, sync::watch, task::JoinSet};

use tracing_subscriber::EnvFilter;

use crate::{
    backend::Backend,
    health::{check_health, health_client, start_health_monitor},
    load_balancer::LoadBalancer,
    proxy::{proxy_client, proxy_request},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    // 1. Initialize logging
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .without_time()
        .init();

    tracing::info!("Starting Rusteeze...");

    // 2. Load configuration
    let config = Config::load("config.toml")?;

    tracing::info!(
        "Configuration loaded. Server address: {}",
        config.server.address
    );

    // 3. Initialize backends
    let backends = config
        .backends
        .iter()
        .map(|backend| Backend::new(backend.name.clone(), backend.address.clone()))
        .collect();

    let load_balancer = Arc::new(LoadBalancer::new(backends)?);

    tracing::info!("Initialized {} backends", load_balancer.backends.len());

    // 4. Create HTTP clients
    let client = proxy_client();
    let health_client = health_client();

    // 5. Initial health check
    let health_timeout = Duration::from_millis(config.health.check_timeout_ms);

    let health_interval = Duration::from_secs(config.health.check_interval_secs);

    check_health(&load_balancer, &health_client, health_timeout).await;

    // 6. Shutdown channel, then background health monitoring
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let health_monitor = start_health_monitor(
        Arc::clone(&load_balancer),
        health_client,
        health_interval,
        health_timeout,
        shutdown_rx.clone(),
    );

    // 7. Proxy configuration
    let proxy_config = Arc::new(config.proxy.clone());

    // 8. Bind TCP listener
    let listener = TcpListener::bind(&config.server.address).await?;

    tracing::info!("Rusteeze is listening on {}", config.server.address);

    // 9. Connection tracker

    let mut conn_tasks = JoinSet::new();

    let shutdown_sig = ctrl_c();
    tokio::pin!(shutdown_sig);

    loop {
        tokio::select! {

            // Listening for Ctrl + C

            signal = &mut shutdown_sig => {

                if let Err(error) = signal {
                    tracing::error!(
                        "Failed to listen for Ctrl+C: {}",
                        error
                    );
                }

                tracing::info!("Shutdown signal received");

                break;
            }


            // Accept incoming connections

            accepted = listener.accept() => {

                let (stream, address) = match accepted {
                    Ok(conn) => conn,
                    Err(error) => {
                        tracing::error!("Failed to accept connection: {}", error);
                        continue;
                    }
                };

                tracing::info!(
                    "Client connected: {}",
                    address
                );

                let client = client.clone();
                let load_balancer = Arc::clone(&load_balancer);
                let settings = Arc::clone(&proxy_config);
                let mut task_shutdown_rx = shutdown_rx.clone();


                // Create HTTP service

                let service = service_fn(
                    move |request: Request<Incoming>| {
                        let load_balancer = Arc::clone(&load_balancer);
                        let client = client.clone();
                        let settings = Arc::clone(&settings);
                        async move {
                            proxy_request(
                                request,
                                client,
                                load_balancer,
                                settings,
                            )
                            .await
                        }
                    }
                );


                // Track connection task

                conn_tasks.spawn(async move {

                    let io = TokioIo::new(stream);
                    let connection = http1::Builder::new()
                        .serve_connection(io, service);
                    tokio::pin!(connection);

                    tokio::select! {

                        // Connection finishes normally

                        result = connection.as_mut() => {

                            if let Err(error) = result {

                                tracing::warn!(
                                    "Connection error from {}: {}",
                                    address,
                                    error
                                );
                            }
                        }


                        // Shutdown notification received

                        changed = task_shutdown_rx.changed() => {
                            if changed.is_err() || *task_shutdown_rx.borrow() {
                                tracing::info!(
                                    "Gracefully shutting down connection {}",
                                    address
                                );
                                connection
                                    .as_mut()
                                    .graceful_shutdown();

                                if let Err(error) = connection.await {
                                    tracing::warn!(
                                        "Connection shutdown error from {}: {}",
                                        address,
                                        error
                                    );
                                }
                            }
                        }
                    }
                });
            }


            // Collect completed connection tasks

            Some(result) = conn_tasks.join_next(),
                if !conn_tasks.is_empty() =>
            {
                if let Err(error) = result {
                    tracing::error!(
                        "Connection task failed: {}",
                        error
                    );
                }
            }
        }
    }

    // 11. Begin graceful shutdown

    tracing::info!("Stopping acceptance of new connections");

    // Notify health monitor and active connections
    let _ = shutdown_tx.send(true);

    if let Err(error) = health_monitor.await {
        tracing::warn!("Health monitor task ended unexpectedly: {}", error);
    }

    tracing::info!("Waiting for active connections to finish...");

    // 12. Wait for active connections (30 seconds maximum)

    let drain_result = tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(result) = conn_tasks.join_next().await {
            if let Err(error) = result {
                tracing::error!("Connection task failed during shutdown: {}", error);
            }
        }
    })
    .await;

    // 13. Abort remaining connections if deadline expires

    if drain_result.is_err() {
        tracing::warn!("Shutdown deadline exceeded. Aborting remaining connections.");

        conn_tasks.abort_all();

        while conn_tasks.join_next().await.is_some() {}
    }

    // 14. Exit

    tracing::info!("Rusteeze shutdown complete");

    Ok(())
}
