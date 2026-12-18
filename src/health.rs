use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::{Request, Uri};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{sleep, timeout},
};

use crate::load_balancer::LoadBalancer;

type HealthClient = Client<HttpConnector, Empty<Bytes>>;

pub fn health_client() -> HealthClient {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

pub async fn check_health(
    load_balancer: &LoadBalancer,
    client: &HealthClient,
    health_timeout: Duration,
) {
    for backend in &load_balancer.backends {
        let health_uri = format!("{}/health", backend.address).parse::<Uri>();

        let healthy = match health_uri {
            Ok(uri) => {
                match Request::get(uri).body(Empty::<Bytes>::new()) {
                    Ok(request) => {
                        // Bound the complete health-check operation,
                        // including reading its response body.
                        match timeout(health_timeout, async {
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

        let previous = backend.set_health(healthy);

        // Log only when the health status changes.
        if previous != healthy {
            if healthy {
                tracing::info!(backend = %backend.name, address = %backend.address, "Backend is now healthy");
            } else {
                tracing::warn!( backend = %backend.name, address = %backend.address, "Backend is now unhealthy");
            }
        }
    }
}

pub fn start_health_monitor(
    load_balancer: Arc<LoadBalancer>,
    client: HealthClient,
    interval: Duration,
    health_timeout: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        tracing::info!("Health monitor started");
        loop {
            tokio::select! {
                _ = sleep(interval) => {
                    tracing::debug!("Running periodic health checks");
                    check_health(&load_balancer, &client, health_timeout).await;
                }
                result = shutdown_rx.changed() => {
                    if result.is_err() || *shutdown_rx.borrow() {
                        tracing::info!("Health monitor shutting down");
                        break;
                    }
                }
            }
        }
        tracing::info!("Health monitor stopped");
    })
}
