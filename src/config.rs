use std::{collections::HashSet, error::Error, fs, net::SocketAddr, path::Path};

use hyper::Uri;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct Config {
    pub server: ServerConfig,
    pub proxy: ProxyConfig,
    pub health: HealthConfig,
    pub backends: Vec<BackendConfig>,
}

#[derive(Debug, Deserialize)]
pub struct ServerConfig {
    pub address: String,
}

#[derive(Debug, Deserialize)]
pub struct ProxyConfig {
    pub request_timeout_ms: u64,
    pub max_request_body_bytes: usize,
    pub max_attempts: usize,
    pub retry_backoff_ms: u64,
}

#[derive(Debug, Deserialize)]
pub struct HealthConfig {
    pub check_interval_secs: u64,
    pub check_timeout_ms: u64,
}

#[derive(Debug, Deserialize)]
pub struct BackendConfig {
    pub name: String,
    pub address: String,
}

impl Config {
    pub fn load<P: AsRef<Path>>(path: P) -> Result<Self, Box<dyn Error>> {
        let contents = fs::read_to_string(path)?;
        let config: Config = toml::from_str(&contents)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), Box<dyn Error>> {
        // validating server address
        self.server.address.parse::<SocketAddr>()?;

        // validate proxy config
        if self.proxy.request_timeout_ms == 0 {
            return Err("Request Timeout must be greater than 0".into());
        }

        if self.proxy.max_request_body_bytes == 0 {
            return Err("Maximum request body size must be greater than zero".into());
        }

        if !(1..=3).contains(&self.proxy.max_attempts) {
            return Err("Maximum attempts must be between 1 and 3".into());
        }

        if self.proxy.retry_backoff_ms == 0 {
            return Err("Retry backoff must be greater than zero".into());
        }

        // validate health check configuration
        if self.health.check_interval_secs == 0 {
            return Err("Health-check interval must be greater than zero".into());
        }

        if self.health.check_timeout_ms == 0 {
            return Err("Health-check timeout must be greater than zero".into());
        }

        // at least one backend must exist
        if self.backends.is_empty() {
            return Err("At least one backend must be configured".into());
        }

        let mut names = HashSet::new();
        let mut addresses = HashSet::new();

        for backend in &self.backends {
            if backend.name.trim().is_empty() {
                return Err("Backend name cannot be empty".into());
            }

            if !names.insert(&backend.name) {
                return Err(format!("Duplicate server name: {}", backend.name).into());
            }

            let uri = backend.address.parse::<Uri>()?;

            if uri.scheme_str() != Some("http")
                || uri.authority().is_none()
                || uri.path() != "/"
                || uri.query().is_some()
            {
                return Err(format!("Invalid server address: {}", backend.address).into());
            }

            if !addresses.insert(&backend.address) {
                return Err(format!("Duplicate backend address: {}", backend.address).into());
            }
        }
        Ok(())
    }
}
