use crate::{backend::Backend, error::Result, error::RusteezeError};
use std::sync::atomic::{AtomicUsize, Ordering};

pub struct LoadBalancer {
    pub backends: Vec<Backend>,
    counter: AtomicUsize,
}

impl LoadBalancer {
    pub fn new(backends: Vec<Backend>) -> Result<Self> {
        if backends.is_empty() {
            tracing::error!("No backends configured");

            return Err(RusteezeError::Backend(
                "At least one backend is required".to_string(),
            ));
        }

        Ok(Self {
            backends,
            counter: AtomicUsize::new(0),
        })
    }

    pub fn next_backend(&self, excluded: &[usize]) -> Option<usize> {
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

            if backend.is_healthy() {
                return Some(idx);
            }
        }
        None
    }

    // marks any idx backend healthy
    pub fn mark_healthy(&self, idx: usize) {
        self.backends[idx].set_health(true);
    }

    pub fn mark_unhealthy(&self, idx: usize) {
        self.backends[idx].set_health(false);
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    fn create_load_balancer() -> LoadBalancer {
        let backends = vec![
            Backend::new("backend-a".to_string(), "http://127.0.0.1:9000".to_string()),
            Backend::new("backend-b".to_string(), "http://127.0.0.1:9001".to_string()),
            Backend::new("backend-c".to_string(), "http://127.0.0.1:9002".to_string()),
        ];

        let lb = LoadBalancer::new(backends).unwrap();

        for backend in &lb.backends {
            backend.set_health(true);
        }

        lb
    }

    #[test]
    fn test_empty_backend() {
        let res = LoadBalancer::new(vec![]);
        assert!(res.is_err());
    }

    #[test]
    fn test_round_robin() {
        let lb = create_load_balancer();

        assert_eq!(lb.next_backend(&[]), Some(0));
        assert_eq!(lb.next_backend(&[]), Some(1));
        assert_eq!(lb.next_backend(&[]), Some(2));
        assert_eq!(lb.next_backend(&[]), Some(0));
    }

    #[test]
    fn test_unhealthy_backend_skipped() {
        let lb = create_load_balancer();

        lb.mark_unhealthy(0);
        lb.mark_unhealthy(1);

        assert_eq!(lb.next_backend(&[0, 1]), Some(2));
    }

    #[test]
    fn test_excluded_backend_skipped() {
        let lb = create_load_balancer();

        lb.mark_unhealthy(0);

        assert_eq!(lb.next_backend(&[0]), Some(1));
    }

    #[test]
    fn test_no_healthy_backend() {
        let lb = create_load_balancer();

        lb.mark_unhealthy(0);
        lb.mark_unhealthy(1);
        lb.mark_unhealthy(2);

        assert_eq!(lb.next_backend(&[]), None);
    }
}
