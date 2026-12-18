use std::sync::atomic::{AtomicBool, Ordering};

pub struct Backend {
    pub name: String,
    pub address: String,
    healthy: AtomicBool,
}

impl Backend {
    pub fn new(name: String, address: String) -> Self {
        Self {
            name,
            address,
            healthy: AtomicBool::new(false),
        }
    }

    pub fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Relaxed)
    }

    pub fn set_health(&self, healthy: bool) -> bool {
        self.healthy.swap(healthy, Ordering::Relaxed)
    }
}
