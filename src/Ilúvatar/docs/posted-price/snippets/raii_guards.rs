// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L1310-L1415

fn function_class(fqdn: &str) -> &'static str {
    let lower = fqdn.to_ascii_lowercase();
    if lower.contains("graph-bfs") {
        "graph-bfs"
    } else if lower.contains("gzip") {
        "gzip"
    } else if lower.contains("pyaes") {
        "pyaes"
    } else if lower.contains("hello") {
        "hello"
    } else {
        "other"
    }
}

fn summarize_metric(
    samples: &[CongestionPricingTimingSample],
    value: impl Fn(&CongestionPricingTimingSample) -> f64,
) -> (f64, f64, f64) {
    let mut values: Vec<f64> = samples.iter().map(value).collect();
    if values.is_empty() {
        return (0.0, 0.0, 0.0);
    }
    values.sort_by(f64::total_cmp);
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    let percentile = |p: f64| {
        let position = (values.len() - 1) as f64 * p;
        let lower = position.floor() as usize;
        let upper = position.ceil() as usize;
        values[lower] + (values[upper] - values[lower]) * (position - lower as f64)
    };
    (percentile(0.50), mean, percentile(0.95))
}

#[derive(Clone, Copy, Debug)]
struct FqdnContainerSnapshot {
    has_idle: bool,
    has_unplaced_idle: bool,
    total_containers: usize,
}

/// RAII guard for `on_dispatch` -> `on_complete` 1:1 domain attribution and exact footprint symmetry.
pub struct PostedPriceDispatchGuard {
    coordinator: Arc<PostedPriceCoordinator>,
    domain: DomainId,
    fqdn: String,
    weight: f64,
    footprint_used: f64,
    s_i_ms: f64,
    completed: bool,
}

impl PostedPriceDispatchGuard {
    pub fn actual_domain(&self) -> DomainId {
        self.domain
    }

    pub fn weight(&self) -> f64 {
        self.weight
    }

    pub fn footprint_used(&self) -> f64 {
        self.footprint_used
    }

    pub fn s_i_ms(&self) -> f64 {
        self.s_i_ms
    }

    pub fn complete_now(&mut self) {
        if !self.completed {
            self.completed = true;
            self.coordinator.on_complete_with_footprint(
                self.domain,
                &self.fqdn,
                self.weight,
                self.footprint_used,
            );
        }
    }
}

impl Drop for PostedPriceDispatchGuard {
    fn drop(&mut self) {
        self.complete_now();
    }
}

/// RAII guard for `on_boot_start` -> `on_boot_end` 1:1 cold-boot tracking.
pub struct PostedPriceBootGuard {
    coordinator: Arc<PostedPriceCoordinator>,
    domain: DomainId,
    fqdn: String,
    pending_footprint: f64,
    ended: bool,
}

impl PostedPriceBootGuard {
    pub fn finish_now(&mut self) {
        if !self.ended {
            self.ended = true;
            self.coordinator
                .on_boot_end_with_footprint(self.domain, &self.fqdn, self.pending_footprint);
        }
    }
