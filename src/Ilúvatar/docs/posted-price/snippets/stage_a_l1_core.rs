// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L415-L480

    pub fn domain_cores(&self, domain: DomainId) -> f64 {
        self.domain_cores
            .get(domain)
            .copied()
            .or_else(|| self.domain_cores.first().copied())
            .unwrap_or(self.max_domain_cores)
    }

    /// Raw EWMA CPU utilization `u_hat[fqdn]` in `[0.05, max_domain_cores]` (defaults to `1.0`).
    pub fn raw_u_hat(&self, fqdn: &str) -> f64 {
        self.u_hat
            .get(fqdn)
            .copied()
            .unwrap_or(1.0)
            .clamp(MIN_FOOTPRINT_CORES, self.max_domain_cores)
    }

    /// Effective L1 core footprint `max(1.0, u_hat[fqdn])` (capped at `max_domain_cores`):
    /// preserves a `1.0`-core slot floor for single-core functions while scaling up for `u_hat > 1.0`.
    pub fn estimated_footprint(&self, fqdn: &str) -> f64 {
        self.raw_u_hat(fqdn).max(1.0).min(self.max_domain_cores)
    }

    /// Footprints of containers **currently executing inside `domain`'s cgroup** (excludes
    /// pre-cgroup cold-starting invocations whose containers are still being created by Docker).
    pub fn cgroup_load_cores(&self, domain: DomainId) -> f64 {
        self.slots
            .get(domain)
            .map(|s| (s.sum_active_footprints - s.pending_boot_footprints).max(0.0))
            .unwrap_or(0.0)
    }

    /// Instantaneous L1 load `L_l1[d] = cgroup_load_cores[d] + active_boots[d] * u_boot` in cores.
    /// Avoids double-counting a cold invocation as both `u_hat` and `u_boot` while booting.
    pub fn l1_load_cores(&self, domain: DomainId) -> f64 {
        self.slots
            .get(domain)
            .map(|s| {
                let cgrp = (s.sum_active_footprints - s.pending_boot_footprints).max(0.0);
                (cgrp + (s.active_boot_count as f64) * self.u_boot).max(0.0)
            })
            .unwrap_or(0.0)
    }
}

impl DomainLoadEstimator for UtilWeightedEstimator {
    fn on_dispatch(&mut self, domain: DomainId, fqdn: &str, weight: f64) -> f64 {
        let footprint = self.estimated_footprint(fqdn);
        if let Some(slot) = self.slots.get_mut(domain) {
            slot.in_flight_count = slot.in_flight_count.saturating_add(1);
            slot.sum_active_footprints += footprint;
            if weight.is_finite() && weight > 0.0 {
                slot.active_weight += weight;
            }
        }
        footprint
    }

    fn on_complete(&mut self, domain: DomainId, _fqdn: &str, weight: f64, footprint_used: f64) {
        if let Some(slot) = self.slots.get_mut(domain) {
            slot.in_flight_count = slot.in_flight_count.saturating_sub(1);
            if slot.in_flight_count == 0 {
                slot.sum_active_footprints = 0.0;
                slot.active_weight = 0.0;
            } else {
