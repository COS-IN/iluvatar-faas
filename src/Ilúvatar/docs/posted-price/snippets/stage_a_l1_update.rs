// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L528-L569
        if pelt_util.is_finite() {
            slot.pelt_util = Some(pelt_util.max(0.0));
        }
        if pelt_runnable.is_finite() {
            slot.pelt_runnable = Some(pelt_runnable.max(0.0));
        }
    }
}

fn on_util_sample(&mut self, domain: DomainId, fqdn: &str, cpu_util_cores: f64, domain_rho: f64) {
    if !cpu_util_cores.is_finite() || !domain_rho.is_finite() {
        return;
    }
    let dom_c = self.domain_cores(domain);
    let sample = cpu_util_cores.clamp(MIN_FOOTPRINT_CORES, dom_c);
    let pelt_low = self
        .slots
        .get(domain)
        .and_then(|s| s.pelt_util)
        .map_or(true, |p| p < self.low_contention_rho);
    let low_contention = domain_rho < self.low_contention_rho && pelt_low;

    if low_contention {
        if let Some(cur) = self.u_hat.get_mut(fqdn) {
            *cur = ((1.0 - self.ewma_alpha) * (*cur) + self.ewma_alpha * sample)
                .clamp(MIN_FOOTPRINT_CORES, self.max_domain_cores);
        } else {
            self.u_hat.insert(fqdn.to_string(), sample);
        }
    } else {
        // Contention-shrinkage guard: skip downward updates when contended;
        // allow upward updates only if `sample > cur`.
        let cur = self.raw_u_hat(fqdn);
        if sample > cur {
            let next = ((1.0 - self.ewma_alpha) * cur + self.ewma_alpha * sample)
                .clamp(MIN_FOOTPRINT_CORES, self.max_domain_cores);
            self.u_hat.insert(fqdn.to_string(), next);
        }
    }
}

fn predict(&self, domain: DomainId) -> DomainLoadEstimate {
