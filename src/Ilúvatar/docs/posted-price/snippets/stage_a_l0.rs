// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L206-L274
            slot.kernel_active_weight = kernel_w_d.filter(|w| w.is_finite() && *w > 0.0);
        }
    }

    pub fn active_boots_for_fqdn(&self, fqdn: &str) -> u32 {
        self.booting_by_fqdn.get(fqdn).copied().unwrap_or(0)
    }
}

impl DomainLoadEstimator for UnitFootprintEstimator {
    fn on_dispatch(&mut self, domain: DomainId, _fqdn: &str, weight: f64) -> f64 {
        if let Some(slot) = self.slots.get_mut(domain) {
            slot.in_flight_count = slot.in_flight_count.saturating_add(1);
            if weight.is_finite() && weight > 0.0 {
                slot.active_weight += weight;
            }
        }
        1.0
    }

    fn on_complete(&mut self, domain: DomainId, _fqdn: &str, weight: f64, _footprint_used: f64) {
        if let Some(slot) = self.slots.get_mut(domain) {
            slot.in_flight_count = slot.in_flight_count.saturating_sub(1);
            if slot.in_flight_count == 0 {
                slot.active_weight = 0.0;
            } else if weight.is_finite() && weight > 0.0 {
                slot.active_weight = (slot.active_weight - weight).max(0.0);
            }
        }
    }

    fn on_boot_start(&mut self, domain: DomainId, fqdn: &str) {
        if let Some(slot) = self.slots.get_mut(domain) {
            slot.active_boot_count = slot.active_boot_count.saturating_add(1);
        }
        *self.booting_by_fqdn.entry(fqdn.to_string()).or_insert(0) += 1;
    }

    fn on_boot_end(&mut self, domain: DomainId, fqdn: &str) {
        if let Some(slot) = self.slots.get_mut(domain) {
            slot.active_boot_count = slot.active_boot_count.saturating_sub(1);
        }
        if let Some(cnt) = self.booting_by_fqdn.get_mut(fqdn) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                self.booting_by_fqdn.remove(fqdn);
            }
        }
    }

    fn on_pelt_sample(&mut self, domain: DomainId, pelt_util: f64, pelt_runnable: f64) {
        if let Some(slot) = self.slots.get_mut(domain) {
            if pelt_util.is_finite() {
                slot.pelt_util = Some(pelt_util.max(0.0));
            }
            if pelt_runnable.is_finite() {
                slot.pelt_runnable = Some(pelt_runnable.max(0.0));
            }
        }
    }

    fn predict(&self, domain: DomainId) -> DomainLoadEstimate {
        let Some(slot) = self.slots.get(domain) else {
            return DomainLoadEstimate::default();
        };
        let effective_rho =
            ((slot.in_flight_count as f64) + (slot.active_boot_count as f64)) / self.cores_for(domain);
        let active_weight = slot
            .kernel_active_weight
