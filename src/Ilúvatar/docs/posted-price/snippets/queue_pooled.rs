// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L1735-L1756
}

pub fn c_mig_ms(&self) -> f64 {
    self.c_mig_ms
}

pub fn pooled_cold_admission_enabled(&self) -> bool {
    self.pooled_cold_admission
}

pub fn eevdf_nice_hints_enabled(&self) -> bool {
    self.eevdf_nice_hints
}

pub fn online_sensitivity_enabled(&self) -> bool {
    self.online_sensitivity
}

/// Current contention sensitivity `kappa_f` (`1.0` when `online_sensitivity` is disabled).
pub fn sensitivity_kappa(&self, fqdn: &str) -> f64 {
    if !self.online_sensitivity {
        return DEFAULT_SENSITIVITY_KAPPA;
