// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L81-L148
/// Minimum domain utilization `rho` required before updating `kappa_f` (avoids dividing jitter by tiny `sigma_d`).
pub const SENSITIVITY_MIN_RHO: f64 = 0.45;
/// EWMA learning rate for `kappa_f` updates.
pub const SENSITIVITY_EWMA_ALPHA: f64 = 0.10;

// ============================================================================
// Stage A: Pluggable DomainLoadEstimator Trait + L0 / L1 / L2 Estimators
// ============================================================================

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct DomainLoadEstimate {
    pub effective_rho: f64,
    pub active_weight: f64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct DomainEstimatorDiag {
    /// Instantaneous footprint utilization `L_l1[d] / C_d` prior to L2 bias correction.
    pub l1_rho: f64,
    /// L2 observer residual load bias `b_hat[d]` in core-units (`0.0` on L0/L1).
    pub bias_cores: f64,
    /// L2 observer predicted PELT load `p_hat[d]` in core-units (`0.0` on L0/L1).
    pub pred_pelt_cores: f64,
}

pub trait DomainLoadEstimator: Send + Sync {
    /// Record an invocation dispatch on `domain` and return the exact `footprint_used` (in cores)
    /// added to the domain's running load so `on_complete` subtracts the identical float.
    fn on_dispatch(&mut self, domain: DomainId, fqdn: &str, weight: f64) -> f64;
    /// Record completion on `domain`, subtracting the exact `footprint_used` returned by `on_dispatch`.
    fn on_complete(&mut self, domain: DomainId, fqdn: &str, weight: f64, footprint_used: f64);
    fn on_boot_start(&mut self, domain: DomainId, fqdn: &str);
    fn on_boot_end(&mut self, domain: DomainId, fqdn: &str);
    /// Record a cold-boot start paired with an already-dispatched invocation whose `pending_footprint`
    /// has not yet entered the domain cgroup (`cgroup_assigned_to_function` runs post-boot).
    fn on_boot_start_with_footprint(&mut self, domain: DomainId, fqdn: &str, _pending_footprint: f64) {
        self.on_boot_start(domain, fqdn);
    }
    /// Complete a cold boot paired with `pending_footprint`, transitioning it into cgroup execution.
    fn on_boot_end_with_footprint(&mut self, domain: DomainId, fqdn: &str, _pending_footprint: f64) {
        self.on_boot_end(domain, fqdn);
    }
    /// Ingest a domain PELT sample (`pelt_util` normalized to `[0.0, 1.0]` per domain).
    fn on_pelt_sample(&mut self, domain: DomainId, pelt_util: f64, pelt_runnable: f64);
    /// Feed realized per-invocation CPU core utilization `cpu_util_cores = cpu_time_us / wall_time_us`
    /// (clamped to `[0.05, cores_per_domain]`). Default no-op on L0.
    fn on_util_sample(&mut self, _domain: DomainId, _fqdn: &str, _cpu_util_cores: f64, _domain_rho: f64) {}
    fn predict(&self, domain: DomainId) -> DomainLoadEstimate;

    /// Diagnostic breakdown (`l1_rho`, `bias_cores`, `pred_pelt_cores`) for dispatch telemetry.
    fn diagnostics(&self, domain: DomainId) -> DomainEstimatorDiag {
        DomainEstimatorDiag {
            l1_rho: self.predict(domain).effective_rho,
            bias_cores: 0.0,
            pred_pelt_cores: 0.0,
        }
    }

    fn estimator_name(&self) -> &'static str {
        "custom"
    }

    /// Optional latest `(pelt_util, pelt_runnable)` for dispatch telemetry.
    fn latest_pelt(&self, _domain: DomainId) -> (Option<f64>, Option<f64>) {
        (None, None)
    }

    /// Optional total active invocations + active cold boots across all domains.
