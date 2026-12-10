// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L987-L1028
    fn domain_counts(&self, domain: DomainId) -> (u32, u32) {
        self.l1.domain_counts(domain)
    }
}

// ============================================================================
// Stage B: Pure Narrow-Waist Unit Pricer (`domain_cpu_price`)
// ============================================================================

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct DomainUnitPrice {
    /// Unit self-slowdown factor (>= 0.0, strictly increasing in `effective_rho`).
    pub sigma_d: f64,
    /// Marginal co-runner externality rate per unit CPU time (`weight` units).
    pub p_d: f64,
}

/// Pure narrow-waist CPU pricer with zero Iluvatar state.
///
/// - `sigma_d(rho) = 0.12 * rho + 0.88 * rho^4`: strictly increasing from `0.0` at `rho = 0.0`
///   with no flat zero dead zone, reaching `1.0` at `rho = 1.0` and rising superlinearly above `1.0`.
/// - `phi(rho) = (1 / C_d) * d(sigma_d)/d(rho) = (0.12 + 3.52 * rho^3) / C_d`: marginal slowdown
///   rate inflicted per co-runner unit time, rising superlinearly as `effective_rho -> 1.0+`.
/// - `p_d = active_weight * phi(rho)`.
pub fn domain_cpu_price(est: DomainLoadEstimate, cores_per_domain: f64) -> DomainUnitPrice {
    let rho = if est.effective_rho.is_finite() {
        est.effective_rho.max(0.0)
    } else {
        0.0
    };
    let c = if cores_per_domain.is_finite() {
        cores_per_domain.max(1.0)
    } else {
        1.0
    };
    let active_w = if est.active_weight.is_finite() {
        est.active_weight.max(0.0)
    } else {
        0.0
    };

    let rho2 = rho * rho;
