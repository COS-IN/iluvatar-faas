// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L1129-L1184
    }
    let exp = if gamma.is_finite() { gamma.clamp(0.0, 2.0) } else { DEFAULT_SPEED_SLOWDOWN_EXPONENT };
    let slowdowns = freqs_khz
        .iter()
        .map(|f| f.map(|v| (f_max / v).powf(exp).max(1.0)).unwrap_or(1.0))
        .collect();
    (slowdowns, freqs_khz)
}

/// Evaluate the unified SMC welfare price `P_i(d)` on candidate domain `d` (homogeneous speed = 1.0).
/// All cost and benefit terms share identical `weight * time` (`ms^(1 - beta)`) welfare units.
pub fn invocation_price(
    domain: DomainId,
    s_i_ms: f64,
    beta: f64,
    est: DomainLoadEstimate,
    pelt: (Option<f64>, Option<f64>),
    cores_per_domain: f64,
    state_kind: InvocationStateKind,
) -> InvocationDomainPrice {
    invocation_price_with_speed(domain, s_i_ms, beta, est, pelt, cores_per_domain, state_kind, 1.0)
}

/// Evaluate `P_i(d)` accounting for domain execution slowdown factor `speed_alpha = (f_max / f_d)^gamma >= 1.0`
/// and function-specific contention sensitivity `kappa_f` (`sigma_{f,d} = kappa_f * sigma_d(rho)`).
pub fn invocation_price_with_speed(
    domain: DomainId,
    s_i_ms: f64,
    beta: f64,
    est: DomainLoadEstimate,
    pelt: (Option<f64>, Option<f64>),
    cores_per_domain: f64,
    state_kind: InvocationStateKind,
    speed_alpha: f64,
) -> InvocationDomainPrice {
    invocation_price_with_speed_and_sensitivity(
        domain,
        s_i_ms,
        beta,
        est,
        pelt,
        cores_per_domain,
        state_kind,
        speed_alpha,
        DEFAULT_SENSITIVITY_KAPPA,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn invocation_price_with_speed_and_sensitivity(
    domain: DomainId,
    s_i_ms: f64,
    beta: f64,
    est: DomainLoadEstimate,
    pelt: (Option<f64>, Option<f64>),
    cores_per_domain: f64,
