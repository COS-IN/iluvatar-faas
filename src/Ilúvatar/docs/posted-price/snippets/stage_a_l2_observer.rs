// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L798-L908
        low_contention_rho,
        pelt_half_life_ms,
        k_p,
        k_b,
        bias_clamp_cores,
        start_now,
    )
}

/// Predict step using the previous cgroup-resident `cgroup_load_cores[d]` BEFORE mutating `l1`.
/// Pre-cgroup Docker cold boots run in the host cgroup until `boot_end` / `cgroup_assigned_to_function`,
/// so excluding them from `p_hat` prevents false negative `b_hat` spikes during cold starts
/// while `predict(d)` still includes `active_boots * u_boot` in `L_hat_d`.
pub fn advance_time(&mut self, domain: DomainId, now: Instant) {
    let l_cgrp_prev = self.l1.cgroup_load_cores(domain);
    let Some(obs) = self.obs_slots.get_mut(domain) else {
        return;
    };
    let dt_ms = (now.saturating_duration_since(obs.last_ts).as_secs_f64() * 1000.0)
        .clamp(0.0, MAX_OBSERVER_DT_MS);
    if dt_ms > 0.0 {
        let gamma = 2.0_f64.powf(-dt_ms / self.pelt_half_life_ms);
        let input_load = (l_cgrp_prev + obs.b_hat).max(0.0);
        obs.p_hat = gamma * obs.p_hat + (1.0 - gamma) * input_load;
    }
    obs.last_ts = now;
}

pub fn on_dispatch_at(&mut self, domain: DomainId, fqdn: &str, weight: f64, now: Instant) -> f64 {
    self.advance_time(domain, now);
    self.l1.on_dispatch(domain, fqdn, weight)
}

pub fn on_complete_at(
    &mut self,
    domain: DomainId,
    fqdn: &str,
    weight: f64,
    footprint_used: f64,
    now: Instant,
) {
    self.advance_time(domain, now);
    self.l1.on_complete(domain, fqdn, weight, footprint_used);
}

pub fn on_boot_start_at(&mut self, domain: DomainId, fqdn: &str, now: Instant) {
    self.on_boot_start_with_footprint_at(domain, fqdn, 0.0, now);
}

pub fn on_boot_end_at(&mut self, domain: DomainId, fqdn: &str, now: Instant) {
    self.on_boot_end_with_footprint_at(domain, fqdn, 0.0, now);
}

pub fn on_boot_start_with_footprint_at(
    &mut self,
    domain: DomainId,
    fqdn: &str,
    pending_footprint: f64,
    now: Instant,
) {
    self.advance_time(domain, now);
    self.l1.on_boot_start_with_footprint(domain, fqdn, pending_footprint);
}

pub fn on_boot_end_with_footprint_at(
    &mut self,
    domain: DomainId,
    fqdn: &str,
    pending_footprint: f64,
    now: Instant,
) {
    self.advance_time(domain, now);
    self.l1.on_boot_end_with_footprint(domain, fqdn, pending_footprint);
}

pub fn on_pelt_sample_at(
    &mut self,
    domain: DomainId,
    pelt_util: f64,
    pelt_runnable: f64,
    now: Instant,
) {
    self.advance_time(domain, now);
    self.l1.on_pelt_sample(domain, pelt_util, pelt_runnable);
    if !pelt_util.is_finite() {
        return;
    }
    let c = self.l1.domain_cores(domain);
    // `pelt_util` is normalized to `[0.0, 1.0]` per domain -> convert to core-units `y_d`.
    let y_d = c * pelt_util.max(0.0);
    let l_cgrp_now = self.l1.cgroup_load_cores(domain);
    let (_, active_boots) = self.l1.domain_counts(domain);
    if let Some(obs) = self.obs_slots.get_mut(domain) {
        let e_d = y_d - obs.p_hat;
        obs.p_hat = (obs.p_hat + self.k_p * e_d).clamp(0.0, 2.0 * c);
        if !(active_boots > 0 && e_d < 0.0) {
            let clamp_c = self.bias_clamp_cores.min(c);
            obs.b_hat = (obs.b_hat + self.k_b * e_d).clamp(-clamp_c, clamp_c);
        }
        if l_cgrp_now == 0.0 && y_d < 0.05 {
            obs.b_hat *= 0.9;
        }
    }
}

pub fn bias_cores(&self, domain: DomainId) -> f64 {
    self.obs_slots.get(domain).map(|o| o.b_hat).unwrap_or(0.0)
}

pub fn pred_pelt_cores(&self, domain: DomainId) -> f64 {
    self.obs_slots.get(domain).map(|o| o.p_hat).unwrap_or(0.0)
