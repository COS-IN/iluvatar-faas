// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L2235-L2371
                .then_with(|| warm_avail_b.cmp(&warm_avail_a))
                .then_with(|| OrderedFloat(ea.effective_rho).cmp(&OrderedFloat(eb.effective_rho)))
                .then_with(|| OrderedFloat(ea.active_weight).cmp(&OrderedFloat(eb.active_weight)))
                .then_with(|| wb.cmp(wa))
                .then_with(|| tie_a.cmp(&tie_b))
        } else {
            sb.cmp(sa)
                .then_with(|| warm_avail_b.cmp(&warm_avail_a))
                .then_with(|| OrderedFloat(ea.effective_rho).cmp(&OrderedFloat(eb.effective_rho)))
                .then_with(|| OrderedFloat(ea.active_weight).cmp(&OrderedFloat(eb.active_weight)))
                .then_with(|| wb.cmp(wa))
                .then_with(|| tie_a.cmp(&tie_b))
        }
    });
    entries.into_iter().map(|(d, _, _, _)| d).collect()
}

/// Evaluate `P_i(d)` across all `d in 0..num_domains` under a brief read lock on `estimator`,
/// returning `(ranked_domains, snapshot)`.
pub fn rank_domains_for_dispatch(&self, fqdn: &str) -> (Vec<DomainId>, DispatchPriceSnapshot) {
    let (cont_snap, warm_domains) = self.container_snapshot(fqdn);
    let active_boots = self.booting_by_fqdn.read().get(fqdn).copied().unwrap_or(0);
    self.rank_domains_inner(
        fqdn,
        cont_snap.has_idle,
        cont_snap.has_unplaced_idle,
        cont_snap.total_containers + active_boots as usize,
        &warm_domains,
        None,
    )
}

/// Explicit state helper for unit testing Stage C domain ranking and locality-vs-spill.
pub fn rank_domains_with_state(
    &self,
    fqdn: &str,
    has_idle: bool,
    warm_domains: &[DomainId],
    existing_replicas: usize,
) -> (Vec<DomainId>, DispatchPriceSnapshot) {
    let has_unplaced_idle = has_idle && warm_domains.is_empty();
    self.rank_domains_inner(fqdn, has_idle, has_unplaced_idle, existing_replicas, warm_domains, None)
}

/// Explicit helper for unit testing pooled cold-start admission.
pub fn rank_domains_with_pooled_cold_benefit(
    &self,
    fqdn: &str,
    warm_domains: &[DomainId],
    existing_replicas: usize,
    pooled_benefit: f64,
) -> (Vec<DomainId>, DispatchPriceSnapshot) {
    self.rank_domains_inner(
        fqdn,
        false,
        false,
        existing_replicas,
        warm_domains,
        Some(pooled_benefit),
    )
}

fn rank_domains_inner(
    &self,
    fqdn: &str,
    has_idle: bool,
    has_unplaced_idle: bool,
    existing_replicas: usize,
    warm_domains: &[DomainId],
    pooled_benefit_override: Option<f64>,
) -> (Vec<DomainId>, DispatchPriceSnapshot) {
    let fn_stats = self.fn_stats(fqdn);
    let s_i = fn_stats.s_i_ms;
    let t_boot = fn_stats.t_boot_ms;
    let kappa_f = if self.online_sensitivity {
        fn_stats.kappa
    } else {
        DEFAULT_SENSITIVITY_KAPPA
    };
    let n = self.num_domains;
    let rr = (self.rr_counter.fetch_add(1, Ordering::Relaxed) as usize) % n;
    let is_cold = !has_idle;

    // Brief read lock on `estimator` ONLY; never held across `acquire_cores`.
    let (estimates, diags, pelt_vals, has_slots, total_activity) = {
        let est_guard = self.estimator.read();
        let mut ests = Vec::with_capacity(n);
        let mut dgs = Vec::with_capacity(n);
        let mut pelts = Vec::with_capacity(n);
        let mut slots = Vec::with_capacity(n);
        for d in 0..n {
            ests.push(est_guard.predict(d));
            dgs.push(est_guard.diagnostics(d));
            pelts.push(est_guard.latest_pelt(d));
            slots.push(est_guard.domain_counts(d).0 < self.domain_cores(d));
        }
        let activity = est_guard.total_active_activity();
        (ests, dgs, pelts, slots, activity)
    };

    let active_host_boots = total_activity.1;
    let host_boot_stretch = if self.pooled_cold_admission {
        1.0 + HOST_BOOT_CONTENTION_SLOPE * (active_host_boots as f64)
    } else {
        1.0
    };

    let mut candidates = Vec::with_capacity(n);
    for d in 0..n {
        let c_per_dom = self.domain_cores(d) as f64;
        let alpha_d = self.domain_slowdown(d);
        let est = estimates[d];
        let diag = diags[d];
        let pelt = pelt_vals[d];
        let unit = domain_cpu_price(est, c_per_dom);
        let mut boot_externality_cost = 0.0;
        let state_kind = if has_idle {
            if has_unplaced_idle || warm_domains.contains(&d) {
                InvocationStateKind::WarmLocal
            } else {
                InvocationStateKind::WarmRemote {
                    c_mig_ms: self.c_mig_ms,
                }
            }
        } else {
            let c_boot_ms = t_boot * (1.0 + BOOT_CONGESTION_FACTOR * unit.sigma_d) * host_boot_stretch;
            // First replica unlocks warm execution (`Gamma_create = C_boot(d)`);
            // scale-out replicas credit baseline isolated `T_boot`, leaving congestion stretch.
            let gamma_create_ms = if existing_replicas == 0 {
                c_boot_ms
            } else {
                if self.pooled_cold_admission {
                    // Scale-out cold boot incurs domain congestion externality over `c_boot_ms`.
                    boot_externality_cost = unit.p_d * c_boot_ms * alpha_d;
                }
                t_boot
            };
