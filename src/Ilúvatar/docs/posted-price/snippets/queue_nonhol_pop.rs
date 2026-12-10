// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L2425-L2515
    let best_speed_diff = best.w_0 * (best_alpha - 1.0) * best.s_i_ms;
    let host_idle = total_activity.0 == 0 && total_activity.1 == 0;
    let cold_admitted = !is_cold || (best.total_price - best_speed_diff) <= best.benefit_b_i || host_idle;

    let snapshot = DispatchPriceSnapshot {
        ranked_first: best.domain,
        s_i_ms: best.s_i_ms,
        w_0: best.w_0,
        benefit_b_i: best.benefit_b_i,
        is_cold,
        cold_admitted,
        candidates,
    };
    (ranked_domains, snapshot)
}

/// Dispatch-time routing entry point: returns `(ranked_domains, Option<DispatchPriceSnapshot>)`.
/// Warm express-lane invocations (`s_i < 2.0 ms`) use `rank_domains_express` (`snapshot = None`);
/// all other invocations use `rank_domains_for_dispatch`.
pub fn rank_for_item(
    &self,
    item: &Arc<EnqueuedInvocation>,
) -> (Vec<DomainId>, Option<DispatchPriceSnapshot>) {
    let fqdn = &item.registration.fqdn;
    let (cont_snap, warm_domains) = self.container_snapshot(fqdn);
    let s_i = self.fn_stats(fqdn).s_i_ms;
    if cont_snap.has_idle && s_i < EXPRESS_LANE_MAX_S_I_MS {
        let ranked = self.rank_domains_express_with_warm(&warm_domains);
        return (ranked, None);
    }
    let active_boots = self.booting_by_fqdn.read().get(fqdn).copied().unwrap_or(0);
    let pooled_benefit = if self.pooled_cold_admission && !cont_snap.has_idle {
        let now = Instant::now();
        let item_wait_s = self
            .telemetry
            .lock()
            .invocation_starts
            .get(&item.tid)
            .map(|t| now.saturating_duration_since(*t).as_secs_f64())
            .unwrap_or(0.0);
        let q = self.queue.lock();
        if let Some(deque) = q.by_fqdn.get(fqdn) {
            Some(self.pooled_cold_benefit_for_entries(
                fqdn,
                deque,
                now,
                active_boots,
                Some(item_wait_s),
            ))
        } else {
            let s_i = self.fn_stats(fqdn).s_i_ms;
            let w_item = self.effective_queue_priority(fqdn, item_wait_s);
            Some((w_item * s_i) / (1.0 + active_boots as f64))
        }
    } else {
        None
    };
    let (ranked, snapshot) = self.rank_domains_inner(
        fqdn,
        cont_snap.has_idle,
        cont_snap.has_unplaced_idle,
        cont_snap.total_containers + active_boots as usize,
        &warm_domains,
        pooled_benefit,
    );
    (ranked, Some(snapshot))
}

fn is_fqdn_dispatchable(
    &self,
    fqdn: &str,
    deque: &VecDeque<QueuedEntry>,
    now: Instant,
) -> bool {
    let (cont_snap, warm_domains) = self.container_snapshot(fqdn);
    if cont_snap.has_idle {
        return true;
    }
    let active_boots = self.booting_by_fqdn.read().get(fqdn).copied().unwrap_or(0);
    let pooled_benefit = if self.pooled_cold_admission {
        Some(self.pooled_cold_benefit_for_entries(fqdn, deque, now, active_boots, None))
    } else {
        None
    };
    let (_, snap) = self.rank_domains_inner(
        fqdn,
        false,
        false,
        cont_snap.total_containers + active_boots as usize,
        &warm_domains,
        pooled_benefit,
