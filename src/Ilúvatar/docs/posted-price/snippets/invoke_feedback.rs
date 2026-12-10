// iluvatar_worker_library/src/services/invocation/cpu_q_invoke.rs:L575-L665
    EventualItem::Now(n) => {
        // Warm hit: container is now removed from the idle pool; release pending warm claim
        // and cancel any speculative boot reservation immediately.
        if let Some(lc) = lifecycle.as_mut() {
            if let Some(mut wg) = lc.warm_claim_guard.take() {
                wg.finish_now();
            }
            if let Some(mut bg) = lc.boot_guard.take() {
                bg.finish_now();
                if self
                    .posted_price
                    .as_ref()
                    .is_some_and(|pp| pp.pooled_cold_admission_enabled())
                {
                    self.signal.notify_one();
                }
            }
        }
        n
    },
};
let ctr_lock = match acquire_result {
    Ok(lock) => lock,
    Err(error) => {
        drop(lifecycle);
        drop(permit);
        self.signal.notify_one();
        return Err(error);
    },
};

// Touchpoint 3: Update container's app-level `last_domain` and BPF cgroup assignment map.
ctr_lock.container.set_last_domain(Some(actual_domain));
let (s_i_ms, w_0) = lifecycle
    .as_ref()
    .map(|lc| (Some(lc.s_i_ms), Some(lc.w_0)))
    .unwrap_or((None, None));
if let Err(error) = self.cpu.cgroup_assigned_to_function(
    ctr_lock.container.cgroup_id(),
    &item.tid,
    item.registration.clone(),
    Some(actual_domain),
    s_i_ms,
    w_0,
) {
    drop(ctr_lock);
    drop(lifecycle);
    drop(permit);
    self.signal.notify_one();
    return Err(error);
}
if self
    .invocation_config
    .posted_price_config()
    .is_some_and(|c| c.eevdf_nice_hints.unwrap_or(false))
{
    let est_ms = s_i_ms.filter(|v| v.is_finite() && *v > 0.0).unwrap_or_else(|| {
        let warm_s = self.cmap.get(
            &item.registration.fqdn,
            Chars::CpuWarmTime,
            iluvatar_library::char_map::Value::Avg,
        );
        let exec_s = self.cmap.get(
            &item.registration.fqdn,
            Chars::CpuExecTime,
            iluvatar_library::char_map::Value::Avg,
        );
        let dur_s = if warm_s.is_finite() && warm_s > 0.0 {
            warm_s
        } else if exec_s.is_finite() && exec_s > 0.0 {
            exec_s
        } else {
            0.050
        };
        dur_s * 1000.0
    });
    if let Err(error) = self.cpu.set_cgroup_eevdf_priority(
        ctr_lock.container.cgroup_id(),
        est_ms,
        &item.registration.fqdn,
    ) {
        warn!(
            tid=%item.tid,
            fqdn=%item.registration.fqdn,
            cgroup_id=%ctr_lock.container.cgroup_id(),
            error=%error,
            "[eevdf_nice] failed to apply priority hints"
        );
    }
}

