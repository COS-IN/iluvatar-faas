// iluvatar_worker_library/src/services/invocation/cpu_q_invoke.rs:L687-L730
self.running.fetch_sub(1, Ordering::Relaxed);
self.cpu
    .cgroup_released_for_function(ctr_lock.container.cgroup_id(), &item.tid, item.registration.clone());

let exec_end_rho = self
    .posted_price
    .as_ref()
    .map(|pp| pp.predict_domain(actual_domain).effective_rho)
    .unwrap_or(0.0);
let dispatch_rho = lifecycle.as_ref().map(|lc| lc.dispatch_rho).unwrap_or(0.0);
if let Some(mut lc) = lifecycle.take() {
    lc.dispatch_guard.complete_now();
}
if let Some(pp) = &self.posted_price {
    if let Ok((_, _, _, _, cpu_util_pct)) = &result {
        if *cpu_util_pct > 0
            || ctr_lock.container.container_type() == iluvatar_library::types::Isolation::DOCKER
        {
            let cpu_util_cores = (*cpu_util_pct as f64 / 100.0)
                .clamp(0.05, pp.domain_cores(actual_domain) as f64);
            pp.on_util_sample(
                actual_domain,
                &item.registration.fqdn,
                cpu_util_cores,
                dispatch_rho.max(exec_end_rho),
            );
        }
    }
    let wall_exec_ms = now().duration_since(start).as_secs_f64() * 1000.0;
    let is_cold = matches!(result, Ok((_, _, _, ContainerState::Cold, _)));
    let obs_rho = 0.5 * (dispatch_rho + exec_end_rho);
    pp.record_execution_observation_with_rho(
        actual_domain,
        &item.registration.fqdn,
        wall_exec_ms,
        is_cold,
        exec_ms,
        obs_rho,
    );
}

// Return container to warm pool before releasing CPU permit and waking monitor_queue.
drop(ctr_lock);
drop(permit);
