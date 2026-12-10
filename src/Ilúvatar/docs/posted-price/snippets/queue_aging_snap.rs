// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L1786-L1833
        if *cnt == 0 {
            claims.remove(fqdn);
        }
    }
}

/// Pooled cold-boot benefit across waiting invocations `Q_f`:
/// `B_pool(f) = (sum_{k in Q_f} w_k * s_i) / (1.0 + m_f)`,
/// where `w_k` includes queue aging beyond `aging_grace_sec` and `m_f` is `inflight_cold_boots[f]`.
fn pooled_cold_benefit_for_entries(
    &self,
    fqdn: &str,
    deque: &VecDeque<QueuedEntry>,
    now: Instant,
    inflight_boots: u32,
    extra_wait_s: Option<f64>,
) -> f64 {
    let s_i = self.fn_stats(fqdn).s_i_ms;
    let mut raw_benefit = 0.0;
    for entry in deque {
        let wait_s = now.saturating_duration_since(entry.enqueued_at).as_secs_f64();
        raw_benefit += self.effective_queue_priority(fqdn, wait_s) * s_i;
    }
    if let Some(w_s) = extra_wait_s {
        raw_benefit += self.effective_queue_priority(fqdn, w_s) * s_i;
    }
    raw_benefit / (1.0 + inflight_boots as f64)
}

fn now_ms(&self) -> f64 {
    self.start_instant.elapsed().as_secs_f64() * 1000.0
}

fn fn_stats(&self, fqdn: &str) -> FnStats {
    if let Some(stats) = self.fn_state.read().get(fqdn).copied() {
        return stats;
    }
    // Note: WorkerCharMap stores CpuWarmTime / CpuExecTime / CpuColdTime in SECONDS.
    let cmap_warm_ms = self.cmap.get_avg(fqdn, Chars::CpuWarmTime) * 1000.0;
    let cmap_exec_ms = self.cmap.get_avg(fqdn, Chars::CpuExecTime) * 1000.0;
    let cmap_cold_ms = self.cmap.get_avg(fqdn, Chars::CpuColdTime) * 1000.0;

    let s_i_ms = if cmap_warm_ms.is_finite() && cmap_warm_ms > 0.0 {
        cmap_warm_ms.max(MIN_S_I_MS)
    } else if cmap_exec_ms.is_finite() && cmap_exec_ms > 0.0 {
        cmap_exec_ms.max(MIN_S_I_MS)
    } else {
        DEFAULT_S_I_MS
