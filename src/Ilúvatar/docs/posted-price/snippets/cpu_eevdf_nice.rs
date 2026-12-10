// iluvatar_worker_library/src/services/resources/cpu.rs:L356-L426
/// Map function service time `s_i_ms` to Linux EEVDF `(nice, cpu.weight)` pair.
/// `cpu.weight` (cgroup v2, 1..=10000, default 100) governs inter-container EEVDF
/// scheduling under `CONFIG_FAIR_GROUP_SCHED`, while `nice` governs intra-cgroup threads.
fn eevdf_priority_for_service_ms(s_i_ms: f64) -> (i32, u32) {
    if s_i_ms <= 10.0 {
        (-10, 932) // ~9.3x default weight (Linux prio_to_weight[-10] = 9548 / 1024 * 100)
    } else if s_i_ms <= 90.0 {
        (0, 100)
    } else if s_i_ms <= 180.0 {
        (5, 33) // Linux prio_to_weight[+5] = 335 / 1024 * 100
    } else {
        (10, 11) // Linux prio_to_weight[+10] = 110 / 1024 * 100
    }
}

/// Apply EEVDF cgroup `cpu.weight` and thread `nice` hints once per container cgroup
/// when running on stock EEVDF (`fineloadbalancing = None`).
pub fn set_cgroup_eevdf_priority(&self, cgroup_id: &str, s_i_ms: f64, fqdn: &str) -> Result<()> {
    if is_simulation() || self.fineloadbalancing.is_some() || self.nice_applied_cgroups.contains(cgroup_id) {
        return Ok(());
    }

    let (nice, cpu_weight) = Self::eevdf_priority_for_service_ms(s_i_ms);
    let threads_file = Self::cgroup_threads_file(cgroup_id)?;
    let cgroup_dir = threads_file
        .parent()
        .ok_or_else(|| anyhow::anyhow!("No parent directory for {}", threads_file.display()))?;

    // 1. Set cgroup v2 cpu.weight for inter-container EEVDF scheduling.
    let weight_file = cgroup_dir.join("cpu.weight");
    let weight_set = if weight_file.is_file() {
        std::fs::write(&weight_file, format!("{}\n", cpu_weight))
            .with_context(|| format!("Failed to write {} to {}", cpu_weight, weight_file.display()))?;
        true
    } else {
        false
    };

    // 2. Set thread-level nice via setpriority(PRIO_PROCESS, tid, nice).
    let threads =
        read_to_string(&threads_file).with_context(|| format!("Failed to read {}", threads_file.display()))?;
    let mut updated = 0usize;
    for thread_id in threads.lines() {
        let thread_id = thread_id
            .parse::<libc::pid_t>()
            .with_context(|| format!("Invalid thread ID '{}' in {}", thread_id, threads_file.display()))?;
        let result = unsafe { libc::setpriority(libc::PRIO_PROCESS, thread_id as libc::id_t, nice) };
        if result != 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                continue;
            }
            return Err(error)
                .with_context(|| format!("Failed to set nice={} for thread {}", nice, thread_id));
        }
        updated += 1;
    }

    self.nice_applied_cgroups.insert(cgroup_id.to_string());
    debug!(
        fqdn=%fqdn,
        cgroup_id=%cgroup_id,
        s_i_ms=s_i_ms,
        nice=nice,
        cpu_weight=cpu_weight,
        weight_set=weight_set,
        threads=updated,
        "[eevdf_nice] applied container priority hints"
    );
    Ok(())
}
