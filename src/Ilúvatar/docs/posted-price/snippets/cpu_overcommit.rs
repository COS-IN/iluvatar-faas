// iluvatar_worker_library/src/services/resources/cpu.rs:L542-L571
let selected_domain: Option<SchedGroupID> = if ranked_domains.is_empty() {
    fineloadbalancing
        .lbpolicy
        .assign_domain_to_function_request(tid, reg.clone())
} else {
    let mut chosen = None;
    for &cand in ranked_domains {
        if let Some(domain) = domains.get(cand) {
            if domain.try_acquire_cores(reg.cpus) {
                chosen = Some(domain.schedgroup_id());
                break;
            }
        }
    }
    if chosen.is_none() {
        let total_assigned: u32 = domains.iter().map(|d| d.assigned_cores).sum();
        if self.cores > total_assigned as f64 {
            for &cand in ranked_domains {
                if let Some(domain) = domains.get(cand) {
                    if domain.acquire_cores_overcommit(reg.cpus) {
                        chosen = Some(domain.schedgroup_id());
                        break;
                    }
                }
            }
        }
    }
    chosen
};

