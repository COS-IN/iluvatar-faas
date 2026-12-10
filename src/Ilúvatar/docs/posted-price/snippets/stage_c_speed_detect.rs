// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L1077-L1127
    pub benefit_b_i: f64,
    pub private_cost: f64,
    pub externality_cost: f64,
    pub state_cost: f64,
    pub total_price: f64,
    pub toll_to_benefit: f64,
    pub state_kind: InvocationStateKind,
}

const DEFAULT_SPEED_SLOWDOWN_EXPONENT: f64 = 0.5;

/// Read per-domain average max CPU frequency (kHz) from sysfs and convert to damped relative
/// slowdown factors `alpha_d = (f_max / f_d)^gamma >= 1.0`. Returns all `1.0`s if frequencies are
/// unavailable or uniform within 2%.
fn detect_domain_slowdown_factors(
    flb: &crate::services::resources::fineloadbalancing::FineLoadBalancingStruct,
    num_domains: usize,
    gamma: f64,
) -> (Vec<f64>, Vec<Option<f64>>) {
    let groups = &flb.config.preallocated_groups.groups;
    if groups.len() != num_domains || num_domains <= 1 {
        return (vec![1.0; num_domains.max(1)], vec![None; num_domains.max(1)]);
    }

    let mut freqs_khz: Vec<Option<f64>> = Vec::with_capacity(num_domains);
    for group in groups {
        let mut sum = 0.0;
        let mut cnt = 0usize;
        for &cpu in &group.cores {
            let scaling_path = format!("/sys/devices/system/cpu/cpu{}/cpufreq/scaling_max_freq", cpu);
            let info_path = format!("/sys/devices/system/cpu/cpu{}/cpufreq/cpuinfo_max_freq", cpu);
            let raw = std::fs::read_to_string(&scaling_path)
                .ok()
                .or_else(|| std::fs::read_to_string(&info_path).ok());
            if let Some(val) = raw.and_then(|s| s.trim().parse::<f64>().ok()) {
                if val.is_finite() && val > 0.0 {
                    sum += val;
                    cnt += 1;
                }
            }
        }
        freqs_khz.push((cnt > 0).then(|| sum / cnt as f64));
    }

    let known: Vec<f64> = freqs_khz.iter().filter_map(|&v| v).collect();
    if known.len() < num_domains {
        return (vec![1.0; num_domains], freqs_khz);
    }
    let f_max = known.iter().copied().fold(0.0_f64, f64::max);
    let f_min = known.iter().copied().fold(f64::INFINITY, f64::min);
    if f_max <= 0.0 || f_min <= 0.0 || (f_max / f_min) <= 1.02 {
