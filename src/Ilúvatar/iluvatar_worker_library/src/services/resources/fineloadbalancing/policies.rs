//! New fine grained load balancing policies.
//!
//! Keep new policy implementations here, separate from the established
//! implementations in `legacy`.

use super::{FineLoadBalancingStruct, FineLoadBalancingWeak, LoadBalancingPolicyTrait};
use crate::services::registration::RegisteredFunction;
use crate::worker_api::worker_config::FineLoadBalancingConfig;
use iluvatar_finesched::SchedGroupID;
use iluvatar_library::char_map::{Chars, Value};
use iluvatar_library::transaction::TransactionId;
use ordered_float::OrderedFloat;
use rand::Rng;
use std::sync::Arc;
use tracing::debug;

const DEFAULT_FIFO_SIZE_LIMIT_MS: f64 = 100.0;

/// Middleware-style size-based FIFO + CFS tiering (`size_fifo_cfs` / `sizebucketassign`):
/// - Short functions (`est_ms <= t_lim_ms`) route to FIFO FineSched domains (`group.fifo != 0`).
/// - Long functions (`est_ms > t_lim_ms`) route to CFS/vtime FineSched domains (`group.fifo == 0`).
/// Uses least-loaded selection across domains within the chosen tier.
pub struct SizeFifoCfs {
    fineloadbalancing: FineLoadBalancingWeak,
    t_lim_ms: f64,
    fifo_domains: Vec<usize>,
    cfs_domains: Vec<usize>,
}

impl SizeFifoCfs {
    pub fn threshold_ms(config: &FineLoadBalancingConfig) -> f64 {
        config
            .e2e_buckets
            .first()
            .copied()
            .filter(|&v| v > 0)
            .map_or(DEFAULT_FIFO_SIZE_LIMIT_MS, |v| v as f64)
    }

    pub fn new(fineloadbalancing: FineLoadBalancingWeak, config: &FineLoadBalancingConfig) -> Self {
        let mut fifo_domains = Vec::new();
        let mut cfs_domains = Vec::new();
        for (idx, group) in config.preallocated_groups.groups.iter().enumerate() {
            if group.fifo != 0 {
                fifo_domains.push(idx);
            } else {
                cfs_domains.push(idx);
            }
        }
        Self {
            fineloadbalancing,
            t_lim_ms: Self::threshold_ms(config),
            fifo_domains,
            cfs_domains,
        }
    }

    fn estimated_duration_ms(flb: &FineLoadBalancingStruct, fqdn: &str) -> f64 {
        for ch in [Chars::CpuWarmTime, Chars::CpuExecTime, Chars::CpuPreWarmTime] {
            let secs = flb.cmap.get(fqdn, ch, Value::Avg);
            if secs.is_finite() && secs > 0.0 {
                return secs * 1000.0;
            }
        }
        0.0
    }
}

impl LoadBalancingPolicyTrait for SizeFifoCfs {
    fn assign_domain_to_function_request(
        &self,
        tid: &TransactionId,
        reg: Arc<RegisteredFunction>,
    ) -> Option<SchedGroupID> {
        let flb = self.fineloadbalancing.upgrade()?;
        let domains = flb.system_domains.immutable_clone();
        if domains.is_empty() {
            return None;
        }

        let est_ms = Self::estimated_duration_ms(&flb, &reg.fqdn);
        let is_short = est_ms <= self.t_lim_ms;
        let tier_candidates: &[usize] = if is_short && !self.fifo_domains.is_empty() {
            &self.fifo_domains
        } else if !is_short && !self.cfs_domains.is_empty() {
            &self.cfs_domains
        } else if !self.fifo_domains.is_empty() {
            &self.fifo_domains
        } else {
            &self.cfs_domains
        };

        let fallback_all: Vec<usize>;
        let candidates: &[usize] = if tier_candidates.is_empty() {
            fallback_all = (0..domains.len()).collect();
            &fallback_all
        } else {
            tier_candidates
        };

        let k = candidates.len();
        let start = rand::rng().random_range(0..k);
        let mut best_idx = candidates[start];
        let mut best_key: Option<(bool, OrderedFloat<f64>, OrderedFloat<f64>)> = None;

        for offset in 0..k {
            let dom_idx = candidates[(start + offset) % k];
            let Some(domain) = domains.get(dom_idx) else {
                continue;
            };
            let used = domain.used_cores();
            let cap = domain.assigned_cores.max(1);
            let has_slot = used.saturating_add(reg.cpus) <= cap;
            let used_ratio = used as f64 / (cap as f64);
            let pelt = flb
                .domain_pelt_like_utilization_percent(domain.schedgroup_id())
                .ok()
                .flatten()
                .filter(|v| v.is_finite());
            let key = (
                !has_slot,
                OrderedFloat(used_ratio),
                OrderedFloat(pelt.unwrap_or(f64::INFINITY)),
            );
            if best_key.map_or(true, |bk| key < bk) {
                best_idx = dom_idx;
                best_key = Some(key);
            }
        }

        let selected = &domains[best_idx];
        selected.acquire_cores_oc(reg.cpus);
        debug!(
            tid = %tid,
            fqdn = %reg.fqdn,
            est_ms,
            t_lim_ms = self.t_lim_ms,
            tier = if is_short { "fifo" } else { "cfs" },
            selected_domain = %selected.schedgroup_id(),
            lbpolicy = "size_fifo_cfs",
            "[finesched] selected FIFO/CFS domain by function size"
        );
        Some(selected.schedgroup_id())
    }

    fn invoke_is_complete(&self, _cgroup_id: &str, tid: &TransactionId, reg: Arc<RegisteredFunction>) {
        self.release_domain(tid, reg);
    }

    fn release_domain(&self, tid: &TransactionId, reg: Arc<RegisteredFunction>) {
        let Some(flb) = self.fineloadbalancing.upgrade() else {
            return;
        };
        let Some(domain_id) = flb.stats.tid_map.get(tid).map(|e| *e) else {
            return;
        };
        if let Some(domain) = flb.system_domains.immutable_clone().get(domain_id as usize) {
            domain.return_cpus_and_release(reg.cpus);
        }
    }

    fn move_reservation(&self, reg: &RegisteredFunction, from: SchedGroupID, to: SchedGroupID) -> bool {
        let Some(flb) = self.fineloadbalancing.upgrade() else {
            return false;
        };
        let domains = flb.system_domains.immutable_clone();
        let (Some(source), Some(target)) = (domains.get(from as usize), domains.get(to as usize)) else {
            return false;
        };
        source.return_cpus_and_release(reg.cpus);
        target.acquire_cores_oc(reg.cpus);
        true
    }
}
