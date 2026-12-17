//! CIDRE (ASPLOS '25) Part 1: Conditional Speculative Scaling (CSS).
//!
//! Policy-level baseline implementing delayed-warm-start vs. cold-start admission
//! (Algorithm 1). Strictly per-function and host-load blind: never reads domain
//! utilization `rho_d`, active weight `W_d`, marginal price `p_d`, or cross-function
//! priority weights when making the cold-start scaling decision.

use super::{EnqueuedInvocation, InvokerCpuQueuePolicy};
use crate::services::containers::containermanager::ContainerManager;
use anyhow::Result;
use iluvatar_library::char_map::{Chars, WorkerCharMap};
use ordered_float::OrderedFloat;
use parking_lot::{Mutex, RwLock};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Instant;
use tracing::{debug, info};

const DEFAULT_S_F_MS: f64 = 10.0;
const DEFAULT_T_COLD_F_MS: f64 = 200.0;
const MIN_S_F_MS: f64 = 0.05;
const MIN_T_COLD_F_MS: f64 = 1.0;
const SRPT_BETA: f64 = 0.5;
const AGING_GRACE_SEC: f64 = 1.5;
const AGING_ALPHA: f64 = 0.5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CidreQueueMode {
    Fcfs,
    Srpt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CssDecision {
    DelayedWarm,
    ColdStart,
}

/// Pure CIDRE Part 1 (Conditional Speculative Scaling) decision rule.
///
/// Strictly per-function and host-load blind:
/// - `m_f`: busy warm containers of `f`
/// - `b_f`: in-flight cold boots of `f`
/// - `q_f`: invocations of `f` ahead of the newest queued arrival (`deque.len() - 1`)
/// - `s_f_ms`: estimated warm execution time of `f` (ms)
/// - `t_cold_f_ms`: estimated cold-start init latency excluding `s_f` (ms)
/// - `t_boot_rem_min_ms`: earliest remaining boot time among in-flight boots (fallback `0.5 * t_cold_f_ms`)
///
/// Returns `(CssDecision, t_q_ms)`.
pub fn css_decide(
    m_f: usize,
    b_f: usize,
    q_f: usize,
    s_f_ms: f64,
    t_cold_f_ms: f64,
    t_boot_rem_min_ms: Option<f64>,
) -> (CssDecision, f64) {
    let s_f = if s_f_ms.is_finite() {
        s_f_ms.max(MIN_S_F_MS)
    } else {
        DEFAULT_S_F_MS
    };
    let t_cold = if t_cold_f_ms.is_finite() {
        t_cold_f_ms.max(MIN_T_COLD_F_MS)
    } else {
        DEFAULT_T_COLD_F_MS
    };

    if m_f == 0 && b_f == 0 {
        return (CssDecision::ColdStart, f64::INFINITY);
    }

    let t_q = if m_f > 0 {
        ((q_f as f64) + 0.5) * s_f / (m_f as f64)
    } else {
        let rem = t_boot_rem_min_ms
            .filter(|v| v.is_finite())
            .unwrap_or(0.5 * t_cold)
            .max(0.0);
        rem + ((q_f as f64) / (b_f as f64)) * s_f
    };

    if t_q < t_cold {
        (CssDecision::DelayedWarm, t_q)
    } else {
        (CssDecision::ColdStart, t_q)
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct CidreCountersSnapshot {
    pub delayed_warm_decisions: u64,
    pub cold_trigger_decisions: u64,
    pub warm_hits: u64,
    pub peak_concurrent_boots: u64,
}

#[derive(Clone)]
struct QueuedEntry {
    item: Arc<EnqueuedInvocation>,
    enqueued_at: Instant,
    seq: u64,
    delay_counted: bool,
}

struct CidreQueueState {
    by_fqdn: HashMap<String, VecDeque<QueuedEntry>>,
    total_len: usize,
    next_seq: u64,
}

impl CidreQueueState {
    fn new() -> Self {
        Self {
            by_fqdn: HashMap::new(),
            total_len: 0,
            next_seq: 0,
        }
    }
}

pub struct CidreBootGuard {
    coordinator: Arc<CidreCoordinator>,
    fqdn: String,
    boot_id: u64,
    finished: bool,
}

impl CidreBootGuard {
    pub fn finish_now(&mut self) {
        if !self.finished {
            self.finished = true;
            self.coordinator.on_boot_end(&self.fqdn, self.boot_id);
        }
    }
}

impl Drop for CidreBootGuard {
    fn drop(&mut self) {
        self.finish_now();
    }
}

pub struct CidreWarmClaimGuard {
    coordinator: Arc<CidreCoordinator>,
    fqdn: String,
    finished: bool,
}

impl CidreWarmClaimGuard {
    pub fn finish_now(&mut self) {
        if !self.finished {
            self.finished = true;
            self.coordinator.release_warm_claim(&self.fqdn);
        }
    }
}

impl Drop for CidreWarmClaimGuard {
    fn drop(&mut self) {
        self.finish_now();
    }
}

pub struct CidreLifecycle {
    pub is_cold: bool,
    pub enqueued_at: Instant,
    pub queue_wait_ms: f64,
    pub boot_guard: Option<CidreBootGuard>,
    pub warm_claim_guard: Option<CidreWarmClaimGuard>,
}

pub struct CidreCoordinator {
    mode: CidreQueueMode,
    queue: Mutex<CidreQueueState>,
    container_manager: Weak<ContainerManager>,
    cmap: WorkerCharMap,
    fn_stats: RwLock<HashMap<String, (f64, f64)>>,
    inflight_boots: RwLock<HashMap<String, Vec<(u64, Instant)>>>,
    pending_warm_claims: RwLock<HashMap<String, usize>>,
    next_boot_id: AtomicU64,
    current_host_boots: AtomicU64,
    peak_concurrent_boots: AtomicU64,
    delayed_warm_decisions: AtomicU64,
    cold_trigger_decisions: AtomicU64,
    warm_hits: AtomicU64,
    dispatch_count: AtomicU64,
}

impl CidreCoordinator {
    pub fn new(
        mode: CidreQueueMode,
        cont_manager: Arc<ContainerManager>,
        cmap: WorkerCharMap,
    ) -> Arc<Self> {
        Arc::new(Self {
            mode,
            queue: Mutex::new(CidreQueueState::new()),
            container_manager: Arc::downgrade(&cont_manager),
            cmap,
            fn_stats: RwLock::new(HashMap::new()),
            inflight_boots: RwLock::new(HashMap::new()),
            pending_warm_claims: RwLock::new(HashMap::new()),
            next_boot_id: AtomicU64::new(1),
            current_host_boots: AtomicU64::new(0),
            peak_concurrent_boots: AtomicU64::new(0),
            delayed_warm_decisions: AtomicU64::new(0),
            cold_trigger_decisions: AtomicU64::new(0),
            warm_hits: AtomicU64::new(0),
            dispatch_count: AtomicU64::new(0),
        })
    }

    pub fn mode(&self) -> CidreQueueMode {
        self.mode
    }

    pub fn counters(&self) -> CidreCountersSnapshot {
        CidreCountersSnapshot {
            delayed_warm_decisions: self.delayed_warm_decisions.load(Ordering::Relaxed),
            cold_trigger_decisions: self.cold_trigger_decisions.load(Ordering::Relaxed),
            warm_hits: self.warm_hits.load(Ordering::Relaxed),
            peak_concurrent_boots: self.peak_concurrent_boots.load(Ordering::Relaxed),
        }
    }

    fn stats_for(&self, fqdn: &str) -> (f64, f64) {
        if let Some(&st) = self.fn_stats.read().get(fqdn) {
            return st;
        }
        let warm_ms = self.cmap.get_avg(fqdn, Chars::CpuWarmTime) * 1000.0;
        let exec_ms = self.cmap.get_avg(fqdn, Chars::CpuExecTime) * 1000.0;
        let cold_ms = self.cmap.get_avg(fqdn, Chars::CpuColdTime) * 1000.0;
        let s_f = if warm_ms.is_finite() && warm_ms > 0.0 {
            warm_ms.max(MIN_S_F_MS)
        } else if exec_ms.is_finite() && exec_ms > 0.0 {
            exec_ms.max(MIN_S_F_MS)
        } else {
            DEFAULT_S_F_MS
        };
        // `t_cold_f` is initialization latency excluding `s_f`.
        let t_cold = if cold_ms.is_finite() && cold_ms > s_f {
            (cold_ms - s_f).max(MIN_T_COLD_F_MS)
        } else if cold_ms.is_finite() && cold_ms > 0.0 {
            cold_ms.max(MIN_T_COLD_F_MS)
        } else {
            DEFAULT_T_COLD_F_MS
        };
        (s_f, t_cold)
    }

    pub fn record_observation(&self, fqdn: &str, wall_exec_ms: f64, is_cold: bool, code_exec_ms: Option<f64>) {
        let (mut s_f, mut t_cold) = self.stats_for(fqdn);
        if !is_cold {
            let obs = code_exec_ms.unwrap_or(wall_exec_ms);
            if obs.is_finite() && obs > 0.0 {
                s_f = (0.9 * s_f + 0.1 * obs).max(MIN_S_F_MS);
            }
        } else if wall_exec_ms.is_finite() && wall_exec_ms > 0.0 {
            let init_obs = (wall_exec_ms - s_f).max(MIN_T_COLD_F_MS);
            t_cold = (0.9 * t_cold + 0.1 * init_obs).max(MIN_T_COLD_F_MS);
        }
        self.fn_stats.write().insert(fqdn.to_string(), (s_f, t_cold));
    }

    fn srpt_priority(&self, fqdn: &str, wait_s: f64) -> f64 {
        let (s_f, _) = self.stats_for(fqdn);
        let w_0 = s_f.powf(-SRPT_BETA);
        let eff_wait = (wait_s - AGING_GRACE_SEC).max(0.0);
        w_0 * (1.0 + AGING_ALPHA * eff_wait)
    }

    fn inflight_boot_info(&self, fqdn: &str, t_cold_ms: f64, now: Instant) -> (usize, Option<f64>) {
        let map = self.inflight_boots.read();
        let Some(list) = map.get(fqdn) else {
            return (0, None);
        };
        if list.is_empty() {
            return (0, None);
        }
        let min_rem = list
            .iter()
            .map(|(_, started)| {
                let elapsed_ms = now.saturating_duration_since(*started).as_secs_f64() * 1000.0;
                (t_cold_ms - elapsed_ms).max(0.0)
            })
            .fold(f64::INFINITY, f64::min);
        (list.len(), Some(min_rem))
    }

    pub fn start_boot_guard(self: &Arc<Self>, fqdn: &str) -> CidreBootGuard {
        let boot_id = self.next_boot_id.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        self.inflight_boots
            .write()
            .entry(fqdn.to_string())
            .or_default()
            .push((boot_id, now));
        let cur = self.current_host_boots.fetch_add(1, Ordering::Relaxed) + 1;
        let mut peak = self.peak_concurrent_boots.load(Ordering::Relaxed);
        while cur > peak {
            match self.peak_concurrent_boots.compare_exchange_weak(
                peak,
                cur,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(p) => peak = p,
            }
        }
        CidreBootGuard {
            coordinator: self.clone(),
            fqdn: fqdn.to_string(),
            boot_id,
            finished: false,
        }
    }

    fn on_boot_end(&self, fqdn: &str, boot_id: u64) {
        let mut map = self.inflight_boots.write();
        if let Some(list) = map.get_mut(fqdn) {
            let before = list.len();
            list.retain(|(id, _)| *id != boot_id);
            if list.len() < before {
                self.current_host_boots.fetch_sub(1, Ordering::Relaxed);
            }
            if list.is_empty() {
                map.remove(fqdn);
            }
        }
    }

    fn start_warm_claim_guard(self: &Arc<Self>, fqdn: &str) -> CidreWarmClaimGuard {
        *self
            .pending_warm_claims
            .write()
            .entry(fqdn.to_string())
            .or_insert(0) += 1;
        CidreWarmClaimGuard {
            coordinator: self.clone(),
            fqdn: fqdn.to_string(),
            finished: false,
        }
    }

    fn release_warm_claim(&self, fqdn: &str) {
        let mut map = self.pending_warm_claims.write();
        if let Some(cnt) = map.get_mut(fqdn) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                map.remove(fqdn);
            }
        }
    }

    /// Select and pop the next dispatchable invocation under CIDRE Part 1 (CSS).
    /// Non-HOL: functions deferred by `DelayedWarm` (`t_q < t_cold_f`) remain queued
    /// without blocking other functions with idle warm containers or admitted cold starts.
    pub fn pop_dispatchable(self: &Arc<Self>) -> Option<(Arc<EnqueuedInvocation>, CidreLifecycle)> {
        let mut q = self.queue.lock();
        if q.total_len == 0 {
            return None;
        }
        let now = Instant::now();
        let cm = self.container_manager.upgrade();

        let mut best_fqdn: Option<(String, bool, f64, Instant, u64)> = None;
        let fqdns: Vec<String> = q.by_fqdn.keys().cloned().collect();

        for fqdn in fqdns {
            let Some(deque) = q.by_fqdn.get_mut(&fqdn) else {
                continue;
            };
            let Some(front) = deque.front() else {
                continue;
            };
            let (enqueued_at, seq) = (front.enqueued_at, front.seq);
            let q_len = deque.len();

            let (idle_warm, idle_prewarm, total) = cm
                .as_ref()
                .map(|c| c.cpu_container_wave_counts(&fqdn))
                .unwrap_or((0, 0, 0));
            let idle = idle_warm + idle_prewarm;
            let pending = self.pending_warm_claims.read().get(&fqdn).copied().unwrap_or(0);
            let avail_idle = idle.saturating_sub(pending);

            let is_cold = if avail_idle > 0 {
                false
            } else {
                let m_f = total.saturating_sub(idle) + pending;
                let (s_f, t_cold) = self.stats_for(&fqdn);
                let (b_f, t_boot_rem_min) = self.inflight_boot_info(&fqdn, t_cold, now);
                let q_f = q_len.saturating_sub(1);
                let (decision, _t_q) = css_decide(m_f, b_f, q_f, s_f, t_cold, t_boot_rem_min);
                match decision {
                    CssDecision::DelayedWarm => {
                        if let Some(f_mut) = deque.front_mut() {
                            if !f_mut.delay_counted {
                                f_mut.delay_counted = true;
                                self.delayed_warm_decisions.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        continue;
                    },
                    CssDecision::ColdStart => true,
                }
            };

            let prio = match self.mode {
                CidreQueueMode::Fcfs => 0.0,
                CidreQueueMode::Srpt => {
                    let wait_s = now.saturating_duration_since(enqueued_at).as_secs_f64();
                    self.srpt_priority(&fqdn, wait_s)
                },
            };

            let take = match &best_fqdn {
                None => true,
                Some((_, _, b_prio, b_ts, b_seq)) => {
                    if self.mode == CidreQueueMode::Srpt {
                        OrderedFloat(prio) > OrderedFloat(*b_prio)
                            || (OrderedFloat(prio) == OrderedFloat(*b_prio)
                                && (enqueued_at, seq) < (*b_ts, *b_seq))
                    } else {
                        (enqueued_at, seq) < (*b_ts, *b_seq)
                    }
                },
            };
            if take {
                best_fqdn = Some((fqdn, is_cold, prio, enqueued_at, seq));
            }
        }

        let (chosen_fqdn, is_cold, _, _, _) = best_fqdn?;
        let entry = {
            let deque = q.by_fqdn.get_mut(&chosen_fqdn)?;
            let e = deque.pop_front()?;
            if deque.is_empty() {
                q.by_fqdn.remove(&chosen_fqdn);
            }
            q.total_len -= 1;
            e
        };
        drop(q);

        entry.item.likely_cold.store(is_cold, Ordering::Relaxed);
        let queue_wait_ms = now.saturating_duration_since(entry.enqueued_at).as_secs_f64() * 1000.0;
        let (boot_guard, warm_claim_guard) = if is_cold {
            self.cold_trigger_decisions.fetch_add(1, Ordering::Relaxed);
            (Some(self.start_boot_guard(&chosen_fqdn)), None)
        } else {
            self.warm_hits.fetch_add(1, Ordering::Relaxed);
            (None, Some(self.start_warm_claim_guard(&chosen_fqdn)))
        };

        let dc = self.dispatch_count.fetch_add(1, Ordering::Relaxed) + 1;
        if dc % 2000 == 0 {
            let c = self.counters();
            info!(
                mode = ?self.mode,
                dispatches = dc,
                cidre_delayed_warm_decisions = c.delayed_warm_decisions,
                cidre_cold_trigger_decisions = c.cold_trigger_decisions,
                cidre_warm_hits = c.warm_hits,
                cidre_peak_concurrent_boots = c.peak_concurrent_boots,
                "[cidre] decision counters"
            );
        }

        Some((
            entry.item,
            CidreLifecycle {
                is_cold,
                enqueued_at: entry.enqueued_at,
                queue_wait_ms,
                boot_guard,
                warm_claim_guard,
            },
        ))
    }

    pub fn requeue_front(&self, item: &Arc<EnqueuedInvocation>, enqueued_at: Instant) {
        let mut q = self.queue.lock();
        let seq = q.next_seq;
        q.next_seq += 1;
        q.by_fqdn
            .entry(item.registration.fqdn.clone())
            .or_default()
            .push_front(QueuedEntry {
                item: item.clone(),
                enqueued_at,
                seq,
                delay_counted: true,
            });
        q.total_len += 1;
    }

    pub fn emit_timing(&self, tid: &str, fqdn: &str, pricing_queue_ms: f64, container_acquire_ms: f64, exec_ms: f64) {
        let cls = if fqdn.starts_with("hello") {
            "hello"
        } else if fqdn.contains("graph-bfs") {
            "graph-bfs"
        } else if fqdn.contains("gzip") {
            "gzip"
        } else if fqdn.contains("pyaes") {
            "pyaes"
        } else if fqdn.contains("ml_inference") {
            "ml_inference"
        } else {
            "other"
        };
        debug!(
            tid = %tid,
            fqdn = %fqdn,
            function_class = cls,
            pricing_queue_ms,
            container_acquire_ms,
            exec_ms,
            "[cidre] invocation timing"
        );
    }
}

impl Drop for CidreCoordinator {
    fn drop(&mut self) {
        let c = self.counters();
        info!(
            mode = ?self.mode,
            cidre_delayed_warm_decisions = c.delayed_warm_decisions,
            cidre_cold_trigger_decisions = c.cold_trigger_decisions,
            cidre_warm_hits = c.warm_hits,
            cidre_peak_concurrent_boots = c.peak_concurrent_boots,
            "[cidre] final decision counters"
        );
    }
}

impl InvokerCpuQueuePolicy for CidreCoordinator {
    fn queue_len(&self) -> usize {
        self.queue.lock().total_len
    }

    fn est_queue_time(&self) -> f64 {
        let q = self.queue.lock();
        if q.total_len == 0 {
            return 0.0;
        }
        let total_ms: f64 = q
            .by_fqdn
            .iter()
            .map(|(fqdn, dq)| self.stats_for(fqdn).0 * (dq.len() as f64))
            .sum();
        total_ms / 1000.0
    }

    fn peek_queue(&self) -> Option<Arc<EnqueuedInvocation>> {
        let q = self.queue.lock();
        q.by_fqdn
            .values()
            .filter_map(|dq| dq.front())
            .min_by_key(|e| (e.enqueued_at, e.seq))
            .map(|e| e.item.clone())
    }

    fn pop_queue(&self) -> Arc<EnqueuedInvocation> {
        let mut q = self.queue.lock();
        let fqdn = q
            .by_fqdn
            .iter()
            .filter_map(|(k, dq)| dq.front().map(|e| (k.clone(), e.enqueued_at, e.seq)))
            .min_by_key(|(_, ts, seq)| (*ts, *seq))
            .map(|(k, _, _)| k)
            .expect("pop_queue called on empty CidreCoordinator");
        let dq = q.by_fqdn.get_mut(&fqdn).unwrap();
        let entry = dq.pop_front().unwrap();
        if dq.is_empty() {
            q.by_fqdn.remove(&fqdn);
        }
        q.total_len -= 1;
        entry.item
    }

    fn add_item_to_queue(&self, item: &Arc<EnqueuedInvocation>, _index: Option<usize>) -> Result<()> {
        let mut q = self.queue.lock();
        let seq = q.next_seq;
        q.next_seq += 1;
        q.by_fqdn
            .entry(item.registration.fqdn.clone())
            .or_default()
            .push_back(QueuedEntry {
                item: item.clone(),
                enqueued_at: Instant::now(),
                seq,
                delay_counted: false,
            });
        q.total_len += 1;
        Ok(())
    }
}
