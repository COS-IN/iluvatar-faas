// iluvatar_worker_library/src/worker_api/worker_config.rs:L513-L561
#[derive(Debug, Serialize, Deserialize, Clone, Default)]
#[serde(default)]
pub struct PostedPriceConfig {
    /// Power beta in the welfare weight w_0 = s_i^{-beta} (default 0.5).
    pub welfare_beta: Option<f64>,
    /// Logical cores per FineSched domain. Auto-detected from fineloadbalancing config if None.
    pub cores_per_domain: Option<u32>,
    /// Maximum total queued invocations before admission is refused (default 16384).
    #[serde(alias = "max_queue_per_domain")]
    pub max_queue_len: Option<usize>,
    /// Warm cross-domain cache migration cost C_mig in ms (default 2.5 ms).
    pub c_mig_ms: Option<f64>,
    /// Starvation deadband in seconds before queue aging activates (default 1.5 s).
    /// When `wait_s <= aging_grace_sec`, `w_eff == w_0` identically.
    pub aging_grace_sec: Option<f64>,
    /// Multiplicative queue aging slope per second beyond `aging_grace_sec` (default 1.0 /s):
    /// `w_eff = w_0 * (1.0 + aging_alpha * (wait_s - aging_grace_sec).max(0.0))`.
    #[serde(alias = "aging_rate_per_sec")]
    pub aging_alpha: Option<f64>,
    /// Stage A domain load estimator: `"unit"` (L0, default), `"util_weighted"` (L1), or `"pelt_observer"` (L2).
    pub load_estimator: Option<LoadEstimatorKind>,
    /// Core footprint assigned to an active cold boot in L1/L2 (default 1.0).
    pub u_boot: Option<f64>,
    /// EWMA smoothing factor for per-function CPU core utilization `u_hat[fqdn]` in L1/L2 (default 0.2).
    pub util_ewma_alpha: Option<f64>,
    /// Contention threshold (`domain_rho` and `pelt_util`) below which downward `u_hat` EWMA updates are applied (default 0.65).
    pub util_low_contention_rho: Option<f64>,
    /// Kernel PELT half-life in ms used by L2 observer predict step (default 32.0 ms).
    pub pelt_half_life_ms: Option<f64>,
    /// L2 observer proportional gain on predicted PELT `p_hat` (default 0.5).
    pub observer_kp: Option<f64>,
    /// L2 observer integral/bias gain on residual load bias `b_hat` (default 0.2).
    pub observer_kb: Option<f64>,
    /// Symmetric clamp (in core-units) on `b_hat` in L2 observer (default `0.5 * cores_per_domain`).
    pub observer_bias_clamp_cores: Option<f64>,
    /// Enable pooled cold-start admission across waiting invocations of a function (default false).
    pub pooled_cold_admission: Option<bool>,
    /// When running on stock EEVDF (`fineloadbalancing = null`), set per-container cgroup `cpu.weight`
    /// and thread `nice` values by function runtime class (`hello = -10`, `bfs = 0`, `gzip = +5`, `pyaes = +10`).
    /// Default false.
    pub eevdf_nice_hints: Option<bool>,
    /// Account for heterogeneous CPU domain clock speeds (`scaling_max_freq` -> slowdown `(f_max / f_d)^gamma`)
    /// when pricing private runtime and externality costs across domains (default true; no-op on homogeneous CPUs).
    pub heterogeneous_speed_aware: Option<bool>,
    /// Exponent `gamma` mapping clock-frequency ratio `(f_max / f_d)` to effective execution slowdown
    /// `alpha_d = (f_max / f_d)^gamma` (default `0.5`, giving `~1.414x` at a 2:1 P/E clock ratio).
    pub speed_slowdown_exponent: Option<f64>,
    /// Enable online per-function contention sensitivity `kappa_f` (`sigma_{f,d} = kappa_f * sigma_d(rho)`),
    /// learned from realized warm stretch under contention (`rho >= 0.45`) with zero offline profiling (default false).
