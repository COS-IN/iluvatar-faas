use crate::services::containers::eviction::EvictionPolicy;
use crate::services::invocation::dispatching::greedy_weight::GreedyWeightConfig;
use crate::services::invocation::dispatching::{landlord::LandlordConfig, EnqueueingPolicy};
use crate::services::{containers::docker::DockerConfig, invocation::queueing::gpu_mqfq::MqfqConfig};
use iluvatar_library::types::Compute;
use iluvatar_library::{
    energy::EnergyConfig, influx::InfluxConfig, logging::LoggingConfig, types::MemSizeMb, utils::port_utils::Port,
};

use iluvatar_finesched::PreallocGroupsConfig;

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Serialize, Deserialize)]
pub struct Configuration {
    /// name for the server
    pub name: String,
    /// address to listen on
    pub address: String,
    /// port to listen on
    pub port: Port,
    /// request timeout length in seconds
    pub timeout_sec: u64,
    /// See documentation [here](https://docs.rs/tokio/latest/tokio/runtime/struct.Builder.html#method.event_interval) for details
    pub tokio_event_interval: u32,
    /// See documentation [here](https://docs.rs/tokio/latest/tokio/runtime/struct.Builder.html#method.global_queue_interval) for details
    pub tokio_queue_interval: u32,
    /// Restrictions on functions on registration
    pub limits: Arc<FunctionLimits>,
    pub logging: Arc<LoggingConfig>,
    /// Settings for handling container networking connections
    /// Optional because not all isolation backends require it
    pub networking: Option<Arc<NetworkingConfig>>,
    pub container_resources: Arc<ContainerResourceConfig>,
    /// full URL to access the controller/load balancer, required for worker registration.
    /// If missing or empty, the worker will not try and register with the controller.
    /// If registration fails, the worker will exit.
    pub load_balancer_host: Option<String>,
    pub load_balancer_port: Option<Port>,
    /// Optional because energy monitoring is not required
    pub energy: Option<Arc<EnergyConfig>>,
    pub invocation: Arc<InvocationConfig>,
    /// Energy cap disabled if not present
    #[cfg(feature = "power_cap")]
    pub energy_cap: Option<Arc<crate::services::invocation::energy_limiter::EnergyCapConfig>>,
    pub status: Arc<StatusConfig>,
    pub influx: Option<Arc<InfluxConfig>>,
    pub http_server: Option<Arc<HttpServerConfig>>,
    /// Optional feature to enable fine scheduling of serverless tasks.
    pub fineloadbalancing: Option<Arc<FineLoadBalancingConfig>>,
    /// Optional feature to configure minio storage
    pub minio_storage: Option<MinioConfig>,
}

#[derive(Debug, Serialize, Deserialize, Default)]
/// total resources the worker is allowed to allocate to containers
pub struct ContainerResourceConfig {
    /// total memory pool in MB
    pub memory_mb: MemSizeMb,
    /// Eviction algorithm to use.
    pub eviction: EvictionPolicy,
    /// timeout on container startup before error
    pub startup_timeout_ms: u64,
    /// amount of memory the container pool monitor will try and maintain as a buffer (eager eviction)
    pub memory_buffer_mb: MemSizeMb,
    /// how often the container pool monitor will run, in milliseconds
    pub pool_freq_ms: u64,
    /// the snapshotter to use with containerd (if relevant)
    /// Supported ones are [here](https://github.com/containerd/containerd/tree/main/docs/snapshotters)
    ///   WARNING: using 'overlayfs' can cause race conditions on process startup inside a container before all files are available
    pub snapshotter: String,
    /// The max number of containers allowed to be created concurrently
    ///   Calls to containerd can become extremely delayed if too many happen at once, ~10
    ///   If 0 then the concurrency is unlimited
    pub concurrent_creation: u32,

    /// Configuration to be passed to Docker
    /// Currently this is also passed to Containerd for repository authentication
    pub docker_config: Option<DockerConfig>,
    /// Settings for the CPU compute resources the worker can use
    pub cpu_resource: Arc<CPUResourceConfig>,
    /// Settings for the CPU compute resources the worker can use
    pub gpu_resource: Option<Arc<GPUResourceConfig>>,
}
#[derive(Debug, Serialize, Deserialize, Default)]
/// Configuration detailing a single type of compute.
pub struct CPUResourceConfig {
    /// number of cores it can use, i.e. number of concurrent functions allowed at once
    /// If this is set to 0, then allocations of CPUs will not be limited
    pub count: u32,
    /// If provided and greater than [Self::count], the resource will be over-subscribed to that limit
    pub max_oversubscribe: Option<u32>,
    /// Frequency at which to check the system load and optionally increase the allowed invocation concurrency.
    /// Used with [Self::max_oversubscribe], disabled if 0
    pub concurrency_update_check_ms: Option<u64>,
    /// The maximum normalized load signal before reducing concurrency.
    /// Used with [Self::max_oversubscribe] and cannot be 0.
    /// Ilúvatar assumes that it will be the only program running on the system with this enabled, and has access to all CPUs.
    pub max_load: Option<f64>,
    /// Load signal used by the dynamic CPU concurrency controller. The FineSched
    /// source requires FineSched to be enabled and falls back to system load if
    /// domain PELT metrics are unavailable.
    #[serde(default)]
    pub concurrency_load_source: CpuConcurrencyLoadSource,
    /// Aggregation applied to the per-domain FineSched PELT-like load signal.
    #[serde(default)]
    pub finesched_domain_load_aggregation: FineschedDomainLoadAggregation,
}

#[derive(Debug, Serialize, Deserialize, Default, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CpuConcurrencyLoadSource {
    /// Use the normalized system one-minute load average.
    #[default]
    System,
    /// Aggregate FineSched PELT-like utilization across configured domains.
    FineschedDomains,
}

#[derive(Debug, Serialize, Deserialize, Default, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FineschedDomainLoadAggregation {
    /// Equal-weight average of all domains.
    #[default]
    Mean,
    /// Middle value after sorting domain loads.
    Median,
    /// Load of the least utilized domain; represents available placement headroom.
    Min,
    /// Load of the most utilized domain; protects the busiest domain.
    Max,
}
#[derive(Debug, Serialize, Deserialize, Default)]
/// Configuration detailing a single type of compute
pub struct GPUResourceConfig {
    /// Number of GPU devices it can use, i.e. number of concurrent functions allowed at once.
    /// If this is set to 0, then GPUs will not be used by the worker
    pub count: u32,
    /// The amount of physical memory each GPU has.
    /// Used for simulations
    pub memory_mb: Option<MemSizeMb>,
    /// How often to update GPU resource usage status
    /// Maybe be delayed if update takes longer than freq
    pub status_update_freq_ms: Option<u64>,
    /// Set up a standalone MPS daemon to control GPU access.
    /// Portions out GPU memory and compute if supported by hardware
    pub use_standalone_mps: Option<bool>,
    /// Splits hardware using [MIG](https://docs.nvidia.com/datacenter/tesla/mig-user-guide/index.html) into the specified number of slices.
    /// Must match an exact number of instances supported by a MIG profile.
    /// Each will have [Self::funcs_per_device] containers.
    pub mig_shares: Option<u32>,
    /// How much physical memory each function is 'allocated' on the GPU.
    /// Allows (hardware / this) number of items on GPU to have access to the GPU at once.
    /// If missing, entire GPU is allocated to function.
    pub per_func_memory_mb: Option<MemSizeMb>,
    /// Enable driver hook library to force unified memory in function.
    /// Must also pass [Self::funcs_per_device] as greater than 0
    pub use_driver_hook: Option<bool>,
    /// Maximum number of function containers to allow on device when using driver hook.
    /// Must also pass [Self::use_driver_hook] as true, defaults to 16 (maximum pre-volta supported MPS clients)
    pub funcs_per_device: Option<u32>,
    /// Maximum number of functions to run concurrently on GPU
    /// Number is per-GPU
    /// If empty, defaults to [Self::funcs_per_device]
    pub concurrent_running_funcs: Option<u32>,
    pub prefetch_memory: Option<bool>,
    /// Monitor GPU utilization as a means of limiting when additional items can be run on a device
    /// If present and > 0, this is additional to limiting the number of running functions per device
    /// Otherwise, does nothing
    pub limit_on_utilization: Option<u32>,
    /// Tegra Platform - avoids use to nvidia-smi.
    pub is_tegra: Option<bool>,
}

impl GPUResourceConfig {
    /// Returns true if MPS (of any sort) is enabled
    pub fn mps_enabled(&self) -> bool {
        self.use_standalone_mps.unwrap_or(false)
    }
    /// Returns true if sending memory hints is enabled
    pub fn mig_enabled(&self) -> bool {
        self.mig_shares.unwrap_or(0) > 0
    }
    /// Returns true if using driver hook is enabled
    pub fn driver_hook_enabled(&self) -> bool {
        self.use_driver_hook.unwrap_or(false)
    }
    /// Returns true if sending memory hints is enabled
    pub fn send_driver_memory_hints(&self) -> bool {
        self.driver_hook_enabled() && self.prefetch_memory.unwrap_or(false)
    }
}

#[derive(Debug, Serialize, Deserialize)]
/// limits to place on an individual invocation
pub struct FunctionLimits {
    /// minimum memory allocation allowed
    pub mem_min_mb: MemSizeMb,
    /// maximum memory allocation allowed
    pub mem_max_mb: MemSizeMb,
    /// maximum cpu allocation allowed
    pub cpu_max: u32,
    /// invocation length timeout
    pub timeout_sec: u64,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct MinioConfig {
    pub minio_address: String,
    pub minio_access_key: String,
    pub minio_secret_key: String,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
/// Fine load balancing configuration
pub struct FineLoadBalancingConfig {
    /// PreallocGroupsConfig
    ///     schedgroup
    ///         sched domain - single queue
    ///             fifo
    ///             prio queue
    ///                 arrival
    ///                 srpt
    ///                 invoc
    pub preallocated_groups: PreallocGroupsConfig,

    /// Dispatch policy fqdn -> schedgroup
    ///   roundrobin, staticselect, sizebucketassign, leastworkleft,
    pub dispatchpolicy: String,

    /// "e2e_buckets":  [  ],
    pub e2e_buckets: Vec<i32>,

    /// Optional logical-core count assigned to the FIFO tier for `size_fifo_cfs` when
    /// `preallocated_groups.groups` is not explicitly specified.
    #[serde(default)]
    pub fifo_cores: Option<usize>,

    /// "static_sel_conc_limit"         : {
    ///      "torch_rnn"       : 0,
    ///      "float_operation" : 1
    ///  },
    pub static_sel_conc_limit: HashMap<String, i32>,

    ///   "static_sel_buckets"         : {
    ///      "torch_rnn"       : [0, 1, 2, 3],
    ///      "float_operation" : [4, 5]
    ///  },
    pub static_sel_buckets: HashMap<String, i32>,

    /// at least two to circumvent the latency of group switch and keep cores warm    
    pub concur_limit: u32,

    /// Global frequency target [0,1024].
    /// 0 -> Use default schedutil.
    /// [1,1024] -> Provide perf target to schedutil using scx_bpf_cpuperf_set.
    #[serde(default)]
    pub freq_target: u32,

    /// Guardrails tightness [1..].
    pub guardrails_tightness: u32,

    /// Guardrails log_base_c [2..].
    pub guardrails_log_base_c: u32,

    /// CHBL threshold as a fraction of the selected load's maximum (0 to 1).
    #[serde(default = "default_chbl_thresh")]
    pub chbl_thresh: f32,

    /// Domain load signal used by CHBL: `used_cores`, `proc_stat`, `pelt`, or `power`.
    #[serde(default)]
    pub chbl_load_type: ChblLoadType,

    /// Processor TDP in watts, used to approximate each domain's maximum power
    /// budget. Set this for power mode; zero makes power load unavailable.
    /// Each domain receives this value proportional to its configured CPU count.
    #[serde(default = "default_chbl_cpu_tdp_watts")]
    pub chbl_cpu_tdp_watts: f64,

    /// Optional generic rerouting when the selected domain reaches the burst threshold.
    #[serde(default)]
    pub burst_mode: FineSchedBurstMode,

    /// PELT utilization fraction (0 to 1) that triggers generic spillover.
    #[serde(default = "default_finesched_burst_threshold")]
    pub burst_threshold: f64,

    /// Number of randomly sampled alternate domains considered for spillover.
    #[serde(default = "default_finesched_burst_probes")]
    pub burst_probes: usize,

    #[serde(default)]
    pub iat_bucket_size: usize,

    /// verbose logs from bpf skeleton load
    pub bpf_verbose: u8,

    /// Mechanism used to move function tasks into SCHED_EXT.
    #[serde(default)]
    pub sched_ext_migration: SchedExtMigrationMethod,

    /// Collect instruction-pointer variance for busy-polling detection.
    #[serde(default)]
    pub task_ip_monitoring: Option<bool>,

    /// Log one FineSched core-metric snapshot after every N successful domain
    /// assignments. A value of 0 disables this temporary diagnostic.
    #[serde(default)]
    pub core_metrics_debug_every: u64,

    /// Emit per-task SRPT enqueue and running events with BPF trace_printk.
    /// Disabled by default; enabled events are visible in the kernel trace pipe.
    #[serde(default)]
    pub srpt_trace_enabled: bool,

    /// Enable work-conservation bubble tracking and scheduling latency histograms.
    #[serde(default)]
    pub wc_metrics_enabled: bool,

    /// verbose logs from bpf skeleton load
    #[serde(default)]
    pub testing: u8,
}

fn default_chbl_thresh() -> f32 {
    0.5
}

fn default_chbl_cpu_tdp_watts() -> f64 {
    0.0
}

fn default_finesched_burst_threshold() -> f64 {
    0.5
}

fn default_finesched_burst_probes() -> usize {
    2
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FineSchedBurstMode {
    #[default]
    Disabled,
    Spillover,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChblLoadType {
    #[default]
    UsedCores,
    ProcStat,
    Pelt,
    Power,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SchedExtMigrationMethod {
    #[default]
    Kfunc,
    Syscall,
}

impl FineLoadBalancingConfig {
    pub fn task_ip_monitoring_enabled(&self) -> bool {
        self.task_ip_monitoring.unwrap_or(true)
    }
}

#[derive(Debug, Serialize, Deserialize)]
/// Internal knobs for how the [crate::services::invocation::InvokerFactory], and types it creates, work
pub struct InvocationConfig {
    /// Maximum likely-cold invocations for the same function and FineSched domain.
    /// Zero disables this throttle.
    #[serde(default)]
    pub cold_concurrent: u32,
    /// number of retries before giving up on an invocation
    /// Setting to 0 means no retries
    pub retries: u32,
    /// Duration in milliseconds the worker queue will sleep between checking for new invocations
    pub queue_sleep_ms: u64,
    /// Queue to use for different compute resources
    pub queues: HashMap<Compute, String>,
    /// Queueing policy inside the queue to use for different compute resources
    pub queue_policies: HashMap<Compute, String>,
    /// The policy by which the worker decides how to enqueue polymorphic functions
    /// By default it uses [EnqueueingPolicy::All]
    pub enqueueing_policy: Option<EnqueueingPolicy>,
    pub enqueuing_log_details: Option<bool>,
    pub speedup_ratio: Option<f64>,
    /// If present and not zero, invocations with an execution duration less than this
    ///   will bypass concurrency restrictions and be run immediately
    pub bypass_duration_ms: Option<u64>,
    pub mqfq_config: Option<Arc<MqfqConfig>>,
    pub landlord_config: Option<Arc<LandlordConfig>>,
    pub greedy_weight_config: Option<Arc<GreedyWeightConfig>>,
    /// Optional posted-price (SMC) admission and placement configuration.
    #[serde(default)]
    pub posted_price: Option<Arc<PostedPriceConfig>>,
    /// Compatibility alias for `posted_price`.
    #[serde(default)]
    pub congestion_pricing: Option<Arc<PostedPriceConfig>>,
}
impl InvocationConfig {
    pub fn log_details(&self) -> bool {
        self.enqueuing_log_details.unwrap_or(false)
    }

    pub fn posted_price_config(&self) -> Option<&PostedPriceConfig> {
        self.posted_price.as_deref().or(self.congestion_pricing.as_deref())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CpuQueuePolicy {
    None,
    Fcfs,
    #[serde(rename = "minheap")]
    MinHeap,
    MinheapEd,
    MinheapIat,
    #[serde(rename = "cold_pri")]
    ColdPriority,
    Scaling,
    #[serde(rename = "posted_price", alias = "congestion_pricing")]
    PostedPrice,
    #[serde(rename = "cidre_fcfs")]
    CidreFcfs,
    #[serde(rename = "cidre_srpt")]
    CidreSrpt,
}

impl std::str::FromStr for CpuQueuePolicy {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> anyhow::Result<Self> {
        match s {
            "none" => Ok(Self::None),
            "fcfs" => Ok(Self::Fcfs),
            "minheap" => Ok(Self::MinHeap),
            "minheap_ed" => Ok(Self::MinheapEd),
            "minheap_iat" => Ok(Self::MinheapIat),
            "cold_pri" => Ok(Self::ColdPriority),
            "scaling" => Ok(Self::Scaling),
            "posted_price" | "congestion_pricing" => Ok(Self::PostedPrice),
            "cidre_fcfs" => Ok(Self::CidreFcfs),
            "cidre_srpt" => Ok(Self::CidreSrpt),
            unknown => anyhow::bail!("Unknown CPU queueing policy '{}'", unknown),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
/// Networking details to connect containers to the network
pub struct NetworkingConfig {
    /// bridge name to create
    pub bridge: String,
    /// path to cnitool executable
    pub cnitool: String,
    /// directory with cnitool plugins
    pub cni_plugin_bin: String,
    /// name of cni json file for bridge setup
    pub cni_name: String,
    /// use a pool of network namespaces
    pub use_pool: bool,
    /// number of free namespaces to keep in the pool
    pub pool_size: usize,
    /// frequency of namespace pool monitor runs, in milliseconds
    pub pool_freq_ms: u64,
    /// network interface to attach bridge to
    pub hardware_interface: String,
}

#[derive(Debug, Serialize, Deserialize)]
/// Config related to status monitoring of the worker system & host
pub struct StatusConfig {
    pub report_freq_ms: u64,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct HttpServerConfig {
    pub address: String,
    pub enabled: bool,
    pub port: u16,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
#[serde(default)]
pub struct CongestionPricingCalibration {
    pub theta_warm: Option<f64>,
    pub theta_cold: Option<f64>,
    pub phi_aff: Option<f64>,
    pub freeze_calibration: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum LoadEstimatorKind {
    #[default]
    #[serde(rename = "unit", alias = "l0")]
    Unit,
    #[serde(rename = "util_weighted", alias = "l1")]
    UtilWeighted,
    #[serde(rename = "pelt_observer", alias = "l2")]
    PeltObserver,
}

impl LoadEstimatorKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Unit => "unit",
            Self::UtilWeighted => "util_weighted",
            Self::PeltObserver => "pelt_observer",
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
#[serde(default)]
pub struct PostedPriceConfig {
    /// Power β in the welfare weight w_0 = s_i^{-β} (default 0.5).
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
    pub online_sensitivity: Option<bool>,
    /// Enable online per-(function, domain) slowdown `alpha_{f,d} = s_hat_{f,d} / min_{d'} s_hat_{f,d'} >= 1.0`,
    /// learned from low-contention warm executions (`rho <= 0.65`) to capture cache/IPC and P/E domain asymmetry
    /// without offline profiling or static frequency exponents (default false).
    pub online_domain_speed: Option<bool>,
    /// On heterogeneous P/E hosts, steer heavy compute jobs (`pyaes`/`gzip`) onto fast P-cores via
    /// host-throughput capacity-release pricing while routing express I/O-bound `hello` to wide E-cores (default false).
    pub pe_compute_affinity: Option<bool>,
    /// Causal ablation flag: zero out all MSC (`sigma_d`, `p_d`), `C_mig`, and `P_cold` deferral
    /// (`cold_admitted = true` unconditionally) while keeping `pricing_queue` `w_eff` ordering intact (default false).
    pub disable_pricing: Option<bool>,
    /// Optional legacy calibration block retained for config compatibility.
    pub pricing_calibration: Option<CongestionPricingCalibration>,
    /// Optional shared-memory file path (e.g. `"/dev/shm/iluvatar_posted_price"`) to publish
    /// per-domain posted prices for external co-runners via a lock-free `mmap` seqlock.
    /// Default `None` (no file created, no overhead, zero behavior change).
    pub price_board_path: Option<String>,
    /// Background refresh interval (ms) for publishing PELT/price updates while idle when
    /// `price_board_path` is set (default `25` ms).
    pub price_board_refresh_ms: Option<u64>,
}

pub type CongestionPricingConfig = PostedPriceConfig;

pub const WORKER_ENV_PREFIX: &str = "ILUVATAR_WORKER";
/// A wrapper type for the loaded global worker configuration
pub type WorkerConfig = Arc<Configuration>;

impl Configuration {
    pub fn boxed(config_fpath: Option<&str>, overrides: Option<Vec<(String, String)>>) -> anyhow::Result<WorkerConfig> {
        iluvatar_library::config::load_config::<WorkerConfig>(None, config_fpath, overrides, WORKER_ENV_PREFIX)
    }
}
