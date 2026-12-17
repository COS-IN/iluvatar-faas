use iluvatar_worker_library::services::invocation::queueing::cidre::{css_decide, CssDecision};
use iluvatar_worker_library::worker_api::worker_config::CpuQueuePolicy;
use std::str::FromStr;

#[test]
fn test_cidre_css_no_warm_no_boot_triggers_cold_start() {
    let (dec, t_q) = css_decide(0, 0, 0, 50.0, 200.0, None);
    assert_eq!(dec, CssDecision::ColdStart);
    assert!(t_q.is_infinite());

    let (dec2, _) = css_decide(0, 0, 5, 10.0, 500.0, None);
    assert_eq!(dec2, CssDecision::ColdStart);
}

#[test]
fn test_cidre_css_inflight_boot_suppresses_duplicate_cold_start() {
    // (m_f=0, b_f=1, q_f=1, t_boot_rem_min < t_cold_f) -> delayed warm start
    // t_q = 100.0 + (1 / 1) * 50.0 = 150.0 < 500.0 -> DelayedWarm
    let (dec, t_q) = css_decide(0, 1, 1, 50.0, 500.0, Some(100.0));
    assert_eq!(dec, CssDecision::DelayedWarm);
    assert!((t_q - 150.0).abs() < 1e-9);

    // Fallback when t_boot_rem_min is None uses 0.5 * t_cold_f = 250.0 -> 300.0 < 500.0
    let (dec_fb, t_q_fb) = css_decide(0, 1, 1, 50.0, 500.0, None);
    assert_eq!(dec_fb, CssDecision::DelayedWarm);
    assert!((t_q_fb - 300.0).abs() < 1e-9);

    // If queue grows large enough that t_q >= t_cold_f -> ColdStart
    // t_q = 250.0 + (10 / 1) * 50.0 = 750.0 >= 500.0
    let (dec_big, t_q_big) = css_decide(0, 1, 10, 50.0, 500.0, None);
    assert_eq!(dec_big, CssDecision::ColdStart);
    assert!((t_q_big - 750.0).abs() < 1e-9);
}

#[test]
fn test_cidre_css_busy_warm_queue_threshold() {
    // (m_f=1, q_f=20, s_f=100ms, t_cold_f=500ms) -> t_q = 20.5 * 100 / 1 = 2050 >= 500 -> ColdStart
    let (dec, t_q) = css_decide(1, 0, 20, 100.0, 500.0, None);
    assert_eq!(dec, CssDecision::ColdStart);
    assert!((t_q - 2050.0).abs() < 1e-9);

    // With m_f=5, q_f=20, s_f=100ms, t_cold_f=500ms -> t_q = 20.5 * 100 / 5 = 410 < 500 -> DelayedWarm
    let (dec_ok, t_q_ok) = css_decide(5, 0, 20, 100.0, 500.0, None);
    assert_eq!(dec_ok, CssDecision::DelayedWarm);
    assert!((t_q_ok - 410.0).abs() < 1e-9);

    // Exact boundary: m_f=1, q_f=4, s_f=100ms -> t_q = 450 < 500 (DelayedWarm); q_f=5 -> 550 >= 500 (ColdStart)
    assert_eq!(css_decide(1, 0, 4, 100.0, 500.0, None).0, CssDecision::DelayedWarm);
    assert_eq!(css_decide(1, 0, 5, 100.0, 500.0, None).0, CssDecision::ColdStart);
}

#[test]
fn test_cidre_policy_enum_parsing() {
    assert_eq!(CpuQueuePolicy::from_str("cidre_fcfs").unwrap(), CpuQueuePolicy::CidreFcfs);
    assert_eq!(CpuQueuePolicy::from_str("cidre_srpt").unwrap(), CpuQueuePolicy::CidreSrpt);
}
