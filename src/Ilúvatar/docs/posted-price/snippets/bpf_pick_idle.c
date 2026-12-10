// iluvatar_finesched/src/bpf/utils.bpf.c:L173-L217
// Pick an idle CPU in `mask`, preferring:
// 1) `prev_cpu` if its entire physical core (SMT siblings) is idle,
// 2) any idle physical core in `mask` (`SCX_PICK_IDLE_CORE`),
// 3) `prev_cpu` if it is idle (warm L1/L2),
// 4) any idle CPU in `mask`.
static __always_inline s32 pick_idle_cpu_in_domain(const struct cpumask *mask, s32 prev_cpu) {
    if (!mask) {
        return -1;
    }

    if (prev_cpu >= 0 && bpf_cpumask_test_cpu(prev_cpu, mask)) {
        const struct cpumask *smtmask = scx_bpf_get_idle_smtmask();
        bool prev_core_idle = smtmask && bpf_cpumask_test_cpu(prev_cpu, smtmask);
        if (smtmask) {
            scx_bpf_put_idle_cpumask(smtmask);
        }
        if (prev_core_idle && scx_bpf_test_and_clear_cpu_idle(prev_cpu)) {
            return prev_cpu;
        }
    }

    s32 cpu = scx_bpf_pick_idle_cpu(mask, SCX_PICK_IDLE_CORE);
    if (cpu >= 0) {
        return cpu;
    }

    if (prev_cpu >= 0 && bpf_cpumask_test_cpu(prev_cpu, mask) &&
        scx_bpf_test_and_clear_cpu_idle(prev_cpu)) {
        return prev_cpu;
    }

    return scx_bpf_pick_idle_cpu(mask, 0);
}

static __always_inline void kick_cpus(struct cpumask *mask) {
    s32 cpu = scx_bpf_pick_idle_cpu(mask, SCX_PICK_IDLE_CORE);
    if (cpu < 0) {
        cpu = scx_bpf_pick_idle_cpu(mask, 0);
    }
    if (cpu >= 0) {
        scx_bpf_kick_cpu(cpu, SCX_KICK_IDLE);
    }
}

static __always_inline void kick_all_cpus() {
