// iluvatar_finesched/src/bpf/finesched.bpf.c:L494-L537
// Select an idle physical core (SMT-aware) in the task's assigned domain.
// When the domain DSQ is empty and an idle CPU is found, dispatch directly
// to SCX_DSQ_LOCAL to avoid DSQ lock contention and cross-CPU wakeups.
s32 BPF_STRUCT_OPS(finesched_select_cpu, struct task_struct *p, s32 prev_cpu, u64 wake_flags) {
    check_dsqlen_of_each_dsq_for_tracing();

    CgroupChrs_t *cgrp_chrs = get_cgroup_chrs_for_p(p);
    if (cgrp_chrs) {
        SchedGroupChrs_t *sched_chrs = get_schedgroup_chrs(cgrp_chrs->gid);
        if (sched_chrs) {
            struct task_context *tctx = try_lookup_task_ctx(p);
            if (!tctx || !tctx->use_specified_cpus) {
                s32 idle_cpu = pick_idle_cpu_in_domain(&sched_chrs->corebitmask, prev_cpu);
                if (idle_cpu >= 0 && bpf_cpumask_test_cpu(idle_cpu, p->cpus_ptr)) {
                    u64 dsqid = DSQ_PRIO_Q_PER_DOM_START + cgrp_chrs->gid;
                    if (scx_bpf_dsq_nr_queued(dsqid) == 0) {
                        cgroup_vtime_mark_enqueued(p, tctx);
                        if (tctx) {
                            tctx->domain_id = cgrp_chrs->gid;
                        }
                        u64 timeslice = sched_chrs->timeslice > 0
                                            ? (u64)sched_chrs->timeslice * NSEC_PER_MSEC
                                            : DEFAULT_SLICE_NS;
                        scx_bpf_dsq_insert(p, SCX_DSQ_LOCAL, timeslice, 0);
                    }
                    return idle_cpu;
                }
            }
            if (prev_cpu >= 0 && bpf_cpumask_test_cpu(prev_cpu, &sched_chrs->corebitmask) &&
                bpf_cpumask_test_cpu(prev_cpu, p->cpus_ptr)) {
                return prev_cpu;
            }
        }
    }

    if (cpu_has_domain(prev_cpu)) {
        return prev_cpu;
    }
    s32 cpu = least_loaded_local_dsq_cpu(p->cpus_ptr);
    if (cpu >= 0 && cpu_has_domain(cpu)) {
        return cpu;
    }
    return prev_cpu;
}
