// iluvatar_finesched/src/bpf/finesched.bpf.c:L562-L613
void BPF_STRUCT_OPS(finesched_dispatch, s32 cpu, struct task_struct *prev) {

    if (!cpu_has_domain(cpu)) {
        return;
    }

    scx_bpf_cpuperf_set(cpu, SCX_CPUPERF_ONE);

    s32 task_count = 1; // 2 or more makes it worse across aile
    s32 tasks_leftover = task_count;
    s32 dsq_id;
    s32 total_moved = 0;

    struct cpu_ctx *cctx = NULL;
    if (enable_wc_metrics) {
        cctx = try_lookup_cpu_ctx(cpu);
        if (cctx) {
            cctx->dispatch_calls++;
        }
    }

    dsq_id = cpu_to_domain_highpriority_dsqid(cpu);
    s32 moved = move_from_custom_queue_to_local_dsq(dsq_id, tasks_leftover);
    tasks_leftover -= moved;
    total_moved += moved;

    if (tasks_leftover > 0) {
        if (enable_wc_metrics && cctx) {
            cctx->steal_attempts++;
            update_bubble_stat(3, 1);
        }
        s32 stolen = worksteal_from_neighbors_domain_queue(
            /*from_highpriority_queue=*/true, cpu, tasks_leftover);
        if (stolen > 0) {
            if (enable_wc_metrics && cctx) {
                cctx->steal_successes += stolen;
                update_bubble_stat(2, stolen);
            }
            tasks_leftover -= stolen;
            total_moved += stolen;
        }
    }

    total_moved += move_from_per_cpu_custom_to_local_dsq(cpu, 1);
    total_moved += move_from_custom_queue_to_local_dsq(DSQ_GLOBAL_Q_ID, 1);

    if (enable_wc_metrics && cctx && total_moved == 0) {
        cctx->dispatch_misses++;
    }

    refresh_core_metrics(cpu);
}
