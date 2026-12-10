// iluvatar_finesched/src/bpf/utils.bpf.c:L1801-L1844
static __always_inline bool container_enqueue_vtime(struct task_struct *p,
                                                     struct task_context *tctx,
                                                     u32 dom_idx,
                                                     u64 *vtime, u64 *timeslice) {
    if (dom_idx >= MAX_GROUPS) {
        return false;
    }
    struct cgroup_vtime_context *ctx = get_cgroup_vtime_context(p, false);
    if (!ctx || !tctx || !vtime || !timeslice) {
        return false;
    }

    // Per-domain container clock: same units (accumulated core-ns) as ctx->vtime.
    u64 floor = dom_vtime_floor[dom_idx];
    u64 min_vtime = floor > MAX_LAG_NS ? floor - MAX_LAG_NS : 0;

    u64 now = bpf_ktime_get_ns();
    bpf_spin_lock(&ctx->lock);
    u64 elapsed = ctx->inv_start_ns && now > ctx->inv_start_ns ? now - ctx->inv_start_ns : 0;
    u64 remaining = ctx->ewma_wall_ns > elapsed ? ctx->ewma_wall_ns - elapsed : 0;
    u32 par_q8 = MAX(256U, MIN(ctx->ema_par_q8, MAX_PAR_Q8));
    u32 weight = compute_bounded_weight(remaining, par_q8);
    u64 cap_wall_ns = SLICE_CAP_NS * 256 / par_q8;
    u64 request_ns = remaining > cap_wall_ns ? SLICE_CAP_NS : remaining * par_q8 / 256;
    // EEVDF lag clamp (place_entity): an idle/new container may lead the domain
    // clock by at most MAX_LAG_NS. Persist the clamp so the container stays in
    // the domain's clock and does not bank unbounded credit while sleeping.
    u64 eligible = MAX(ctx->vtime, min_vtime);
    ctx->vtime = eligible;
    // EEVDF virtual deadline: v_d = v_e + r_i / w_f (100 is the base weight).
    *vtime = eligible + request_ns * 100 / MAX(weight, 1U);
    u64 base_slice = *timeslice ? *timeslice : DEFAULT_SLICE_NS;
    *timeslice = (remaining && remaining <= SHORT_THRESH_NS && par_q8 <= 256)
                     ? SCX_SLICE_INF
                     : base_slice;
    bpf_spin_unlock(&ctx->lock);

    // Advance the domain clock with the eligible time (not the deadline), so
    // request/weight does not inflate the floor.
    if (eligible > floor) {
        dom_vtime_floor[dom_idx] = eligible;
    }
    return true;
}
