// iluvatar_worker_library/src/services/invocation/queueing/congestion_pricing.rs:L2135-L2188
    let fclass = function_class(fqdn);
    let spilled = actual_domain != snapshot.ranked_first;
    let load_estimator = self.estimator.read().estimator_name();
    for cand in &snapshot.candidates {
        let unit_cpu_toll = if cand.s_i_ms > 0.0 {
            (cand.private_cost + cand.externality_cost) / cand.s_i_ms
        } else {
            0.0
        };
        debug!(
            decision_time_ms = now_ms,
            tid = %tid,
            fqdn = %fqdn,
            function_class = fclass,
            policy = "posted_price",
            load_estimator = load_estimator,
            candidate_domain = cand.domain,
            ranked_domain = snapshot.ranked_first,
            actual_domain = actual_domain,
            final_domain = actual_domain,
            selected = cand.domain == actual_domain,
            spilled = spilled,
            admitted = !snapshot.is_cold || snapshot.cold_admitted,
            likely_cold = snapshot.is_cold,
            state_kind = cand.state_kind.as_str(),
            estimated_runtime_ms = cand.s_i_ms,
            priority_weight = cand.w_0,
            l1_rho = cand.l1_rho,
            bias_cores = cand.bias_cores,
            pred_pelt_cores = cand.pred_pelt_cores,
            effective_rho = cand.effective_rho,
            rho = cand.effective_rho,
            active_weight = cand.active_weight,
            pelt_util = ?cand.pelt_util,
            pelt_runnable = ?cand.pelt_runnable,
            sigma_d = cand.sigma_d,
            p_d = cand.p_d,
            private_cost = cand.private_cost,
            externality_cost = cand.externality_cost,
            state_cost = cand.state_cost,
            total_price = cand.total_price,
            total_marginal_toll = cand.total_price,
            benefit_B_i = cand.benefit_b_i,
            benefit = cand.benefit_b_i,
            toll_to_benefit = cand.toll_to_benefit,
            unit_congestion_price = unit_cpu_toll,
            net_gain = cand.benefit_b_i - cand.total_price,
            welfare_beta = self.beta,
            "[congestion_pricing] price candidate"
        );
    }
}

// ========================================================================
