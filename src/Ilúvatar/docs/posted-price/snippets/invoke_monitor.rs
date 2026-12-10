// iluvatar_worker_library/src/services/invocation/cpu_q_invoke.rs:L179-L268
/// Late-binding dispatch loop:
/// 1. Under `posted_price`, checks free capacity before popping so queued items stay sorted
///    by `w_0 = s_i^(-beta)` and deferred cold starts never spin-block or HOL-block `WarmIdle`.
/// 2. Acquires only a brief read lock on `PostedPriceCoordinator` to rank `[d_(1), ..., d_(D)]`,
///    releasing the lock BEFORE calling `acquire_cores(&ranked_domains)`.
/// 3. Immediately attributes `actual_domain` 1:1 on `acquire_cores` return.
#[cfg_attr(feature = "full_spans", tracing::instrument(level="debug", skip(self, _tid), fields(tid=_tid)))]
async fn monitor_queue(self: &Arc<Self>, _tid: &TransactionId) {
    if let Some(pp) = &self.posted_price {
        loop {
            pp.refresh_pelt_if_due();

            if !self.cpu.has_free_capacity(1) {
                break;
            }

            let Some(item) = pp.pop_dispatchable() else {
                break;
            };

            #[cfg(feature = "power_cap")]
            if !self.energy.ok_run_fn(&self.cmap, &item.registration.fqdn) {
                debug!(tid = item.tid, "Blocking invocation due to power overload");
                pp.requeue_front(&item);
                break;
            }

            // Touchpoint 2: Brief read-lock ranking, released BEFORE `acquire_cores`.
            let (ranked_domains, snapshot) = pp.rank_for_item(&item);

            match self
                .cpu
                .acquire_cores(&item.registration, &item.tid, &ranked_domains)
                .await
            {
                Ok(Some((actual_domain, cpu_permit))) => {
                    let mut permits: Vec<Box<dyn Drop + Send>> = vec![Box::new(cpu_permit)];
                    if self.invocation_config.cold_concurrent > 0
                        && self.cpu.fine_scheduling_enabled()
                        && item.likely_cold.load(Ordering::Relaxed)
                    {
                        let Some(cold_permit) = self.cpu.reserve_likely_cold(
                            &item.tid,
                            &item.registration.fqdn,
                            self.invocation_config.cold_concurrent,
                        ) else {
                            drop(permits);
                            pp.requeue_front(&item);
                            break;
                        };
                        permits.push(Box::new(cold_permit));
                    }

                    if !item.lock() {
                        drop(permits);
                        continue;
                    }

                    // Touchpoint 3: 1:1 attribution to `actual_domain` + dispatch telemetry.
                    let lifecycle = pp.begin_dispatch(
                        &item.tid,
                        &item.registration.fqdn,
                        actual_domain,
                        snapshot.as_ref(),
                        ranked_domains.first().copied(),
                    );
                    self.spawn_tokio_worker(
                        self.clone(),
                        item,
                        Box::new(permits),
                        actual_domain,
                        Some(lifecycle),
                    );
                },
                Ok(None) => {
                    pp.requeue_front(&item);
                    break;
                },
                Err(e) => {
                    error!(
                        tid = item.tid,
                        error = %e,
                        "CPU Resource Monitor `acquire_cores` returned an error!"
                    );
                    item.mark_error(&e.into());
                },
            }
        }
        return;
    }
