//! Opt-in steady-state orchestration. Startup and disabled mode use the atomic path.
use super::*;
use crate::keyspace_store::PreparedActivation;

impl Coordinator {
    pub(super) async fn execute_progressive_plan(
        &self,
        plan: &super::super::types::ReconciliationPlan,
    ) -> PlanExecutionOutcome {
        let order = plan_start_order(&plan.actions, 1, 0);
        let mut results = Vec::with_capacity(plan.actions.len());
        let mut halted = false;
        // Steady-state action concurrency is one. Keep only one complete prepared
        // target at a time, preserving that bound on index and descriptor overlap.
        for &idx in &order {
            let action = &plan.actions[idx];
            if halted {
                results.push(ActionResult::failure(
                    action.keyspace().into(),
                    "activation halted; action not started".into(),
                ));
                continue;
            }
            let store = self.get_store(action.keyspace());
            if let (KeyspaceAction::Update { keyspace, files }, Some(store)) = (action, store) {
                if store.published_snapshot().is_some() {
                    self.cancel_warm(keyspace);
                    let mut activation = match store.prepare_activation(files).await {
                        Ok(activation) => activation,
                        Err(error) => {
                            results
                                .push(ActionResult::failure(keyspace.clone(), error.to_string()));
                            continue;
                        }
                    };
                    match self
                        .activate_prepared(keyspace, &store, &mut activation, action)
                        .await
                    {
                        Ok(()) => results.push(ActionResult::success(keyspace.clone())),
                        Err(error) => {
                            // A worker might already serve the next mixed view.
                            // Retain all staged/current files and stop reconciliation.
                            self.access_halted
                                .store(true, std::sync::atomic::Ordering::Relaxed);
                            // Fast-degrade intentionally: this permanent halt can
                            // leave a mixed version serving and will never retry.
                            store.fail_update(1, &error.to_string(), Some(&files.version));
                            store.advance_phase(UpdatePhase::Activating);
                            results
                                .push(ActionResult::failure(keyspace.clone(), error.to_string()));
                            halted = true;
                        }
                    }
                    continue;
                }
            }
            // Initial loads and removals retain their existing atomic lifecycle.
            let one = super::super::types::ReconciliationPlan {
                actions: vec![action.clone()],
                held: Vec::new(),
                manifest_checksum: plan.manifest_checksum.clone(),
            };
            let outcome = self.execute_atomic_plan(&one, Phase::SteadyState).await;
            halted = outcome.fan_out_failed;
            results.extend(outcome.results);
        }
        let mut in_plan_order: Vec<Option<ActionResult>> =
            (0..plan.actions.len()).map(|_| None).collect();
        for (idx, result) in order.into_iter().zip(results) {
            in_plan_order[idx] = Some(result);
        }
        let results: Vec<ActionResult> = in_plan_order
            .into_iter()
            .map(|result| result.expect("every action produced a result"))
            .collect();
        PlanExecutionOutcome {
            had_failed_action: results.iter().any(|r| !r.success),
            results,
            fan_out_failed: halted,
        }
    }

    async fn activate_prepared(
        &self,
        keyspace: &str,
        store: &KeyspaceStore,
        activation: &mut PreparedActivation,
        action: &KeyspaceAction,
    ) -> Result<(), EngineError> {
        if activation.is_complete() {
            store.complete_activation(activation);
            // No serving changes, but a prior failed preparation may have left
            // orphaned target files behind.
            self.cleanup_after_action(action).await;
            return Ok(());
        }
        let interval = self
            .config
            .activation_interval_steady_state_ms
            .filter(|ms| *ms > 0)
            .ok_or_else(|| {
                EngineError::Engine(
                    "progressive activation requires a positive activation interval".into(),
                )
            })?;
        let interval = Duration::from_millis(interval);
        self.fan_out_access(|_, done| KeyspaceAccessCommand::PrepareActivation {
            keyspace: keyspace.to_string(),
            target: activation.snapshot.clone(),
            done,
        })
        .await?;

        while !activation.is_complete() {
            let deadline = *self.next_activation.lock().unwrap();
            if let Some(deadline) = deadline {
                tokio::time::sleep_until(deadline).await;
            }
            self.cancel_warm(keyspace);
            let group_files = store.activate_next_group(activation)?;
            // Progressive refresh acknowledges both publication and retirement
            // of the replaced group on each worker; in-flight views stay valid.
            self.fan_out_refresh().await?;
            let gc = self.cleanup_after_action(action).await;
            store.acknowledge_activation(activation);
            let deadline = tokio::time::Instant::now() + interval;
            *self.next_activation.lock().unwrap() = Some(deadline);
            if let Some(request) = gc.and_then(|gc| self.plan_warm(keyspace, &group_files, &gc)) {
                self.spawn_warm_until(request, Some(deadline));
            }
        }
        self.fan_out_access(|_, done| KeyspaceAccessCommand::ReleasePrepared {
            keyspace: keyspace.to_string(),
            done,
        })
        .await?;
        store.complete_activation(activation);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
