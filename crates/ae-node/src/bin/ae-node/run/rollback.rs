use super::*;
use admin::TransitionRequest;
use ae_node::configuration::updates::{CacheError, Transition as Configuration};
use control::ReloadResult;

type Reply = std::result::Result<String, String>;

impl<F: Future<Output = ()>> Transition<'_, F> {
    pub(crate) async fn admin(
        &mut self,
        active: &mut Active,
        previous: &mut application::Plan,
        request: TransitionRequest,
    ) -> Result<bool> {
        match request {
            TransitionRequest::Switch(change) => self.switch(active, previous, change).await,
            TransitionRequest::Migrate(ticket) => {
                Box::pin(self.migrate(active, previous, ticket)).await
            }
            TransitionRequest::Rollback(ticket) => {
                Box::pin(self.rollback(active, previous, ticket)).await
            }
        }
    }

    async fn rollback(
        &mut self,
        active: &mut Active,
        previous: &application::Plan,
        ticket: admin::RollbackRequest,
    ) -> Result<bool> {
        let Some(admission) = self.owner.begin_rollback() else {
            ticket.finish(Err(
                "Rollback rejected before submission: release is busy".into()
            ));
            return Ok(!self.owner.is_stopping());
        };
        let running = active.running.as_ref().unwrap();
        let mode = running.handle().mode();
        let storage = running.storage().clone();
        let guard = match storage.configuration().begin_transition() {
            Ok(guard) => guard,
            Err(CacheError::Busy) => {
                self.owner.finish_reload(ReloadResult::Rejected);
                ticket.finish(Err("Rollback rejected: configuration is busy".into()));
                return Ok(!self.owner.is_stopping());
            }
            Err(error) => {
                ticket.finish(Err(format!("Rollback rejected before shutdown: {error}")));
                return Err(error.into());
            }
        };
        // Select while the original generation is available. Keep its actual
        // plan, database and configuration fence through the entire operation.
        let args = ticket.arguments().clone();
        let plan = previous.clone();
        let retained = storage.clone();
        let job = tokio::task::spawn_blocking(move || {
            let selected = plan.resolve_rollback(&retained, &guard, args);
            (guard, selected)
        });
        let Some((guard, selected)) = self.work(job, Some(running.handle())).await? else {
            ticket.finish(Err("Rollback cancelled before shutdown".into()));
            return Ok(false);
        };
        let selection = match selected {
            Err(error) if error.requires_recovery() => {
                ticket.finish(Err(error.to_string()));
                self.owner.quiesce(false);
                return Ok(false);
            }
            Err(error) => {
                guard.commit()?;
                self.owner.finish_reload(ReloadResult::Rejected);
                ticket.finish(Err(error.to_string()));
                return Ok(!self.owner.is_stopping());
            }
            Ok(selection) => selection,
        };
        if !ticket.is_open() || self.owner.is_stopping() {
            guard.commit()?;
            self.owner.finish_reload(ReloadResult::Rejected);
            ticket.finish(Err("Rollback cancelled before shutdown".into()));
            return Ok(!self.owner.is_stopping());
        }
        let bound = match previous.clone().bind_reload(&storage, &guard) {
            Ok(bound) => bound,
            Err(error) => {
                guard.commit()?;
                self.owner.finish_reload(ReloadResult::Rejected);
                ticket.finish(Err(format!(
                    "Rollback could not retain the current configuration: {error}"
                )));
                return Ok(!self.owner.is_stopping());
            }
        };
        // Even in maintenance, the owning runtime can have background writers.
        // No write is admitted until all of them and the admin leases join.
        match self.stop_services(active, false, true).await {
            Ok(false) => (),
            result => {
                let failure = result
                    .err()
                    .unwrap_or_else(|| "runtime failed during maintenance".into());
                ticket.finish(Err(format!("Rollback not applied: {failure}")));
                return Err(failure);
            }
        }
        if self.owner.is_stopping() || self.control.is_some_and(|s| s.is_finished()) {
            ticket.finish(Err("Rollback cancelled before write".into()));
            return Ok(false);
        }
        let task = tokio::task::spawn_blocking(move || {
            let result = selection.commit(&guard, || ticket.is_open() && admission.admit());
            (guard, ticket, result)
        });
        let (guard, ticket, result) = match self.join_rollback(task).await {
            Ok(value) => value,
            Err(_) => {
                // The job may have passed admission. Never issue a second
                // write, even if no receipt could be delivered to the client.
                eprintln!(
                    "Rollback outcome unknown: database worker failed. Check the tip before restarting."
                );
                self.owner.quiesce(false);
                return Ok(false);
            }
        };
        let response = match result {
            Ok(receipt) => Ok(receipt.text()),
            Err(error) if error.requires_recovery() => {
                let reason = format!(
                    "Rollback requires recovery: {error}. Verify the database before restarting."
                );
                eprintln!("{reason}");
                ticket.finish(Err(reason));
                self.owner.quiesce(false);
                return Ok(false);
            }
            Err(error) => Err(error.to_string()),
        };
        let restored = self.restore_rollback(active, bound, guard, mode).await;
        match &restored {
            Ok(true) => {
                self.owner.finish_reload(if response.is_ok() {
                    ReloadResult::Applied
                } else {
                    ReloadResult::Rejected
                });
                ticket.finish(response);
            }
            Ok(false) => ticket.finish(interrupted(response, "node is stopping")),
            Err(error) => ticket.finish(interrupted(response, &error.to_string())),
        }
        restored
    }

    // A stop after admission still owns a write receipt. In particular, do
    // not use work(), which discards staged results when stop wins.
    pub(super) async fn join_rollback<T>(
        &mut self,
        mut job: JoinHandle<T>,
    ) -> std::result::Result<T, tokio::task::JoinError> {
        loop {
            tokio::select! { biased;
                _=self.shutdown.as_mut(), if !self.owner.is_stopping()=>self.owner.quiesce(false),
                _=self.owner.receive_stop()=>(),
                result=&mut job=>return result,
            }
        }
    }

    async fn restore_rollback(
        &mut self,
        active: &mut Active,
        bound: application::Rebind,
        guard: Configuration,
        mode: ae_node::configuration::resolution::ApplicationMode,
    ) -> Result<bool> {
        if self.owner.is_stopping() {
            return Ok(false);
        }
        self.owner.reloading(true);
        let Some(ready) = self.activate(bound, active).await? else {
            return Ok(false);
        };
        let running = active.running.as_ref().unwrap();
        if running.handle().mode() != mode {
            return Err("unexpected application mode after rollback".into());
        }
        tokio::select! {biased;
            _=self.shutdown.as_mut()=>{self.owner.quiesce(false);return Ok(false);},
            _=self.owner.receive_stop()=>return Ok(false),
            result=running.settle_mode(&guard)=>result?,
        }
        if let Some(admin) = &mut active.admin {
            admin.resume(running);
        }
        if !self.announce(ready).await? {
            return Ok(false);
        }
        guard.commit()?;
        active.accepted(self.launch);
        logging::activated(
            self.launch,
            &active.running.as_ref().unwrap().handle(),
            "rollback restored application mode",
        );
        Ok(true)
    }
}

fn interrupted(outcome: Reply, reason: &str) -> Reply {
    let detail = outcome.unwrap_or_else(|error| error);
    Err(format!(
        "{}\nPrevious mode not restored: {reason}",
        detail.trim_end()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_restoration_preserves_the_committed_result_or_rejection() {
        let receipt = "Rollback complete. Height: 3, Res: ok\n";
        let failure = interrupted(Ok(receipt.into()), "node is stopping").unwrap_err();
        assert_eq!(
            failure,
            format!("{receipt}Previous mode not restored: node is stopping")
        );
        let error = "Rollback rejected: chain revision changed";
        let failure = interrupted(Err(error.into()), "activation failed").unwrap_err();
        assert_eq!(
            failure,
            format!("{error}\nPrevious mode not restored: activation failed")
        );
    }
}
