use super::*;
use ae_node::configuration::resolution::ApplicationMode;
use ae_storage::{Database, DiskBackend};
use std::time::Instant;

fn checked_layout(database: &Database) -> std::result::Result<(), &'static str> {
    if database.disk_backend() != Some(DiskBackend::RocksDb) {
        return Err("not_rocksdb");
    }
    // The running Rust store opens a single consolidated RocksDB keyspace.
    // Its writer upgrades legacy encodings at open. Check the actual selected
    // store and its canonical state before reporting an empty standalone set.
    let view = database.view().map_err(|_| "database_unavailable")?;
    if view.status().tip.is_none() {
        return Err("missing_chain");
    }
    view.verify_tip().map_err(|_| "invalid_tip")
}

fn completed(silent: bool, elapsed: u64) -> String {
    let mut out = String::new();
    if !silent {
        let t = time::OffsetDateTime::now_utc();
        out = format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}+00:00 Will migrate []\n",
            t.year(),
            u8::from(t.month()),
            t.day(),
            t.hour(),
            t.minute(),
            t.second(),
            t.millisecond()
        );
    }
    let (d, h, m, s) = (
        elapsed / 86400,
        elapsed / 3600 % 24,
        elapsed / 60 % 60,
        elapsed % 60,
    );
    out.push_str(&format!(
        "Migrate complete. Res: {{ok,{{{{{d},{{{h},{m},{s}}}}},[]}}}}\n"
    ));
    out
}

enum ModeChange {
    Ready,
    Rejected,
    Stopping,
}

impl<F: Future<Output = ()>> Transition<'_, F> {
    async fn migration_mode(
        &mut self,
        active: &mut Active,
        previous: &mut application::Plan,
        ticket: &admin::MigrationRequest,
        target: ApplicationMode,
    ) -> Result<ModeChange> {
        let current = active.running.as_ref().unwrap().handle().mode();
        if current == target {
            return Ok(ModeChange::Ready);
        }
        if !self.owner.begin_mode_change() {
            return Ok(ModeChange::Rejected);
        }
        ticket.mode(current, target);
        if !self.replace(active, previous, Input::Mode(target)).await? {
            return Ok(ModeChange::Stopping);
        }
        let actual = active.running.as_ref().unwrap().handle().mode();
        ticket.mode(actual, actual);
        Ok(if self.owner.is_stopping() {
            ModeChange::Stopping
        } else if actual == target {
            ModeChange::Ready
        } else {
            ModeChange::Rejected
        })
    }

    pub(super) async fn migrate(
        &mut self,
        active: &mut Active,
        previous: &mut application::Plan,
        ticket: admin::MigrationRequest,
    ) -> Result<bool> {
        let before = active.running.as_ref().unwrap().handle().mode();
        if !ticket.is_open() || self.owner.is_stopping() {
            ticket.finish(Err("Migration cancelled before maintenance".into()));
            return Ok(!self.owner.is_stopping());
        }
        match self
            .migration_mode(active, previous, &ticket, ApplicationMode::Maintenance)
            .await?
        {
            ModeChange::Ready => {}
            ModeChange::Stopping => return Ok(false),
            ModeChange::Rejected => {
                ticket.finish(Err("Could not enter maintenance for migration".into()));
                return Ok(!self.owner.is_stopping());
            }
        }
        // Once admitted, complete the check and restore the old mode on
        // success even when the operator disconnects during the transition.
        let running = active.running.as_ref().unwrap();
        let database = running.storage().database().clone();
        let job = tokio::task::spawn_blocking(move || {
            let started = Instant::now();
            checked_layout(&database).map(|()| started.elapsed().as_secs())
        });
        let Some(result) = self.work(job, Some(running.handle())).await? else {
            return Ok(false);
        };
        let elapsed = match result {
            Ok(seconds) => seconds,
            Err(reason) => {
                ticket.finish(Err(format!(
                    "ERROR: {{error,{reason}}}\nNode will remain in maintenance mode (if still running).\nRetry migration, delete the database, or restart from a good snapshot."
                )));
                return Ok(!self.owner.is_stopping());
            }
        };
        let response = completed(ticket.silent(), elapsed);
        match self
            .migration_mode(active, previous, &ticket, before)
            .await?
        {
            ModeChange::Ready => {}
            ModeChange::Stopping => return Ok(false),
            ModeChange::Rejected => {
                ticket.finish(Err("Migration complete but restoring the prior mode failed. Check the application mode.".into()));
                return Ok(!self.owner.is_stopping());
            }
        }
        ticket.finish(Ok(response));
        Ok(true)
    }
}
