// sc_ws_handler maybe_reestablish / update_handler_for_reestablish, fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::{
    cache, client,
    inbox::{Control, Inbox},
    registry,
    update_service::Commands,
};
use crate::runtime;
use ae_channels::options;
use ae_execution::channels::state::State;
use std::sync::Arc;
use tokio::time::Instant;

#[derive(Debug)]
pub enum Error {
    Cache(cache::Error),
    Options(options::Error),
    Client(client::Error),
    Account,
    MissingSignedState,
    Registry(registry::Error),
}
// Retains the restored cache owner while the handler/peer FSM is established.
// Merely restoring does not report Open or rotate the recovery token. The
// existing reports.up stage performs report-before-key-rotation when requested.
pub struct Restored {
    pub owner: cache::Lease,
    pub state: Arc<State>,
    pub options: options::Cached,
    pub handler: options::Handler,
    pub reports: client::Session,
    pub(super) inbox: Inbox,
    pub(super) registered: bool,
    pub(super) initialization: Option<super::initialization::Signal>,
}
impl Restored {
    pub fn commands(&self, maximum: usize) -> Commands {
        let control = self.inbox.control.as_ref().expect("restored command owner");
        Commands::for_control(control, maximum)
    }
    pub fn pending_inputs(&self) -> usize {
        self.inbox.pending()
    }
    pub fn id(&self) -> Option<registry::Id> {
        self.reports.registration.as_ref().map(|r| r.id())
    }
    pub(super) async fn terminate(self, reason: client::ExitReason, deadline: Instant) {
        let Self {
            reports,
            owner,
            inbox,
            ..
        } = self;
        finish_reports(reports, reason, deadline, std::future::ready(())).await;
        drop((owner, inbox));
    }
}
// Keep final client delivery independent of an attached transport's FIFO.
// The caller owns the cache lease and inbox until both waits return.
pub(super) async fn finish_reports(
    mut reports: client::Session,
    reason: client::ExitReason,
    deadline: Instant,
    retire: impl std::future::Future<Output = ()>,
) {
    // No resume or successful handoff is possible past this point.
    // Keep local shutdown on its original bounded delivery path.
    if !matches!(reason, client::ExitReason::Local(_)) {
        reports.release_exit_slots();
    }
    let _ = tokio::join!(reports.terminate(reason, deadline), retire);
}

impl runtime::Handle {
    pub async fn restore_channel_session(
        &self,
        id: cache::Id,
        token: cache::Token,
        deadline: Instant,
    ) -> Result<(Restored, client::Receiver), Error> {
        let (owner, fetched) = self
            .restore_channel(id, token, deadline)
            .await
            .map_err(Error::Cache)?;
        let options = options::Cached::from_cache(&fetched.options).map_err(Error::Options)?;
        if options.account().map_err(Error::Options)? != id.account {
            return Err(Error::Account);
        }
        let handler = options.handler().map_err(Error::Options)?;
        fetched
            .state
            .latest_signed()
            .map_err(|_| Error::MissingSignedState)?;
        let (mut reports, mut receiver) =
            client::Session::restored(&owner, options.report.clone(), &fetched.options)
                .map_err(Error::Client)?;
        let control = Control::restored(&mut receiver);
        let commands = Commands::for_control(&control, super::inbox::BYTES);
        reports.registration = Some(
            self.information
                .channel_registry
                .reserve(options.role, commands)
                .map_err(Error::Registry)?,
        );
        Ok((
            Restored {
                owner,
                state: fetched.state,
                options,
                handler,
                reports,
                inbox: Inbox {
                    control: Some(control),
                    ..Default::default()
                },
                registered: false,
                initialization: None,
            },
            receiver,
        ))
    }
}
