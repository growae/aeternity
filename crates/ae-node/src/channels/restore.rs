// sc_ws_handler maybe_reestablish / update_handler_for_reestablish, fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::{cache, client};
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
        let (reports, receiver) =
            client::Session::restored(&owner, options.report.clone(), &fetched.options)
                .map_err(Error::Client)?;
        Ok((
            Restored {
                owner,
                state: fetched.state,
                options,
                handler,
                reports,
            },
            receiver,
        ))
    }
}
