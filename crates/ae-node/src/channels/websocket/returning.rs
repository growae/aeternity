use super::*;
use crate::channels::{
    cache, restore,
    update_service::{CommandError, Reply},
};

pub(super) async fn start<L: Send + 'static>(
    mut prepared: startup::Prepared<L>,
    settings: &startup::fresh::Settings,
    clients: &clients::Registry,
    deadline: Instant,
) -> Result<(startup::fresh::Started, Option<Box<dyn Send>>), Error> {
    let (attachment, receiver) = client::Attachment::new().map_err(|_| Error::Capacity)?;
    let mut retired = None;
    let mut retried = false;
    loop {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        prepared
            .refresh_returning()
            .map_err(|e| Error::StartupUse(Box::new(e)))?;
        if matches!(prepared.target(), startup::Target::Cached(_)) {
            return prepared
                .start_cached(settings, deadline)
                .await
                .map(|started| (started, None))
                .map_err(|e| Error::Returning(Box::new(e)));
        }
        let actor = prepared
            .resident()
            .map_err(|e| Error::StartupUse(Box::new(e)))?;
        let result = prepared
            .reconnect_client(attachment.clone(), deadline)
            .map_err(|e| Error::StartupUse(Box::new(e)))?
            .wait(deadline)
            .await;
        match result {
            Ok(Reply::Done) => {
                let options = prepared.parsed().options.clone();
                // Live reconnect does not call jobs_done in sc_ws_handler.
                // Its frontend keeps the job until terminate/3.
                return Ok((
                    startup::fresh::Started {
                        actor,
                        client: receiver,
                        options,
                        local_addr: None,
                    },
                    Some(Box::new(prepared)),
                ));
            }
            Err(CommandError::Client(error)) => {
                if let client::Error::ExistingClient(id) = *error {
                    if !retried {
                        retried = true;
                        if clients.retire(id, deadline).await? {
                            retired = Some(id);
                        }
                        continue;
                    }
                    if retired == Some(id) {
                        // The old receiver is already closed. Let the owned FSM
                        // observe that DOWN before replaying its authenticated call.
                        tokio::task::yield_now().await;
                        continue;
                    }
                    return Err(Error::Reconnect(Box::new(CommandError::Client(Box::new(
                        client::Error::ExistingClient(id),
                    )))));
                }
                return Err(Error::Reconnect(Box::new(CommandError::Client(error))));
            }
            Err(error) => return Err(Error::Reconnect(Box::new(error))),
            _ => return Err(Error::Startup),
        }
    }
}
pub(super) fn startup_error(error: &startup::returning::Error) -> Option<jsonrpc::Error> {
    match error {
        startup::returning::Error::Startup(error) => commands::startup_error(error),
        startup::returning::Error::Use(startup::UseError::Restore(restore::Error::Cache(
            cache::Error::Cache(error),
        ))) if matches!(error.as_ref(), ae_channels::cache::Error::InvalidFsmId) => {
            Some(jsonrpc::Error::atom("invalid_fsm_id"))
        }
        _ => None,
    }
}
pub(super) fn response(error: &Error) -> Option<jsonrpc::Error> {
    match error {
        Error::Returning(error) => startup_error(error),
        Error::Reconnect(error) if matches!(error.as_ref(), CommandError::Client(error) if matches!(error.as_ref(), client::Error::Authentication)) => {
            Some(jsonrpc::Error::atom("invalid_fsm_id"))
        }
        _ => None,
    }
}
