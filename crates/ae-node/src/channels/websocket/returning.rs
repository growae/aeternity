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

// sc_ws_handler:handler_init_error/2 returns {stop, undefined} for native
// reconnect refusals without a JSON error. Cowboy still sends close 1000.
// Keep local runtime failures distinct from that ordinary stop.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Rejection {
    Reply(jsonrpc::Error),
    Stop,
    Exception,
    Abort,
}

pub(super) fn rejection(error: &Error) -> Rejection {
    use startup::{UseError, returning::Error as Returning};
    let invalid_id = || Rejection::Reply(jsonrpc::Error::atom("invalid_fsm_id"));
    match error {
        Error::Returning(error) => match error.as_ref() {
            Returning::Startup(error) if startup_stops_without_reply(error) => Rejection::Stop,
            Returning::Startup(error) => {
                commands::startup_error(error).map_or(Rejection::Abort, Rejection::Reply)
            }
            Returning::Use(UseError::Restore(restore::Error::MissingSignedState)) => {
                Rejection::Stop
            }
            Returning::Use(UseError::Restore(restore::Error::Cache(cache::Error::Cache(
                error,
            )))) => match error.as_ref() {
                ae_channels::cache::Error::MissingStateTrees => Rejection::Stop,
                ae_channels::cache::Error::InvalidFsmId => invalid_id(),
                _ => Rejection::Abort,
            },
            _ => Rejection::Abort,
        },
        // Losing a live FSM before the retry leaves maybe_reestablish
        // without a pub_key. Losing it during gen_statem:call exits the
        // caller. Both exceptions escape websocket_init to Cowboy.
        Error::StartupUse(error)
            if matches!(error.as_ref(), UseError::Command(CommandError::Closed)) =>
        {
            Rejection::Exception
        }
        Error::Reconnect(error) => match error.as_ref() {
            CommandError::Closed => Rejection::Exception,
            CommandError::Client(error) => match error.as_ref() {
                client::Error::Authentication => invalid_id(),
                // check_existing_client retries once. This is the final refusal.
                client::Error::ExistingClient(_) => Rejection::Stop,
                _ => Rejection::Abort,
            },
            _ => Rejection::Abort,
        },
        _ => Rejection::Abort,
    }
}

#[cfg(test)]
mod tests;
