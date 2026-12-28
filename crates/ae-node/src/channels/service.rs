// One runtime owner for opening, funding and the established channel lifecycle.
// The shared Commands handle is admitted by the current native phase; wire
// parsing and the remaining client methods are separate from this owner.
use super::{client, funding_service as funding, update_service as updates};
use crate::runtime;
use ae_channels::funding::pin::Policy;
mod publisher;
use publisher::Publisher;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, timeout_at},
};

#[derive(Clone, Default)]
pub struct Config {
    pub funding: funding::Config,
    pub updates: updates::Config,
}
#[derive(Debug)]
pub enum Error {
    Configuration,
    Funding(funding::Error),
    Recovery(Box<super::recovery::Error>),
    Reconnect(Box<super::reconnect::Error>),
    Updates(updates::Error),
    Stopped,
    Timeout,
    Completed,
    Task,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitializationError {
    Timeout,
    Failed,
    Unsupported,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Funding,
    Recovery,
    Reconnect,
    Updates,
    Handoff,
    Finished,
}
#[derive(Clone)]
struct State {
    phase: Phase,
    updates: Option<updates::Handle>,
}
#[derive(Clone)]
pub struct Handle {
    id: super::registry::Id,
    funding: Option<funding::Handle>,
    commands: updates::Commands,
    pin: Arc<Policy>,
    state: watch::Receiver<State>,
    stop: watch::Sender<bool>,
}
impl Handle {
    pub(super) fn stopped(&self) -> watch::Receiver<bool> {
        self.stop.subscribe()
    }
    pub(super) fn stopping(&self) -> bool {
        *self.stop.borrow()
    }
    pub fn id(&self) -> super::registry::Id {
        self.id
    }
    pub fn commands(&self) -> &updates::Commands {
        &self.commands
    }
    pub(super) fn pin_policy(&self) -> &Policy {
        &self.pin
    }
    pub fn funding(&self) -> Option<&funding::Handle> {
        self.funding.as_ref()
    }
    pub fn phase(&self) -> Phase {
        self.state.borrow().phase
    }
    pub fn updates(&self) -> Option<updates::Handle> {
        self.state.borrow().updates.clone()
    }
    pub async fn changed(&mut self) -> Result<(), Error> {
        self.state.changed().await.map_err(|_| Error::Completed)
    }
    pub fn stop(&self) {
        self.stop.send_replace(true);
    }
}
pub struct Running {
    pub(super) initialization: Option<super::initialization::Receipt>,
    publish: Option<Publisher>,
    operation_timeout: Duration,
    pub handle: Handle,
    task: Option<JoinHandle<Result<updates::Outcome, Error>>>,
}
impl Running {
    // This acknowledges initialization, not peer connectivity or funding. A
    // failed receipt leaves finish available for the concrete terminal error.
    pub async fn wait_initialized(&mut self, deadline: Instant) -> Result<(), InitializationError> {
        let receipt = self
            .initialization
            .as_mut()
            .ok_or(InitializationError::Unsupported)?;
        receipt.wait(deadline).await.map_err(|e| match e {
            super::initialization::Error::Timeout => InitializationError::Timeout,
            super::initialization::Error::Failed => InitializationError::Failed,
        })
    }
    pub(super) fn publish_updates(&self, handle: updates::Handle) {
        self.publish
            .as_ref()
            .expect("retained service subscription")
            .send_replace(State {
                phase: Phase::Updates,
                updates: Some(handle),
            });
    }
    pub(super) fn publish_outcome(&mut self, handoff: bool) {
        let phase = if handoff {
            Phase::Handoff
        } else {
            Phase::Finished
        };
        if let Some(publish) = self.publish.as_ref()
            && self.handle.phase() != phase
        {
            publish.send_replace(State {
                phase,
                updates: None,
            });
        }
        if !handoff {
            self.publish.take();
        }
    }
    pub(super) fn operation_timeout(&self) -> Duration {
        self.operation_timeout
    }
    pub fn stop(&self) {
        self.handle.stop();
    }
    pub async fn finish(&mut self, deadline: Instant) -> Result<updates::Outcome, Error> {
        let result = timeout_at(deadline, self.join())
            .await
            .map_err(|_| Error::Timeout)?;
        // An explicit return ends this caller-owned service subscription. The
        // runtime supervisor uses join and retains it across parked handoffs.
        self.publish.take();
        result
    }
    pub(super) async fn join(&mut self) -> Result<updates::Outcome, Error> {
        let result = self.task.as_mut().ok_or(Error::Completed)?.await;
        self.task = None;
        let result = result.map_err(|_| Error::Task).and_then(|result| result);
        self.publish_outcome(matches!(result, Ok(updates::Outcome::Handoff(_))));
        result
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.stop();
    }
}
impl runtime::Handle {
    pub fn start_channel_service(
        &self,
        request: funding::opening::Request,
        config: Config,
    ) -> Result<(Running, client::Receiver), Error> {
        self.start_channel_service_with_startup(request, config, None)
    }
    pub(super) fn start_channel_service_with_startup(
        &self,
        request: funding::opening::Request,
        config: Config,
        startup: Option<(tokio::sync::oneshot::Receiver<()>, Box<dyn Send>)>,
    ) -> Result<(Running, client::Receiver), Error> {
        for timeout in [
            config.funding.operation_timeout,
            config.updates.operation_timeout,
        ] {
            if timeout.is_zero() || timeout > Duration::from_secs(3600) {
                return Err(Error::Configuration);
            }
        }
        validate_updates(&config.updates)?;
        let (funding, receiver) = self
            .start_channel_opening_with_commands(
                request,
                config.funding,
                config.updates.updates.execution.state.max_input_bytes,
                startup,
            )
            .map_err(Error::Funding)?;
        let initialization = Some(funding.initialization.clone());
        let (publish, state) = Publisher::new(self, funding.id, Phase::Funding);
        let (stop, stopped) = watch::channel(false);
        let handle = Handle {
            id: funding.id,
            funding: Some(funding.handle.clone()),
            commands: funding
                .handle
                .commands(config.updates.updates.execution.state.max_input_bytes),
            pin: Arc::new(config.updates.updates.pin.clone()),
            state,
            stop,
        };
        let parent = self.clone().without_http();
        let operation_timeout = config.updates.operation_timeout;
        let service_publish = publish.clone();
        let task = tokio::spawn(async move {
            let result = drive(parent, funding, config.updates, stopped, &publish).await;
            let phase = if matches!(result, Ok(updates::Outcome::Handoff(_))) {
                Phase::Handoff
            } else {
                Phase::Finished
            };
            publish.send_replace(State {
                phase,
                updates: None,
            });
            result
        });
        Ok((
            Running {
                initialization,
                publish: Some(service_publish),
                operation_timeout,
                handle,
                task: Some(task),
            },
            receiver,
        ))
    }
}
async fn cancelled(stopped: &mut watch::Receiver<bool>) {
    if !*stopped.borrow() {
        let _ = stopped.changed().await;
    }
}
async fn drive(
    parent: runtime::Handle,
    mut funding: funding::Running,
    config: updates::Config,
    mut stopped: watch::Receiver<bool>,
    publish: &Publisher,
) -> Result<updates::Outcome, Error> {
    let established = tokio::select! {
        biased;
        _=cancelled(&mut stopped)=>{
            funding.stop();
            // On failure the funding owner has already reported and retired.
            if let Ok(established) = funding.join().await {
                established.terminate(client::ExitReason::Local("stopped".into()), Instant::now()+config.operation_timeout).await;
            }
            return Err(Error::Stopped);
        },
        result=funding.join()=>result.map_err(Error::Funding)?,
    };
    drop(funding);
    let mut established = Some(established);
    let session = match funding::Established::updates_retained(
        &mut established,
        &parent,
        config.updates.clone(),
    ) {
        Ok(session) => Some(session),
        Err(error) => {
            established
                .take()
                .expect("retained funding owner")
                .terminate(
                    client::ExitReason::Local("update_start_failed".into()),
                    Instant::now() + config.operation_timeout,
                )
                .await;
            return Err(Error::Updates(updates::Error::Round(Box::new(error))));
        }
    };
    drive_updates(&parent, session, config, stopped, publish).await
}
async fn drive_updates(
    parent: &runtime::Handle,
    mut session: Option<super::update_session::Session>,
    config: updates::Config,
    mut stopped: watch::Receiver<bool>,
    publish: &Publisher,
) -> Result<updates::Outcome, Error> {
    let mut running = match parent.start_update_session_retained(
        &mut session,
        config.clone(),
        updates::InbandDelivery::Managed,
    ) {
        Ok(running) => running,
        Err(error) => {
            session
                .take()
                .expect("retained update owner")
                .terminate(
                    client::ExitReason::Local("update_start_failed".into()),
                    Instant::now() + config.operation_timeout,
                )
                .await;
            return Err(Error::Updates(error));
        }
    };
    publish.send_replace(State {
        phase: Phase::Updates,
        updates: Some(running.handle.clone()),
    });
    tokio::select! {
        biased;
        _=cancelled(&mut stopped)=>{
            running.stop();
            if let Ok(updates::Outcome::Handoff(handoff))=running.join().await {
                // Stop may race a completed management/operational handoff.
                // Its live session still belongs to this composing owner.
                handoff.session.terminate(client::ExitReason::Local("stopped".into()), Instant::now()+config.operation_timeout).await;
            }
            Err(Error::Stopped)
        },
        result=running.join()=>result.map_err(Error::Updates),
    }
}

pub mod restored;
fn validate_updates(config: &updates::Config) -> Result<(), Error> {
    if config.operation_timeout.is_zero() || config.operation_timeout > Duration::from_secs(3600) {
        return Err(Error::Configuration);
    }
    if config
        .updates
        .onchain_ttl
        .as_ref()
        .is_some_and(|ttl| !ttl.bounded())
    {
        return Err(Error::Configuration);
    }
    // Validate later-phase resource policy before starting the opening.
    super::execution::weight(config.updates.execution).map_err(|_| Error::Configuration)?;
    config
        .updates
        .authentication
        .weight()
        .map_err(|_| Error::Configuration)?;
    config
        .updates
        .pin
        .clone()
        .normalize()
        .map_err(|_| Error::Configuration)?;
    Ok(())
}
