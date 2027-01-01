use super::*;
use crate::channels::run_limit::RunLimit;
use crate::channels::{cache, reconnect, recovery, restore::Restored};

#[derive(Clone, Default)]
pub struct Config {
    pub recovery: recovery::Config,
    pub reconnect: reconnect::Config,
    pub updates: updates::Config,
}
pub struct Request {
    pub restored: Restored,
    pub peer: reconnect::Peer,
    pub token: cache::Token,
}
impl runtime::Handle {
    pub fn start_restored_channel_service(
        &self,
        owner: &mut Option<Request>,
        config: Config,
    ) -> Result<Running, Error> {
        self.start_restored_channel_service_with_startup(owner, config, None)
    }
    pub(in crate::channels) fn start_restored_channel_service_with_startup(
        &self,
        owner: &mut Option<Request>,
        mut config: Config,
        startup: Option<(tokio::sync::oneshot::Receiver<()>, Box<dyn Send>)>,
    ) -> Result<Running, Error> {
        validate_updates(&config.updates)?;
        config.reconnect.updates = config.updates.updates.clone();
        config.reconnect = config
            .reconnect
            .normalize()
            .map_err(|e| Error::Reconnect(Box::new(e)))?;
        let request = owner.as_ref().ok_or(Error::Configuration)?;
        let id = request.restored.id().ok_or(Error::Configuration)?;
        let commands = request
            .restored
            .commands(config.updates.updates.execution.state.max_input_bytes);
        let Request {
            mut restored,
            peer,
            token,
        } = owner.take().expect("checked restored request");
        let initialization = startup.map(|(activation, lease)| {
            let (mut signal, receipt) = super::super::initialization::Signal::new();
            signal.hold(activation, lease);
            restored.initialization = Some(signal);
            receipt
        });
        let operation_timeout = config.updates.operation_timeout;
        let mut restored = Some(restored);
        let recovery = match self.start_recovery_with_limit(
            &mut restored,
            config.recovery,
            RunLimit::Service(operation_timeout),
        ) {
            Ok(running) => running,
            Err(error) => {
                *owner = Some(Request {
                    restored: restored.expect("rejected recovery retains its owner"),
                    peer,
                    token,
                });
                return Err(Error::Recovery(Box::new(error)));
            }
        };
        let (publish, state) = Publisher::new(self, id, Phase::Recovery);
        let (stop, stopped) = watch::channel(false);
        let handle = Handle {
            id,
            funding: None,
            commands,
            pin: Arc::new(config.updates.updates.pin.clone()),
            state,
            stop,
        };
        let service_publish = publish.clone();
        let parent = self.clone().without_http();
        let task = tokio::spawn(async move {
            let result = drive(parent, recovery, peer, token, config, stopped, &publish).await;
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
        Ok(Running {
            initialization,
            publish: Some(service_publish),
            operation_timeout,
            handle,
            task: Some(task),
        })
    }
}
fn stopped_reason() -> client::ExitReason {
    client::ExitReason::Local("stopped".into())
}
fn failure_reason() -> client::ExitReason {
    client::ExitReason::Local("service_failure".into())
}
async fn retire_recovery(
    outcome: recovery::Outcome,
    reason: client::ExitReason,
    deadline: Instant,
) {
    match outcome {
        recovery::Outcome::Recovered(recovered) => {
            recovered.restored.terminate(reason, deadline).await
        }
        recovery::Outcome::Interrupted { session, .. } => session.terminate(reason, deadline).await,
    }
}
async fn retire_reconnect(
    outcome: reconnect::Outcome,
    reason: client::ExitReason,
    deadline: Instant,
) {
    match outcome {
        reconnect::Outcome::Reconnected(session) => session.terminate(reason, deadline).await,
        reconnect::Outcome::Interrupted { session, .. } => {
            session.terminate(reason, deadline).await
        }
        reconnect::Outcome::Stopped(_) | reconnect::Outcome::Failed(_) => (),
    }
}
async fn drive(
    parent: runtime::Handle,
    mut recovery: recovery::Running,
    peer: reconnect::Peer,
    token: cache::Token,
    config: Config,
    mut stopped: watch::Receiver<bool>,
    publish: &Publisher,
) -> Result<updates::Outcome, Error> {
    let duration = config.updates.operation_timeout;
    let recovered = loop {
        let outcome = tokio::select! {
            biased;
            _=cancelled(&mut stopped)=>{
                recovery.stop();
                if let Ok(outcome)=recovery.join().await{retire_recovery(outcome,stopped_reason(),Instant::now()+duration).await;}
                return Err(Error::Stopped);
            },
            result=recovery.join()=>result.map_err(|e|Error::Recovery(Box::new(e)))?,
        };
        match outcome {
            recovery::Outcome::Recovered(recovered) => break recovered,
            recovery::Outcome::Interrupted { session, error } => {
                if matches!(
                    error,
                    recovery::Error::Timeout | recovery::Error::Client(client::Error::Timeout)
                ) {
                    recovery = session.resume_service(duration);
                    tokio::task::yield_now().await;
                    continue;
                }
                session
                    .terminate(failure_reason(), Instant::now() + duration)
                    .await;
                return Err(Error::Recovery(Box::new(error)));
            }
        }
    };
    let mut start = Some(reconnect::Start {
        recovered,
        peer,
        token,
    });
    let mut reconnect = match parent.start_reconnect_with_limit(
        &mut start,
        config.reconnect,
        RunLimit::Service(duration),
    ) {
        Ok(running) => running,
        Err(error) => {
            let start = start.expect("rejected reconnect retains its inputs");
            start
                .recovered
                .restored
                .terminate(failure_reason(), Instant::now() + duration)
                .await;
            return Err(Error::Reconnect(Box::new(error)));
        }
    };
    publish.send_replace(State {
        phase: Phase::Reconnect,
        updates: None,
    });
    let session = loop {
        let outcome = tokio::select! {
            biased;
            _=cancelled(&mut stopped)=>{
                reconnect.stop();
                if let Ok(outcome)=reconnect.join().await{retire_reconnect(outcome,stopped_reason(),Instant::now()+duration).await;}
                return Err(Error::Stopped);
            },
            result=reconnect.join()=>result.map_err(|e|Error::Reconnect(Box::new(e)))?,
        };
        match outcome {
            reconnect::Outcome::Reconnected(session) => break session,
            reconnect::Outcome::Stopped(stopped) => return Ok(updates::Outcome::Stopped(stopped)),
            reconnect::Outcome::Interrupted { session, error } => {
                if matches!(
                    &error,
                    reconnect::Error::Timeout | reconnect::Error::Cache(cache::Error::Timeout)
                ) || matches!(&error,reconnect::Error::Client(e) if matches!(e.as_ref(),client::Error::Timeout))
                {
                    reconnect = session.resume_service(duration);
                    tokio::task::yield_now().await;
                    continue;
                }
                session
                    .terminate(failure_reason(), Instant::now() + duration)
                    .await;
                return Err(Error::Reconnect(Box::new(error)));
            }
            reconnect::Outcome::Failed(error) => return Err(Error::Reconnect(Box::new(error))),
        }
    };
    drive_updates(&parent, Some(*session), config.updates, stopped, publish).await
}
