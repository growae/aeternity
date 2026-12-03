use super::{current, fresh};
use crate::{
    channels::{client, initialization, registry, service},
    runtime,
};
use ae_channels::options;
use ae_sync::chain;
use fresh::StartError;
use std::{net::SocketAddr, sync::Weak};
use tokio::{sync::oneshot, time::Instant};

struct StopOnDrop(Option<registry::Resident>);
impl Drop for StopOnDrop {
    fn drop(&mut self) {
        if let Some(actor) = &self.0 {
            actor.stop();
        }
    }
}

pub(super) struct Pending {
    pub running: service::Running,
    pub client: client::Receiver,
    pub options: options::Map,
    pub local_addr: Option<SocketAddr>,
    pub activate: oneshot::Sender<()>,
}
impl Pending {
    pub async fn start(
        self,
        parent: runtime::Handle,
        expected: Weak<chain::Importer>,
        deadline: Instant,
    ) -> Result<fresh::Started, StartError> {
        let Self {
            mut running,
            client,
            options,
            local_addr,
            activate,
        } = self;
        let mut receipt = running
            .initialization
            .take()
            .expect("channel initialization receipt");
        let mut running = Some(running);
        let actor = match parent.retain_channel_service(&mut running) {
            Ok(actor) => actor,
            Err(error) => {
                drop(activate);
                drop(client);
                let mut running = running.expect("failed retention preserves owner");
                running.stop();
                let _ = running.join().await;
                return Err(StartError::Registry(error));
            }
        };
        let mut guard = StopOnDrop(Some(actor.clone()));
        let _ = activate.send(());
        let initialized = receipt.wait(deadline).await;
        match initialized {
            Ok(()) if current(&parent, &expected).is_some() => {
                guard.0.take();
                Ok(fresh::Started {
                    actor,
                    client,
                    options,
                    local_addr,
                })
            }
            result => {
                drop(client);
                actor.stop();
                let mut actor = actor;
                loop {
                    match actor.status() {
                        registry::Status::Failed(error)
                            if matches!(result, Err(initialization::Error::Failed)) =>
                        {
                            return Err(StartError::Actor(error));
                        }
                        registry::Status::Running | registry::Status::Handoff => {
                            // The runtime retains and joins the task even if this
                            // waiting caller is cancelled during retirement.
                            if actor
                                .changed(Instant::now() + std::time::Duration::from_secs(30))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        _ => break,
                    }
                }
                Err(match result {
                    Err(initialization::Error::Timeout) => StartError::Timeout,
                    _ => StartError::Unavailable,
                })
            }
        }
    }
}
