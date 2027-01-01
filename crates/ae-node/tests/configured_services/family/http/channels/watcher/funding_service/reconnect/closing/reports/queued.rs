// A real session driver runs on its own current-thread runtime. Park that
// runtime only after routing has postponed the first request. This leaves
// the channel dispatcher, peer and client running on the test runtime.
use ae_channels::noise::session::{Budget, Config, Session};
use std::{sync::mpsc, time::Duration};
use tokio::{runtime::Builder, sync::oneshot, task::JoinHandle, time::timeout};

const LIMIT: Duration = Duration::from_secs(20);

pub(in super::super::super) struct Gate {
    pause: oneshot::Sender<oneshot::Sender<()>>,
    release: mpsc::Sender<()>,
}

impl Gate {
    pub(in super::super::super) fn spawn(
        connection: ae_channels::noise::connection::Connection,
        budget: Budget,
        mut config: Config,
    ) -> (Session, (Self, Driver)) {
        config.queued_messages = 2;
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let session = {
            let _entered = runtime.enter();
            Session::spawn(connection, budget, config).unwrap()
        };
        let (pause, wait) = oneshot::channel::<oneshot::Sender<()>>();
        let (release, resume) = mpsc::channel();
        let (done, finish) = oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let Ok(Ok(parked)) = runtime.block_on(async { timeout(LIMIT, wait).await }) else {
                return;
            };
            // No driver task can run outside block_on on this runtime.
            if parked.send(()).is_err() || resume.recv_timeout(LIMIT).is_err() {
                return;
            }
            runtime.block_on(async {
                let _ = timeout(LIMIT, finish).await;
            });
        });
        (session, (Self { pause, release }, Driver { done, worker }))
    }

    pub(in super::super::super) async fn park(self) -> Parked {
        let (notify, parked) = oneshot::channel();
        self.pause.send(notify).unwrap();
        timeout(LIMIT, parked).await.unwrap().unwrap();
        Parked {
            release: self.release,
        }
    }
}

pub(in super::super::super) struct Parked {
    release: mpsc::Sender<()>,
}
impl Parked {
    pub(in super::super::super) fn release(self) {
        self.release.send(()).unwrap();
    }
}

pub(in super::super::super) struct Driver {
    done: oneshot::Sender<()>,
    worker: JoinHandle<()>,
}

impl Driver {
    pub(in super::super::super) async fn join(self) {
        // Keep the runtime available through manager and credit cleanup.
        self.done.send(()).unwrap();
        timeout(LIMIT, self.worker).await.unwrap().unwrap();
    }
}
