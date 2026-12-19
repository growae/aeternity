use super::super::{Error, response::Response};
use crate::{
    dry_run_worker::{self as worker, pipeline},
    runtime,
};
use ae_chain::repository::{self as repo, execution};
use ae_execution::transactions::owned::Owned;
use ae_storage::{Database, snapshots};
use ae_sync::dry_run::{self as admission, Timeout};
use std::{collections::BTreeSet, path::PathBuf, sync::Arc, time::Duration};

#[derive(Clone)]
pub struct Config {
    pub pipeline: pipeline::Config,
    pub admission: admission::Config,
    pub maximum_history_headers: usize,
    pub maximum_signaling_headers: usize,
    pub existing_keys: BTreeSet<String>,
}
impl Config {
    pub fn new(executable: PathBuf, directory: PathBuf) -> Self {
        Self {
            pipeline: pipeline::Config {
                process: admission::process::Config::new(executable, directory),
                body_bytes: 5_000_000,
                query_bytes: 16 << 10,
                work_bytes: 64 << 20,
            },
            admission: admission::Config {
                bytes: 512 << 20,
                ..Default::default()
            },
            maximum_history_headers: 1024,
            maximum_signaling_headers: 100_000,
            existing_keys: [
                "txs",
                "top",
                "accounts",
                "tx_events",
                "tx",
                "tx_hash",
                "call_req",
                "calldata",
                "contract",
                "amount",
                "gas",
                "caller",
                "nonce",
                "abi_version",
                "context",
                "stateful",
                "pub_key",
                "auth_tx",
                "auth_tx_hash",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        }
    }
    pub fn sibling(directory: PathBuf) -> std::io::Result<Self> {
        let file = if cfg!(windows) {
            "ae-dry-run-worker.exe"
        } else {
            "ae-dry-run-worker"
        };
        Ok(Self::new(
            std::env::current_exe()?.with_file_name(file),
            directory,
        ))
    }
    fn validate(&self) -> Result<(), Error> {
        let weight = self.pipeline.weight().map_err(|_| Error::Configuration)?;
        if weight > self.admission.bytes
            || self.maximum_history_headers == 0
            || self.maximum_history_headers > 1_000_000
            || self.maximum_signaling_headers == 0
            || self.maximum_signaling_headers > 1_000_000
            || self.existing_keys.len() > 65536
            || self.existing_keys.iter().any(|k| k.len() > 1024)
            || !self.pipeline.process.arguments.is_empty()
            || self.pipeline.process.heap.source != ae_worker_heap::Source::Service
        {
            return Err(Error::Configuration);
        }
        let metadata = std::fs::metadata(&self.pipeline.process.executable)
            .map_err(|e| Error::Io(e.to_string()))?;
        if !metadata.is_file() {
            return Err(Error::Configuration);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o111 == 0 {
                return Err(Error::Configuration);
            }
        }
        Ok(())
    }
}

// Only node startup can construct this binding. State, historical execution,
// network identity and settings all originate from the same configured Open.
pub(crate) struct Bound {
    database: std::sync::Weak<Database>,
    identity: repo::Identity,
    execution: Owned,
    settings: Arc<pipeline::configuration::Settings>,
    gas_limit: ae_types::Unsigned,
    rosetta: Arc<crate::http::rosetta::block::Rules>,
}
impl Bound {
    pub fn http_startup(
        &self,
    ) -> Result<crate::configuration::http::startup::Startup, crate::configuration::resolution::Error>
    {
        self.settings.http_startup()
    }
    pub fn channel_startup(
        &self,
    ) -> Result<
        crate::configuration::http::startup::channel::Startup,
        crate::configuration::resolution::Error,
    > {
        self.settings.channel_startup()
    }
    pub(in crate::http) fn authorize_internal(&self) -> Result<(), Response> {
        authorize_internal(&self.settings)
    }
    pub fn capture(prepared: &runtime::Prepared) -> Self {
        let open = prepared.configured();
        Self {
            database: Arc::downgrade(open.chain().database()),
            identity: open.chain().identity().clone(),
            execution: open.execution().execution().clone(),
            settings: open.dry_run().clone(),
            gas_limit: open.execution().effective_gas_limit().clone(),
            rosetta: Arc::new(crate::http::rosetta::block::Rules::capture(prepared)),
        }
    }
}
pub(in crate::http) fn authorize_internal(
    settings: &pipeline::configuration::Settings,
) -> Result<(), Response> {
    check_internal(settings.internal_debug_endpoints())
}
pub(in crate::http) fn check_internal(
    enabled: Result<bool, crate::configuration::resolution::Error>,
) -> Result<(), Response> {
    match enabled {
        Ok(true) => Ok(()),
        Ok(false) => Err(Response::empty(403)),
        // Native forbidden callback errors become empty stream-level 500s.
        Err(_) => Err(Response::empty(500)),
    }
}
pub(crate) type Source = pipeline::repository::Repository<snapshots::Reader>;
pub(crate) type Receipt = admission::Retained<pipeline::Completed<Source>>;
#[derive(Clone)]
pub(in crate::http) struct Service {
    bound: Arc<Bound>,
    snapshots: snapshots::Owner,
    config: Arc<Config>,
    client: admission::Client,
}
pub(in crate::http) struct Owner {
    worker: admission::Worker,
    service: Service,
}
impl Owner {
    pub fn start(bound: Arc<Bound>, config: Config) -> Result<Self, Error> {
        config.validate()?;
        let database = bound.database.upgrade().ok_or(Error::Closed)?;
        let snapshots = snapshots::Owner::current(&database).map_err(|_| Error::Configuration)?;
        let (client, worker) =
            admission::create(config.admission).map_err(|_| Error::Configuration)?;
        Ok(Self {
            worker,
            service: Service {
                bound,
                snapshots,
                config: Arc::new(config),
                client,
            },
        })
    }
    pub fn service(&self) -> Service {
        self.service.clone()
    }
    pub fn into_worker(self) -> admission::Worker {
        self.worker
    }
}
impl Service {
    pub fn reserve(&self, timeout: Duration) -> Result<pipeline::Reservation, Response> {
        self.config
            .pipeline
            .reserve(&self.client, Timeout::After(timeout))
            .map_err(admission_error)
    }
    pub fn submit(
        &self,
        reservation: pipeline::Reservation,
        request: pipeline::Request,
        dispatch: (crate::http::jobs::update::Admission, runtime::Handle),
    ) -> Result<admission::Ticket<pipeline::Completed<Source>>, Response> {
        let service = self.clone();
        let profile = request.profile;
        let executor = tokio::runtime::Handle::current();
        let (admission, parent) = dispatch;
        let configuration = parent.information.configuration.clone();
        reservation
            .with_dispatch(Box::new(move |control| {
                control.check()?;
                let lease = executor
                    .block_on(admission.acquire(|| {
                        control.check().map_err(admission_error)?;
                        if parent.status().ready {
                            Ok(())
                        } else {
                            Err(Response::unavailable(false))
                        }
                    }))
                    .map_err(|response| {
                        match (
                            response.status,
                            response.headers.get("retry-after").map(String::as_str),
                        ) {
                            (503, Some("3")) => admission::Error::Busy,
                            (503, Some("30")) => admission::Error::Stopped,
                            _ => admission::Error::Configuration,
                        }
                    })?;
                control.check()?;
                Ok(Box::new(lease))
            }))
            .submit(request, move |_| {
                let captured = service.capture(profile)?;
                Ok(match (profile, configuration) {
                    (super::Profile::Public, Some(owner)) => captured
                        .with_gas_limit_owner(owner.clone())
                        .with_reporting_owner(owner),
                    _ => captured,
                })
            })
            .map_err(admission_error)
    }
    pub fn submit_check(
        &self,
        reservation: pipeline::Reservation,
        hash: ae_types::Hash256,
    ) -> Result<admission::Ticket<pipeline::Completed<Source>>, Response> {
        let service = self.clone();
        reservation
            .submit_check(hash, move |_| service.capture(super::Profile::Internal))
            .map_err(admission_error)
    }
    pub fn submit_replay(
        &self,
        reservation: pipeline::Reservation,
        micro: Option<ae_types::Hash256>,
        transactions: Vec<Arc<ae_mempool::pool::Signed>>,
        credits: Option<ae_storage::pool::worker::accounts::Credits>,
    ) -> Result<admission::Ticket<pipeline::Completed<Source>>, Response> {
        let service = self.clone();
        reservation
            .submit_replay(move |_| {
                let mut captured = service.capture(super::Profile::Internal)?;
                if let Some(credits) = credits {
                    captured.source.retain_pool_reply(credits);
                }
                let point = match micro {
                    Some(hash) => pipeline::replay::Point::InMicro(hash),
                    None => pipeline::replay::Point::Hash(
                        captured
                            .source
                            .snapshot()
                            .repository()
                            .status()
                            .tip
                            .ok_or(repo::Error::Corrupt("no replay top"))?,
                    ),
                };
                Ok((
                    captured,
                    pipeline::replay::Plan {
                        point,
                        transactions,
                    },
                ))
            })
            .map_err(admission_error)
    }
    pub fn submit_block(
        &self,
        reservation: pipeline::Reservation,
        input: serde_json::Value,
        limits: crate::http::construction::schema::Limits,
        direct: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<
        admission::Ticket<
            pipeline::replay::BatchCompleted<
                Source,
                crate::http::rosetta::block::Context,
                Response,
            >,
        >,
        Response,
    > {
        use crate::http::rosetta::block;
        self.bound.rosetta.validate(&input)?;
        let service = self.clone();
        let rules = self.bound.rosetta.clone();
        let render_rules = rules.clone();
        reservation
            .submit_replay_composed(
                move |_| {
                    service
                        .capture(super::Profile::Internal)
                        .map(|captured| (captured.with_generation_replay(), input))
                },
                move |captured, input, control, budget| {
                    let selected = block::prepare(captured, input, control, budget, &rules)?;
                    direct.store(selected.1.direct(), std::sync::atomic::Ordering::Release);
                    Ok(selected)
                },
                move |captured, control, context, transactions, budget| {
                    block::finish(
                        captured,
                        control,
                        context,
                        transactions,
                        budget,
                        &render_rules,
                        limits,
                    )
                },
            )
            .map_err(admission_error)
    }
    fn capture(&self, profile: super::Profile) -> Result<pipeline::Captured<Source>, repo::Error> {
        let bound = &self.bound;
        let captured = self.snapshots.view().map_err(|e| match e {
            snapshots::Error::Repository(e) => e,
            _ => repo::Error::ResourceLimit,
        })?;
        bound.execution.with_config(|base| {
            let network = Arc::new(base.network.clone());
            let snapshot = execution::snapshot(
                captured.value,
                &bound.identity,
                &network,
                execution::Config {
                    maximum_history_headers: self.config.maximum_history_headers,
                    configured_block_gas_limit: bound.gas_limit.clone(),
                    aevm: base.aevm.cloned(),
                    ..Default::default()
                },
            )?;
            let source = pipeline::repository::Repository::new(
                snapshot,
                network,
                self.config.maximum_signaling_headers,
            )?;
            let order = base.fate.as_ref().expect("configured FATE").order;
            let state = ae_state::transport::Config {
                existing_name_status_atoms: base.channel_state_atoms,
                ..Default::default()
            };
            Ok(pipeline::Captured::new(
                source,
                worker::Parameters {
                    execution: base,
                    preparation: Default::default(),
                    state,
                    overlays: Default::default(),
                    node_decode: Default::default(),
                    rendering: Default::default(),
                    reporting_floor: None,
                },
                super::Config {
                    profile,
                    gas_limit: &0.into(),
                    existing_keys: &self.config.existing_keys,
                    order,
                    state,
                    limits: Default::default(),
                },
                Default::default(),
            )
            .with_configuration(bound.settings.clone()))
        })
    }
}
pub(in crate::http) fn admission_error(error: admission::Error) -> Response {
    if let Some(reason) = super::failure::native_admission(error) {
        return match super::failure::body(reason, 1 << 20) {
            Ok((status, value)) => Response::json(status, value),
            Err(_) => Response::internal(),
        };
    }
    match error {
        admission::Error::Busy | admission::Error::Timeout => Response::unavailable(true),
        admission::Error::Stopped | admission::Error::Cancelled => Response::unavailable(false),
        _ => Response::internal(),
    }
}
pub(in crate::http) fn response(receipt: &mut Receipt) -> Response {
    match std::mem::replace(&mut receipt.value.response, Err(pipeline::Error::Capacity)) {
        Ok(response) => Response::raw_json(response.status, response.body),
        Err(pipeline::Error::Control(error)) => admission_error(error),
        Err(pipeline::Error::Capacity) => Response::unavailable(true),
        Err(_) => Response::internal(),
    }
}
