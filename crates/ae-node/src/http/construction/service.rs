// Live aehttp_dispatch_int construction, aeternity fa2a6d7. ISC: LICENSE.
mod source;
use super::schema;
use crate::{
    http::{Config, post, response::Response},
    runtime,
};
use ae_chain::repository as repo;
use ae_storage::{Database, pool::worker};
use ae_sync::{blocking, chain};
use serde_json::json;
pub(in crate::http) use source::Live;
use std::{
    collections::BTreeSet,
    sync::{Arc, LazyLock, Weak},
    time::Instant,
};

// Captured only at startup, from the same opened database and consensus family
// as the runtime. No alternate path, default chain, or reopened database.
pub(crate) struct Bound {
    database: Weak<Database>,
    identity: repo::Identity,
    network: ae_protocol::NetworkProfile,
}
impl Bound {
    pub(in crate::http) fn owns_pool(&self, pool: &worker::Client) -> bool {
        self.database
            .upgrade()
            .is_some_and(|db| pool.uses_database(&db))
    }
    pub fn capture(prepared: &runtime::Prepared) -> Self {
        let chain = prepared.configured().chain();
        Self {
            database: Arc::downgrade(chain.database()),
            identity: chain.identity().clone(),
            network: chain.settings().profile().clone(),
        }
    }
}
fn existing_keys() -> &'static BTreeSet<String> {
    // Explicit, fixed profile measured after the original dispatcher workload.
    // It includes existing extra keys such as version and tx; request strings
    // never intern new keys. Arbitrary later Erlang module loads are not implied.
    static KEYS: LazyLock<BTreeSet<String>> = LazyLock::new(|| {
        include_str!("service/keys.json")
            .parse::<serde_json::Value>()
            .expect("bundled construction key profile")
            .as_array()
            .expect("key array")
            .iter()
            .map(|v| v.as_str().expect("key string").to_owned())
            .collect()
    });
    &KEYS
}
pub(in crate::http) struct Completed {
    pub response: Response,
    pub pool_credits: Option<worker::accounts::Credits>,
    pool: Option<worker::Client>,
}
pub(in crate::http) struct Request {
    pub endpoint: schema::Endpoint,
    pub v3: bool,
    pub query: String,
    pub body: post::Body,
    pub importer: Option<Arc<chain::Importer>>,
}
pub(in crate::http) async fn submit(
    service: &post::Service,
    reservation: blocking::Reservation,
    parent: runtime::Handle,
    config: &Config,
    request: Request,
) -> Result<blocking::Retained<Completed>, Response> {
    let updates = service.updates();
    let dispatch = service.dispatch();
    let executor = tokio::runtime::Handle::current();
    let timeout = config.timeout;
    let schema_limits = schema::Limits {
        body_bytes: config.body_bytes,
        ..Default::default()
    };
    let deadline = Instant::now() + timeout;
    let checked_parent = parent.clone();
    let selected = request.importer.clone();
    let pending = reservation
        .submit(move |cancel| {
            let Request {
                endpoint,
                v3,
                query,
                body,
                importer,
            } = request;
            let raw = match &body {
                post::Body::Complete(raw) => schema::Body::Complete(raw),
                post::Body::More(raw) => schema::Body::More(raw),
            };
            // Original handler validates body and query before entering the
            // stable-node check and http_update queue in the dispatcher.
            let parsed = schema::request(endpoint, raw, v3, &query, schema_limits)
                .map_err(schema::Error::response)?;
            drop(body);
            let mut source = source::Live::new(parent, importer, cancel, deadline)?;
            source.check()?;
            let _lease = executor.block_on(dispatch.acquire(|| source.check()))?;
            let update = updates
                .clone()
                .try_acquire_owned()
                .map_err(|_| Response::unavailable(!updates.is_closed()))?;
            let order = source.order();
            let construction_config = super::Config {
                existing_keys: existing_keys(),
                order: &order,
                limits: super::Limits::default(),
            };
            let result = match endpoint {
                schema::Endpoint::Transaction(operation) => {
                    super::build(operation, &parsed.input, &mut source, &construction_config)
                }
                schema::Endpoint::PayingFor => {
                    super::build_paying_for(&parsed.input, &mut source, &construction_config)
                }
            };
            drop(update);
            source.check()?;
            let response = match result {
                Ok(body) => schema::render(endpoint, 200, body, v3, parsed.strings, schema_limits)
                    .map(|body| Response::json(200, body))
                    .unwrap_or_else(schema::Error::response),
                Err(super::Error::Rejected { code, reason }) => schema::render(
                    endpoint,
                    code,
                    json!({"reason": reason}),
                    v3,
                    parsed.strings,
                    schema_limits,
                )
                .map(|body| Response::json(code, body))
                .unwrap_or_else(schema::Error::response),
                Err(super::Error::Source(response)) => response,
                Err(super::Error::Capacity) => Response::unavailable(true),
                Err(_) => Response::internal(),
            };
            source.check()?;
            Ok(Completed {
                response,
                pool_credits: source.pool_credits,
                pool: source.pool,
            })
        })
        .map_err(post::cpu_error)?;
    let reply = tokio::time::timeout(timeout, pending.retained())
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(post::cpu_error)?;
    let value = match reply.value {
        Ok(mut completed) => {
            if !checked_parent.status().ready
                || selected
                    .as_ref()
                    .is_none_or(|old| old.cached_height().is_none())
                || checked_parent
                    .importer()
                    .zip(selected)
                    .is_none_or(|(live, old)| !Arc::ptr_eq(&live, &old))
                || completed.pool.as_ref().is_some_and(|old| {
                    checked_parent
                        .worker_bindings()
                        .and_then(|b| b.admission.current())
                        .is_none_or(|live| !old.same_worker(&live.client))
                })
            {
                completed.response = Response::unavailable(false);
            }
            completed
        }
        // Validation errors may echo substantial input. They retain the same
        // work reservation through transmission as successful construction.
        Err(response) => Completed {
            response,
            pool_credits: None,
            pool: None,
        },
    };
    Ok(blocking::Retained {
        value,
        credits: reply.credits,
    })
}
