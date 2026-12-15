use super::*;
use crate::runtime;
use ae_sync::chain;
use std::sync::Arc;

pub(in crate::admin) struct Pending {
    parent: runtime::Handle,
    importer: Arc<chain::Importer>,
    ticket: chain::query::Ticket<Response>,
}
fn error(error: chain::Error) -> Response {
    match error {
        chain::Error::Busy | chain::Error::Storage(ae_chain::repository::Error::ResourceLimit) => {
            Response::error("Block whitelist query limit reached")
        }
        chain::Error::Storage(ae_chain::repository::Error::MissingCanonicalKey(height)) => {
            Response::error(&format!("Missing canonical key block at height {height}"))
        }
        chain::Error::Timeout => Response::error("Block whitelist query timed out"),
        _ => Response::error("Block whitelist unavailable"),
    }
}
impl Pending {
    pub(in crate::admin) fn submit(
        parent: runtime::Handle,
        request: query::Request,
    ) -> Result<Self, Response> {
        let importer = parent
            .importer()
            .ok_or_else(|| Response::error("Block whitelist unavailable"))?;
        // Reserve the response and scratch for the OTP integer keys, BigInt
        // digits, terms, references, hashes, index vector and stable sort.
        let rendering_bytes = 4 + request.entry_bound() * (96 + 384);
        let order = parent.information.order.clone();
        let ticket = importer
            .whitelist(request, rendering_bytes, move |report| {
                render(report, &order)
            })
            .map_err(error)?;
        Ok(Self {
            parent,
            importer,
            ticket,
        })
    }
    pub(in crate::admin) async fn finish(self) -> Completed {
        match self.ticket.wait_retained().await {
            Ok(result) => Completed {
                response: if self.parent.status().ready
                    && self
                        .parent
                        .importer()
                        .is_some_and(|i| Arc::ptr_eq(&i, &self.importer))
                {
                    result.value
                } else {
                    Response::error("Block whitelist unavailable")
                },
                _chain: Some(result.credits),
                _peers: None,
                _plugin: None,
                _pool: None,
            },
            Err(failure) => error(failure).into(),
        }
    }
}
