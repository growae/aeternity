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
            limited()
        }
        chain::Error::Timeout => Response::error("Admin request timed out"),
        _ => unavailable(),
    }
}
impl Pending {
    pub(in crate::admin) fn submit(
        parent: runtime::Handle,
        request: diagnostic::Request,
        timeout: Duration,
    ) -> Result<Self, Response> {
        let importer = parent.importer().ok_or_else(unavailable)?;
        let owner = importer.clone();
        let runtime = parent.clone();
        let ticket = importer
            .split_check(
                request,
                Default::default(),
                QUERY_RESPONSE_BYTES,
                timeout,
                move |result| {
                    if runtime.status().ready
                        && runtime.importer().is_some_and(|i| Arc::ptr_eq(&i, &owner))
                    {
                        render(result)
                    } else {
                        unavailable()
                    }
                },
            )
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
                    unavailable()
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
