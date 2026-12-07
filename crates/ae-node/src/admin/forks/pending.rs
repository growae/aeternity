use super::*;
use crate::runtime;
use ae_sync::chain;
use std::sync::Arc;

pub(in crate::admin) struct Pending {
    parent: runtime::Handle,
    importer: Arc<chain::Importer>,
    ticket: chain::query::Ticket<Response>,
}
fn error(e: chain::Error) -> Response {
    match e {
        chain::Error::Busy | chain::Error::Storage(ae_chain::repository::Error::ResourceLimit) => {
            limited()
        }
        chain::Error::Storage(ae_chain::repository::Error::MissingCanonicalKey(height)) => {
            Response::error(&format!(
                "Fork analysis requires a selected key block at height {height}"
            ))
        }
        _ => unavailable(),
    }
}
impl Pending {
    pub(in crate::admin) fn submit(
        parent: runtime::Handle,
        request: forks::Request,
    ) -> Result<Self, Response> {
        Self::with_format(parent, request, false)
    }
    pub(in crate::admin) fn interactive(
        parent: runtime::Handle,
        request: forks::Request,
    ) -> Result<Self, Response> {
        Self::with_format(parent, request, true)
    }
    fn with_format(
        parent: runtime::Handle,
        request: forks::Request,
        interactive: bool,
    ) -> Result<Self, Response> {
        let importer = parent.importer().ok_or_else(unavailable)?;
        let owner = importer.clone();
        let runtime = parent.clone();
        let ticket = importer
            .forks(request, Default::default(), RESPONSE_BYTES, move |report| {
                if runtime.status().ready
                    && runtime.importer().is_some_and(|i| Arc::ptr_eq(&i, &owner))
                {
                    if interactive {
                        render_report(report, false)
                    } else {
                        render(report)
                    }
                } else {
                    unavailable()
                }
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
                    unavailable()
                },
                _chain: Some(result.credits),
                _peers: None,
                _plugin: None,
                _pool: None,
            },
            Err(e) => error(e).into(),
        }
    }
}
