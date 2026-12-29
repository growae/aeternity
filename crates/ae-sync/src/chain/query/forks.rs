use super::*;
use repository::forks;

impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    // One immutable snapshot and one reservation through rendering/delivery.
    pub fn forks<T: Send + 'static>(
        &self,
        request: forks::Request,
        limits: forks::Limits,
        rendering_bytes: usize,
        render: impl FnOnce(forks::Report) -> T + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.check_open()?;
        let weight = limits
            .retained_weight()?
            .checked_add(self.context.db.read_config().header_read_weight()?)
            .and_then(|n| n.checked_add(rendering_bytes))
            .ok_or(Error::Busy)?;
        let reservation = self.reserve_diagnostic(weight)?;
        let context = self.context.clone();
        let pending = reservation.submit(move |cancel| {
            context.check(&cancel, None)?;
            let view = context.db.view()?;
            let report = forks::read(&view, request, limits, || cancel.cancelled()).map_err(
                |e| match e {
                    forks::Error::Cancelled => Error::Cancelled,
                    forks::Error::Storage(repository::Error::ResourceLimit) => Error::Busy,
                    forks::Error::Storage(other) => Error::Storage(other),
                },
            )?;
            drop(view);
            context.check(&cancel, None)?;
            let result = render(report);
            context.check(&cancel, None)?;
            Ok(result)
        })?;
        Ok(Ticket {
            pending,
            timeout: self.context.config.timeout,
        })
    }
}
