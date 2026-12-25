use super::*;
use ae_chain::repository::retention::Reachability;
use ae_chain::supply;
use std::time::Instant;

pub struct Permit<'a, O> {
    importer: &'a Importer<O>,
    reservation: blocking::Reservation,
    limits: supply::Limits,
}
impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    pub fn token_supply_query(&self, rendering_bytes: usize) -> Result<Permit<'_, O>, Error> {
        self.check_open()?;
        let limits = supply::Limits::default();
        let weight = limits
            .retained_weight(self.context.db.read_config())
            .map_err(|_| Error::Busy)?
            .checked_add(rendering_bytes)
            .ok_or(Error::Busy)?;
        Ok(Permit {
            importer: self,
            // The traversal only sees committed trees. Keep its full traversal
            // and rendering charge on the shared snapshot slot during a download.
            reservation: self.reserve_snapshot(weight)?,
            limits,
        })
    }
}
impl<O: MapOrder + Send + Sync + 'static> Permit<'_, O> {
    pub fn submit<T: Send + 'static>(
        self,
        height: u128,
        gc_enabled: impl Into<Reachability>,
        timeout: Duration,
        render: impl FnOnce(Result<supply::Reply, supply::Error>) -> T + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.importer.check_open()?;
        let context = self.importer.context.clone();
        let gc_enabled = gc_enabled.into();
        let timeout = timeout.min(context.config.timeout);
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(Error::Configuration)?;
        let limits = self.limits;
        let pending = self.reservation.submit(move |cancel| {
            let check = || {
                context.check(&cancel, None)?;
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                Ok(())
            };
            check()?;
            let (reward_delay, fixed_coinbase) = match &context.strategy {
                strategy::Strategy::Pow(pow) => (pow.rules.reward_delay, None),
                strategy::Strategy::Hyperchain(hc) => {
                    // The original genesis path never inspects reward rules.
                    // Check before cloning a configured arbitrary integer.
                    if height > 0 && hc.rules.fixed_coinbase.as_bytes().len() > limits.integer_bytes
                    {
                        return Err(Error::Busy);
                    }
                    (
                        hc.rules.reward_delay,
                        (height > 0).then(|| hc.rules.fixed_coinbase.clone()),
                    )
                }
            };
            let rules = supply::Rules {
                gc_enabled,
                reward_delay,
                fixed_coinbase,
            };
            let view = context.db.view()?;
            let mut failure = None;
            let result = supply::at_height(&view, height, &rules, limits, || {
                check().map_err(|error| {
                    failure = Some(error);
                    supply::Error::Interrupted
                })
            });
            drop(view);
            if let Some(error) = failure {
                return Err(error);
            }
            check()?;
            let result = render(result);
            check()?;
            Ok(result)
        })?;
        Ok(Ticket { pending, timeout })
    }
}
