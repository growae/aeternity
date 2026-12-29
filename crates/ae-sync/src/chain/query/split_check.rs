use super::*;
use ae_chain::split_check;
use std::time::Instant;

impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    pub fn split_check<T: Send + 'static>(
        &self,
        mut request: split_check::Request,
        limits: split_check::Limits,
        rendering_bytes: usize,
        timeout: Duration,
        render: impl FnOnce(Result<split_check::Reply, split_check::Error>) -> T + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.check_open()?;
        if let split_check::Operation::Balance(account) = &mut request.operation {
            if account.len() > limits.identifier_bytes {
                return Err(Error::Busy);
            }
            // Do not retain caller-supplied spare capacity behind the query's
            // finite reservation. Semantic API decoding still follows state.
            *account = account.as_str().to_owned();
        }
        let weight = limits
            .retained_weight(self.context.db.read_config())
            .map_err(|_| Error::Busy)?
            .checked_add(rendering_bytes)
            .ok_or(Error::Busy)?;
        let reservation = self.reserve_diagnostic(weight)?;
        let context = self.context.clone();
        let timeout = timeout.min(context.config.timeout);
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(Error::Configuration)?;
        let pending = reservation.submit(move |cancel| {
            let check = || {
                context.check(&cancel, None)?;
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                Ok(())
            };
            check()?;
            let fortuna_height = context
                .strategy
                .network()
                .activations()
                .iter()
                .find(|activation| activation.protocol == ae_protocol::Protocol::Fortuna)
                .map(|activation| activation.height);
            let view = context.db.view()?;
            let (reward_delay, fixed_coinbase) = match &context.strategy {
                strategy::Strategy::Pow(pow) => (pow.rules.reward_delay, None),
                strategy::Strategy::Hyperchain(hc) => {
                    // Original get_consensus_type derives its family from
                    // genesis, even if Cuckoo later switches algorithms.
                    (
                        hc.rules.reward_delay,
                        (view.identity().consensus == ae_protocol::ConsensusType::Pos)
                            .then_some(&hc.rules.fixed_coinbase),
                    )
                }
            };
            let mut failure = None;
            let result = split_check::execute(
                &view,
                &request,
                split_check::Rules {
                    fortuna_height,
                    reward_delay,
                    fixed_coinbase,
                },
                limits,
                || {
                    check().map_err(|error| {
                        failure = Some(error);
                        split_check::Error::Interrupted
                    })
                },
            );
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
