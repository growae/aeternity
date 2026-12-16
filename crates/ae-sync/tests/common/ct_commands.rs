// Common Test's client_request policy is test-only. Keep the development
// controller's block admission, transaction packing and validation unchanged.
use ae_sync::chain::on_demand::control::{self, Command, Error, Host, Kind, Limits, Reply};

#[derive(Debug)]
pub enum Outcome<B> {
    Value(Reply<B>),
    MempoolNotEmpty,
}

#[derive(Debug)]
pub struct Report<B, E> {
    pub produced: Vec<B>,
    pub result: Result<Outcome<B>, Error<E>>,
}

pub fn run<H: Host>(
    mut command: Command,
    host: &mut H,
    limits: Limits,
) -> Report<H::Block, H::Error> {
    let mut produced = Vec::new();
    let result = (|| {
        match &mut command {
            Command::EmptyPool => {
                if host.pool_empty().map_err(Error::Host)? {
                    return Ok(Outcome::Value(Reply::Blocks(Vec::new())));
                }
                let one = control::run(
                    Command::Blocks {
                        kind: Kind::Micro,
                        count: 1,
                    },
                    host,
                    limits,
                );
                produced = one.produced;
                one.result?;
                if !host.pool_empty().map_err(Error::Host)? {
                    return Ok(Outcome::MempoolNotEmpty);
                }
                // EmptyPool includes the preliminary key omitted by Blocks(Micro).
                return Ok(Outcome::Value(Reply::Blocks(produced.clone())));
            }
            Command::Until { hashes, .. } => {
                // Only encoded th_ targets can match. Before normalizing raw
                // inputs, charge their full size against the original limits.
                if hashes.len() > limits.hashes
                    || hashes
                        .iter()
                        .try_fold(limits.hash_bytes, |remaining, h| {
                            remaining.checked_sub(h.len())
                        })
                        .is_none()
                {
                    return Err(Error::ResourceLimit);
                }
                for target in hashes {
                    if target.len() == 32 {
                        // Keep one unmatchable entry for each raw hash. Dropping
                        // it would incorrectly turn a mixed request into success.
                        target.clear();
                    }
                }
            }
            _ => {}
        }
        let report = control::run(command, host, limits);
        produced = report.produced;
        report.result.map(Outcome::Value)
    })();
    Report { produced, result }
}
