// aemon_mon, aemon_mon_on_chain and aemon_mon_gen_stats, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Error, time};
use ae_chain::block::MicroBlock;
use ae_codec::{api, headers::Header};
use ae_tx::TransactionLeaf;
use ae_types::{AccountPublicKey, Hash256};
use num_bigint::BigInt;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Effect {
    Metric(&'static str, BigInt),
    Confirm(Hash256),
    Expire(u64),
    Failure(Error),
}
fn metric(name: &'static str, value: impl Into<BigInt>) -> Effect {
    Effect::Metric(name, value.into())
}
pub(super) fn micro(micro: &MicroBlock, mut emit: impl FnMut(Effect)) -> Result<(), Error> {
    let protocol = ae_protocol::Protocol::try_from(micro.header.common.version)
        .map_err(|_| Error::Data("monitor protocol"))?;
    let height = micro.header.common.height.into();
    let mut total = BigInt::ZERO;
    emit(metric("block.tx.total.micro", micro.transactions.len()));
    for signed in &micro.transactions {
        let tx = signed.transaction();
        let gas = tx.view().gas_limit(&height, protocol);
        total += &gas;
        emit(metric("block.gas.per_tx.micro", gas));
        emit(metric("block.size.per_tx.micro", tx.view().wire_size()));
    }
    emit(metric("block.gas.total.micro", total));
    Ok(())
}
// The composed adapter keeps the original fixture's selected callback order.
// Runtime independently delivers these same two production calculations.
#[cfg(test)]
pub(super) fn generation(
    height: u64,
    micros: &[MicroBlock],
    public_key: AccountPublicKey,
    mut emit: impl FnMut(Effect),
) {
    confirmations(height, micros, public_key, &mut emit);
    generation_statistics(micros, public_key, emit);
}
pub(super) fn confirmations(
    height: u64,
    micros: &[MicroBlock],
    public_key: AccountPublicKey,
    mut emit: impl FnMut(Effect),
) {
    for signed in micros.iter().flat_map(|m| &m.transactions) {
        if signed.transaction().view().origin().ok() != Some(public_key) {
            continue;
        }
        // Native forwarding to the TTL worker precedes payload parsing.
        emit(Effect::Confirm(signed.hash()));
        let delay = match signed.transaction().leaf() {
            TransactionLeaf::Spend(tx) if signed.transaction().layers().is_empty() => {
                payload_height(tx.payload()).map(|origin| BigInt::from(height) - origin)
            }
            _ => Err(Error::Data("monitoring origin transaction is not spend")),
        };
        match delay {
            Ok(delay) => emit(metric("confirmation.delay", delay)),
            Err(error) => {
                // Native catches this callback failure and does not forward TTL.
                // The independent statistics callback still counts every input.
                emit(Effect::Failure(error));
                return;
            }
        }
    }
    emit(Effect::Expire(height));
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::monitor) struct Counts {
    pub total: usize,
    pub monitoring: usize,
    pub microblocks: usize,
}
impl Counts {
    pub(in crate::monitor) fn of(
        micros: &[MicroBlock],
        public_key: impl Into<Option<AccountPublicKey>>,
    ) -> Self {
        Self {
            total: micros.iter().map(|m| m.transactions.len()).sum(),
            monitoring: public_key.into().map_or(0, |public_key| {
                micros
                    .iter()
                    .flat_map(|m| &m.transactions)
                    .filter(|signed| signed.transaction().view().origin().ok() == Some(public_key))
                    .count()
            }),
            microblocks: micros.len(),
        }
    }
    pub(super) fn emit(self, mut emit: impl FnMut(Effect)) {
        emit(metric("gen_stats.tx.total", self.total));
        emit(metric("gen_stats.tx.monitoring", self.monitoring));
        emit(metric("gen_stats.microblocks.total", self.microblocks));
    }
}
#[cfg(test)]
pub(super) fn generation_statistics(
    micros: &[MicroBlock],
    public_key: AccountPublicKey,
    emit: impl FnMut(Effect),
) {
    Counts::of(micros, public_key).emit(emit);
}
pub(super) fn micro_fork(seen: &[Hash256], canonical: &[Hash256]) -> Vec<Effect> {
    let missing = seen.iter().filter(|h| !canonical.contains(h)).count();
    if missing == 0 {
        vec![]
    } else {
        // Native calls this height but passes the number of missing observed
        // hashes, retaining duplicate observations.
        vec![
            metric("forks.micro.count", 1),
            metric("forks.micro.height", missing),
        ]
    }
}
pub(in crate::monitor) fn pos_previous_micro(header: &Header) -> Option<Hash256> {
    let common = header.common();
    (common.previous_hash != common.previous_key_hash).then_some(Hash256(common.previous_hash))
}
// `now` is the actual runtime clock supplied by the owner. The same pure
// calculation accepts the native fixture's fixed clock in offline tests.
pub(super) fn top_metrics(
    header: &Header,
    now: u128,
    difficulty: Option<BigInt>,
    mut emit: impl FnMut(Effect),
) {
    if let Some(delay) = now.checked_sub(u128::from(time(header))).filter(|d| *d > 0) {
        let name = match header {
            Header::Key(_) => "block.propagation_time.key",
            Header::Micro(_) => "block.propagation_time.micro",
        };
        emit(metric(name, delay));
    }
    // Original watcher-local order is propagation, difficulty, previous-time.
    if let Some(difficulty) = difficulty {
        emit(metric("chain.top.difficulty", difficulty));
    }
}
pub(super) fn previous_time_metric(
    header: &Header,
    previous: Option<u64>,
    mut emit: impl FnMut(Effect),
) {
    if let Some(delta) = previous
        .and_then(|p| time(header).checked_sub(p))
        .filter(|d| *d > 0)
    {
        let name = match header {
            Header::Key(_) => "block.time_since_prev.key",
            Header::Micro(_) => "block.time_since_prev.micro",
        };
        emit(metric(name, delta));
    }
}
// Erlang binary_to_integer/1 accepts a single sign and decimal digits.
// BigInt also accepts underscores, which would turn a failed callback into a delay.
fn payload_integer(text: &str, field: &'static str) -> Result<BigInt, Error> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::Data(field));
    }
    text.parse().map_err(|_| Error::Data(field))
}
fn payload_height(payload: &[u8]) -> Result<BigInt, Error> {
    let text = std::str::from_utf8(payload).map_err(|_| Error::Data("monitor payload"))?;
    let fields: Vec<_> = text.split(':').collect();
    if fields.len() != 4 {
        return Err(Error::Data("monitor payload"));
    }
    let height = payload_integer(fields[0], "monitor height")?;
    api::decode(fields[1]).map_err(|_| Error::Data("monitor key hash"))?;
    api::decode(fields[2]).map_err(|_| Error::Data("monitor top hash"))?;
    payload_integer(fields[3], "monitor timestamp")?;
    Ok(height)
}
#[cfg(test)]
mod tests;
