// aec_split_check, aeternity fa2a6d7. ISC: repository LICENSE.
// This console diagnostic deliberately retains its historical 109/1000 split.
use crate::repository::{self as repo, Read, View, point};
use ae_codec::api;
use ae_types::{Hash256, Unsigned};

mod repository;
#[cfg(test)]
mod tests;

pub const MAINNET_ACCOUNT: &str = "ak_2KAcA2Pp1nrR8Wkt3FtCkReGzAi8vJ9Snxa4PcmrthVx8AhPe8";
pub const TESTNET_ACCOUNT: &str = "ak_2A3PZPfMC2X7ZVy4qGXz2xh2Lbh79Q4UvZ5fdH7QVFocEgcKzU";
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Operation {
    RunMainnet,
    RunTestnet,
    BalanceMainnet,
    BalanceTestnet,
    Balance(String),
    Rewards,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub height: i128,
    pub operation: Operation,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Amount(Unsigned),
    Matches(bool),
}
#[derive(Debug, Clone, Copy)]
pub struct Rules<'a> {
    pub fortuna_height: Option<u64>,
    pub reward_delay: u64,
    // aec_coinbase dispatches using the configured consensus family.
    // Borrow the captured value; inspect its size only if a reward row needs it.
    pub fixed_coinbase: Option<&'a Unsigned>,
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub reads: point::Limits,
    pub rows: usize,
    pub integer_bytes: usize,
    pub identifier_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            // Cumulative I/O, not resident memory. Each row is discarded before
            // the next; two million rows admit the current historical range.
            reads: point::Limits {
                read_bytes: usize::try_from(64u64 << 30).unwrap_or(usize::MAX),
                reads: 20_000_000,
                node_bytes: 1 << 20,
                value_bytes: 1 << 20,
                rlp: ae_codec::rlp::DecodeLimits {
                    max_input_bytes: 1 << 20,
                    max_items: 8192,
                    max_depth: 64,
                },
            },
            rows: 2_000_000,
            integer_bytes: 4096,
            identifier_bytes: 1024,
        }
    }
}
impl Limits {
    pub fn retained_weight(&self, config: &repo::ReadConfig) -> Result<usize, Error> {
        [
            (1usize, config.header_read_weight()?),
            (16, self.reads.node_bytes),
            (16, self.reads.value_bytes),
            (512, self.reads.rlp.max_items),
            (
                24,
                self.integer_bytes
                    .checked_add(16)
                    .ok_or(Error::ResourceLimit)?,
            ),
            (8, self.identifier_bytes),
            (1, 2 << 20),
        ]
        .into_iter()
        .try_fold(0usize, |n, (count, bytes)| {
            n.checked_add(count.checked_mul(bytes).ok_or(Error::ResourceLimit)?)
                .ok_or(Error::ResourceLimit)
        })
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    MissingFortuna,
    InvalidRange,
    InvalidHeight,
    MissingSelected(i128),
    MissingState(Hash256),
    InvalidIdentifier,
    AccountNotFound,
    MissingFees(Hash256),
    Fraud { key: Hash256, value: Option<bool> },
    MissingHeader(Hash256),
    ResourceLimit,
    Interrupted,
    Backend(repo::Error),
}
impl From<repo::Error> for Error {
    fn from(error: repo::Error) -> Self {
        match error {
            repo::Error::ResourceLimit | repo::Error::Trie(ae_trie::Error::ResourceLimit) => {
                Self::ResourceLimit
            }
            error => Self::Backend(error),
        }
    }
}

// One immutable view; named-network operations select an account, not a new
// network profile. There is no current developer-reward allocator here.
pub fn execute<S: Read>(
    view: &View<S>,
    request: &Request,
    rules: Rules<'_>,
    limits: Limits,
    check: impl FnMut() -> Result<(), Error>,
) -> Result<Reply, Error> {
    let mut source = repository::Source::new(view, rules, limits, check)?;
    evaluate(&mut source, request, limits)
}
trait Source {
    type State;
    fn check(&mut self) -> Result<(), Error>;
    fn fortuna_height(&mut self) -> Result<Option<u64>, Error>;
    fn reward_delay(&mut self) -> Result<u64, Error>;
    fn selected_previous(&mut self, height: i128) -> Result<Option<Hash256>, Error>;
    fn state(&mut self, hash: Hash256) -> Result<Option<Self::State>, Error>;
    fn account(&mut self, state: Self::State, key: &[u8]) -> Result<Option<Unsigned>, Error>;
    fn fees(&mut self, hash: Hash256) -> Result<Option<Unsigned>, Error>;
    fn coinbase(&mut self, height: u64) -> Result<Unsigned, Error>;
    fn fraud(&mut self, hash: Hash256) -> Result<Option<bool>, Error>;
    fn previous_key(&mut self, hash: Hash256) -> Result<Option<Hash256>, Error>;
}
fn bounded(value: Unsigned, limits: Limits) -> Result<Unsigned, Error> {
    if value.as_bytes().len() > limits.integer_bytes {
        Err(Error::ResourceLimit)
    } else {
        Ok(value)
    }
}
fn balance<S: Source>(
    source: &mut S,
    height: i128,
    account: &str,
    limits: Limits,
) -> Result<Unsigned, Error> {
    source.check()?;
    let next = height.checked_add(1).ok_or(Error::InvalidHeight)?;
    let hash = source
        .selected_previous(next)?
        .ok_or(Error::MissingSelected(next))?;
    let state = source.state(hash)?.ok_or(Error::MissingState(hash))?;
    // The native module ignores the decoded type, including foreign prefixes
    // with an account-sized payload. State acquisition precedes decoding.
    let (_, key) = api::decode_with_limit(account, limits.identifier_bytes).map_err(|error| {
        if matches!(error, api::ApiError::ResourceLimit) {
            Error::ResourceLimit
        } else {
            Error::InvalidIdentifier
        }
    })?;
    bounded(
        source.account(state, &key)?.ok_or(Error::AccountNotFound)?,
        limits,
    )
}
fn rewards<S: Source>(source: &mut S, height: i128, limits: Limits) -> Result<Unsigned, Error> {
    source.check()?;
    let start = i128::from(source.fortuna_height()?.ok_or(Error::MissingFortuna)?) + 1;
    let last = height
        .checked_sub(i128::from(source.reward_delay()?))
        .ok_or(Error::InvalidRange)?;
    if last == start - 1 {
        return Ok(Unsigned::from(0u64));
    }
    if last < start - 1 {
        return Err(Error::InvalidRange);
    }
    let count = last
        .checked_sub(start)
        .and_then(|n| n.checked_add(1))
        .and_then(|n| usize::try_from(n).ok())
        .ok_or(Error::ResourceLimit)?;
    if count > limits.rows {
        return Err(Error::ResourceLimit);
    }
    let mut sum = Unsigned::from(0u64);
    for row in start..=last {
        source.check()?;
        let next = row.checked_add(1).ok_or(Error::InvalidHeight)?;
        let hash = source
            .selected_previous(next)?
            .ok_or(Error::MissingSelected(next))?;
        let fees = bounded(source.fees(hash)?.ok_or(Error::MissingFees(hash))?, limits)?;
        let first = fees.mul_u64(4).div_rem_u64(10).expect("nonzero divisor").0;
        let second = fees.checked_sub(&first).expect("nonnegative fee remainder");
        let split = |n: &Unsigned| n.mul_u64(109).div_rem_u64(1000).expect("nonzero divisor").0;
        let first = split(&first);
        let second = split(&second);
        let coin = bounded(
            source.coinbase(u64::try_from(row).map_err(|_| Error::InvalidHeight)?)?,
            limits,
        )?;
        let coin = split(&coin);
        let fraud = source.fraud(hash)?;
        if fraud != Some(false) {
            return Err(Error::Fraud {
                key: hash,
                value: fraud,
            });
        }
        let previous = source
            .previous_key(hash)?
            .ok_or(Error::MissingHeader(hash))?;
        let fraud = source.fraud(previous)?;
        if fraud != Some(false) {
            return Err(Error::Fraud {
                key: previous,
                value: fraud,
            });
        }
        sum = bounded(sum.add(&first).add(&second).add(&coin), limits)?;
    }
    Ok(sum)
}
fn evaluate<S: Source>(source: &mut S, request: &Request, limits: Limits) -> Result<Reply, Error> {
    use Operation::*;
    Ok(match &request.operation {
        Rewards => Reply::Amount(rewards(source, request.height, limits)?),
        Balance(account) => Reply::Amount(balance(source, request.height, account, limits)?),
        BalanceMainnet => Reply::Amount(balance(source, request.height, MAINNET_ACCOUNT, limits)?),
        BalanceTestnet => Reply::Amount(balance(source, request.height, TESTNET_ACCOUNT, limits)?),
        RunMainnet | RunTestnet => {
            let account = if request.operation == RunMainnet {
                MAINNET_ACCOUNT
            } else {
                TESTNET_ACCOUNT
            };
            let actual = balance(source, request.height, account, limits)?;
            let expected = rewards(source, request.height, limits)?;
            Reply::Matches(actual == expected)
        }
    })
}
