// aec_trees:sum_total_coin, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use crate::{Trees, accounts, channels, contracts, names, oracles};
use ae_trie::{IteratorOptions, Nibbles, NodeReader, Value};
use ae_types::{AccountPublicKey, Unsigned};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Supply {
    pub accounts: Unsigned,
    pub channels: Unsigned,
    pub contracts: Unsigned,
    pub contract_oracles: Unsigned,
    pub oracles: Unsigned,
    pub oracle_queries: Unsigned,
    pub locked: Unsigned,
    pub auctions: Unsigned,
}
impl Default for Supply {
    fn default() -> Self {
        Self {
            accounts: 0.into(),
            channels: 0.into(),
            contracts: 0.into(),
            contract_oracles: 0.into(),
            oracles: 0.into(),
            oracle_queries: 0.into(),
            locked: 0.into(),
            auctions: 0.into(),
        }
    }
}
impl Supply {
    // Pending beneficiary rewards belong to the selected chain, not its trees.
    pub fn fields(&self) -> [(&'static str, &Unsigned); 8] {
        [
            ("accounts", &self.accounts),
            ("channels", &self.channels),
            ("contracts", &self.contracts),
            ("contract_oracles", &self.contract_oracles),
            ("oracles", &self.oracles),
            ("oracle_queries", &self.oracle_queries),
            ("locked", &self.locked),
            ("auctions", &self.auctions),
        ]
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error<E> {
    Interrupted(E),
    Tree(ae_trie::Error),
    Account(accounts::AccountError),
    Channel(channels::Error),
    Contract(contracts::Error),
    Name(names::Error),
    Oracle(oracles::Error),
    InvalidKey,
    InvalidValue,
}

impl<A: NodeReader, S: NodeReader> Trees<A, S> {
    // The caller owns the immutable snapshot and operational budget. Check is
    // invoked throughout traversal, including skipped and closed-query rows;
    // backing NodeReaders can additionally enforce node/byte limits per read.
    pub fn sum_total_coin<E>(
        &self,
        check: impl FnMut() -> Result<(), E>,
    ) -> Result<Supply, Error<E>> {
        self.sum_total_coin_with_limits(Default::default(), check)
    }
    pub fn sum_total_coin_with_limits<E>(
        &self,
        limits: ae_codec::rlp::DecodeLimits,
        mut check: impl FnMut() -> Result<(), E>,
    ) -> Result<Supply, Error<E>> {
        let mut check = || check().map_err(Error::Interrupted);
        check()?;
        let mut sum = Supply::default();
        // Preserve original evaluation order: channels, auctions, accounts.
        for row in self.channels.tree().iter().with_key_limit(128) {
            check()?;
            let (k, v) = row.map_err(Error::Tree)?;
            let channel = channels::Channel::deserialize(key(&k)?, &bytes(v, limits)?)
                .map_err(Error::Channel)?;
            sum.channels = sum.channels.add(&channel.channel_amount);
        }
        for row in self.names.tree().iter().with_key_limit(128) {
            check()?;
            let (k, v) = row.map_err(Error::Tree)?;
            if k.as_slice().len() % 2 != 0 {
                return Err(Error::InvalidKey);
            }
            // Native auction iteration skips name and commitment keys solely
            // by their byte length. It does not decode their object values.
            if k.as_slice().len() > 64 {
                let auction = names::Auction::deserialize(key(&k)?, &bytes(v, limits)?)
                    .map_err(Error::Name)?;
                sum.auctions = sum.auctions.add(&auction.bid);
            }
        }
        // Account keys arrive in trie order. Adjacent keys often share
        // long empty ranges in the smaller contract and oracle tries.
        let mut contract_at = self.contracts.tree().lookup_cursor();
        let mut oracle_at = self.oracles.tree().lookup_cursor();
        for row in self.accounts.tree().iter().with_key_limit(128) {
            check()?;
            let (k, v) = row.map_err(Error::Tree)?;
            let public_key = key(&k)?;
            let account =
                accounts::Account::deserialize(AccountPublicKey(public_key), &bytes(v, limits)?)
                    .map_err(Error::Account)?;
            // aec_governance:locked_coins_holder_account is the zero key and
            // takes precedence over both contract and oracle membership.
            if public_key == [0; 32] {
                sum.locked = sum.locked.add(account.balance());
                continue;
            }
            check()?;
            let contract = contract_at(&k)
                .map_err(Error::Tree)?
                .map(|value| {
                    contracts::Contract::deserialize(public_key, &bytes(value, limits)?)
                        .map_err(Error::Contract)
                })
                .transpose()?;
            check()?;
            // Native is_oracle checks membership without deserializing it.
            let oracle = oracle_at(&k).map_err(Error::Tree)?.is_some();
            let category = match (contract.is_some(), oracle) {
                (true, true) => &mut sum.contract_oracles,
                (true, false) => &mut sum.contracts,
                (false, true) => &mut sum.oracles,
                (false, false) => &mut sum.accounts,
            };
            *category = category.add(account.balance());
            if oracle {
                sum.oracle_queries = sum
                    .oracle_queries
                    .add(&self.sum_query_fees(public_key, limits, &mut check)?);
            }
            if let Some(contract) = contract {
                sum.contracts = sum.contracts.add(&contract.deposit);
            }
        }
        check()?;
        Ok(sum)
    }

    fn sum_query_fees<E>(
        &self,
        oracle: [u8; 32],
        limits: ae_codec::rlp::DecodeLimits,
        check: &mut impl FnMut() -> Result<(), Error<E>>,
    ) -> Result<Unsigned, Error<E>> {
        let mut after = Nibbles::from_bytes(&oracle);
        let mut sum = Unsigned::from(0);
        loop {
            check()?;
            let mut last = None;
            let mut count = 0;
            // Match the original batches of ten open queries and range ending
            // at the next oracle key. Orphan rows are not prefix-filtered. The
            // caller's checks also bound a nonadvancing native orphan range.
            for row in self
                .oracles
                .tree()
                .iter_with_options(IteratorOptions {
                    after: Some(after.clone()),
                    ..Default::default()
                })
                .with_key_limit(128)
            {
                check()?;
                let (k, v) = row.map_err(Error::Tree)?;
                if k.as_slice().len() % 2 != 0 {
                    return Err(Error::InvalidKey);
                }
                if k.as_slice().len() <= 64 {
                    break;
                }
                let id = key(&Nibbles::new(k.as_slice()[64..].to_vec()).map_err(Error::Tree)?)?;
                let query =
                    oracles::Query::deserialize(id, &bytes(v, limits)?).map_err(Error::Oracle)?;
                if query.is_open() {
                    sum = sum.add(&query.fee);
                    last = Some(id);
                    count += 1;
                    if count == 10 {
                        break;
                    }
                }
            }
            let Some(last) = last else { return Ok(sum) };
            let mut cursor = [0; 64];
            cursor[..32].copy_from_slice(&oracle);
            cursor[32..].copy_from_slice(&last);
            after = Nibbles::from_bytes(&cursor);
        }
    }
}

fn key<const N: usize, E>(key: &Nibbles) -> Result<[u8; N], Error<E>> {
    if key.as_slice().len() != N * 2 {
        return Err(Error::InvalidKey);
    }
    let mut bytes = [0; N];
    for (byte, pair) in bytes.iter_mut().zip(key.as_slice().chunks_exact(2)) {
        *byte = pair[0] << 4 | pair[1];
    }
    Ok(bytes)
}
fn bytes<E>(value: Value, limits: ae_codec::rlp::DecodeLimits) -> Result<Vec<u8>, Error<E>> {
    match value {
        Value::Bytes(bytes) => {
            ae_codec::rlp::decode_with_limits(&bytes, limits).map_err(|e| Error::Tree(e.into()))?;
            Ok(bytes)
        }
        Value::List(_) => Err(Error::InvalidValue),
    }
}
