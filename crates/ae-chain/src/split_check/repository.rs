use super::{Error, Limits, Rules};
use crate::repository::{
    self as repo, Read, Record, View,
    point::{self, Meter},
};
use ae_codec::{headers::Header, rlp};
use ae_state::accounts::Account;
use ae_trie::{Nibbles, Trie, Value};
use ae_types::{AccountPublicKey, Hash256, Unsigned};

pub(super) struct Source<'a, S, F> {
    view: View<Meter<S>>,
    rules: Rules<'a>,
    limits: Limits,
    check: F,
}
impl<'a, S: Read, F: FnMut() -> Result<(), Error>> Source<'a, S, F> {
    pub(super) fn new(
        view: &View<S>,
        rules: Rules<'a>,
        limits: Limits,
        mut check: F,
    ) -> Result<Self, Error> {
        check()?;
        Ok(Self {
            view: point::view(view, limits.reads)?,
            rules,
            limits,
            check,
        })
    }
    fn record(&mut self, hash: Hash256) -> Result<Option<Record>, Error> {
        (self.check)()?;
        let Some(bytes) = self.view.source().get(&repo::key(repo::RECORDS, hash.0))? else {
            return Ok(None);
        };
        rlp::decode_with_limits(&bytes, self.limits.reads.rlp)
            .map_err(|error| repo::Error::Trie(error.into()))?;
        Ok(Some(Record::decode(&bytes)?))
    }
}
impl<S: Read, F: FnMut() -> Result<(), Error>> super::Source for Source<'_, S, F> {
    type State = Option<Hash256>;
    fn check(&mut self) -> Result<(), Error> {
        (self.check)()
    }
    fn fortuna_height(&mut self) -> Result<Option<u64>, Error> {
        Ok(self.rules.fortuna_height)
    }
    fn reward_delay(&mut self) -> Result<u64, Error> {
        Ok(self.rules.reward_delay)
    }
    fn selected_previous(&mut self, height: i128) -> Result<Option<Hash256>, Error> {
        self.check()?;
        let height = u64::try_from(height).map_err(|_| Error::InvalidHeight)?;
        let Some(hash) = self.view.canonical_key(height)? else {
            return Ok(None);
        };
        match self.view.require_header(hash)? {
            Header::Key(header) if header.common.height == height => {
                Ok(Some(Hash256(header.common.previous_key_hash)))
            }
            _ => Err(repo::Error::Corrupt("split-check selected key").into()),
        }
    }
    fn state(&mut self, hash: Hash256) -> Result<Option<Self::State>, Error> {
        let Some(record) = self.record(hash)? else {
            return Ok(None);
        };
        if record.roots.state.hash().0 != self.view.require_header(hash)?.common().state_hash {
            return Err(repo::Error::Corrupt("split-check state binding").into());
        }
        // aec_trees:deserialize_from_db checks each root before the identifier
        // is decoded. Preserve that order, including both expiry caches.
        for root in [
            record.roots.state.contracts,
            record.roots.state.calls,
            record.roots.state.channels,
            record.roots.state.names,
            record.roots.names,
            record.roots.state.oracles,
            record.roots.oracles,
            record.roots.state.accounts,
        ] {
            self.check()?;
            Trie::from_root(root, self.view.source().clone()).map_err(repo::Error::from)?;
        }
        Ok(Some(record.roots.state.accounts))
    }
    fn account(&mut self, root: Self::State, key: &[u8]) -> Result<Option<Unsigned>, Error> {
        self.check()?;
        let tree = Trie::from_root_lazy(root, self.view.source().clone());
        let Some(value) = tree
            .get(&Nibbles::from_bytes(key))
            .map_err(repo::Error::from)?
        else {
            return Ok(None);
        };
        let Value::Bytes(bytes) = value else {
            return Err(repo::Error::Corrupt("split-check account value").into());
        };
        rlp::decode_with_limits(&bytes, self.limits.reads.rlp)
            .map_err(|error| repo::Error::Trie(error.into()))?;
        let key: [u8; 32] = key
            .try_into()
            .map_err(|_| repo::Error::Corrupt("split-check account key"))?;
        let account = Account::deserialize(AccountPublicKey(key), &bytes)
            .map_err(|_| repo::Error::Corrupt("split-check account"))?;
        Ok(Some(account.balance().clone()))
    }
    fn fees(&mut self, hash: Hash256) -> Result<Option<Unsigned>, Error> {
        Ok(self.record(hash)?.map(|record| record.fees))
    }
    fn coinbase(&mut self, height: u64) -> Result<Unsigned, Error> {
        self.check()?;
        match self.rules.fixed_coinbase {
            Some(value) if value.as_bytes().len() > self.limits.integer_bytes => {
                Err(Error::ResourceLimit)
            }
            Some(value) => Ok(value.clone()),
            None => Ok(ae_protocol::coinbase::mining_reward(&Unsigned::from(
                height,
            ))),
        }
    }
    fn fraud(&mut self, hash: Hash256) -> Result<Option<bool>, Error> {
        Ok(self.record(hash)?.map(|record| record.fraud))
    }
    fn previous_key(&mut self, hash: Hash256) -> Result<Option<Hash256>, Error> {
        self.check()?;
        Ok(self
            .view
            .header(hash)?
            .map(|header| Hash256(header.common().previous_key_hash)))
    }
}
