// Bounded current/pinned inputs for aesc_fsm create preparation, fa2a6d7.
// Copyright (c) 2018, Aeternity Anstalt. ISC notice: LICENSE.
use crate::{
    account,
    repository::{self as repo, point},
};
use ae_protocol::Protocol;
use ae_state::accounts::Account;
use ae_types::{AccountPublicKey, Hash256};

#[derive(Debug)]
pub enum Error {
    Repository(repo::Error),
    Account(account::Error),
    NoTop,
    MissingHeight(u64),
    Protocol,
    Channel(super::Error),
}
impl From<repo::Error> for Error {
    fn from(error: repo::Error) -> Self {
        Self::Repository(error)
    }
}
#[derive(Debug, Clone, Copy)]
pub struct Block {
    pub hash: Hash256,
    pub height: u64,
    pub protocol: Protocol,
}
pub struct Reader<S> {
    view: repo::View<point::Meter<S>>,
    limits: point::Limits,
}
impl<S: repo::Read> Reader<S> {
    pub fn new(view: &repo::View<S>, limits: point::Limits) -> Result<Self, Error> {
        Ok(Self {
            view: point::view(view, limits)?,
            limits,
        })
    }
    fn block(&self, hash: Hash256) -> Result<Block, Error> {
        let header = self.view.require_header(hash)?;
        Ok(Block {
            hash,
            height: header.common().height,
            protocol: Protocol::try_from(header.common().version).map_err(|_| Error::Protocol)?,
        })
    }
    pub fn current(&self) -> Result<Block, Error> {
        self.block(self.view.status().tip.ok_or(Error::NoTop)?)
    }
    pub fn pinned(&self, height: u64) -> Result<Block, Error> {
        let hash = self
            .view
            .canonical_key(height)?
            .ok_or(Error::MissingHeight(height))?;
        self.at(hash)
    }
    pub fn at(&self, hash: Hash256) -> Result<Block, Error> {
        let block = self.block(hash)?;
        // Authenticate the retained root binding without exporting or walking
        // the chain trees. The create callback itself does not read those trees.
        drop(self.view.trees(hash, Default::default())?);
        Ok(block)
    }
    pub fn account(&self, owner: AccountPublicKey) -> Result<Account, Error> {
        account::repository::Reader::new(
            &self.view,
            account::Limits {
                reads: self.limits,
                ..Default::default()
            },
            true,
        )
        .and_then(|reader| reader.account(owner, account::Selection::Current))
        .map_err(Error::Account)
    }
    pub fn channel(&self, channel: [u8; 32]) -> Result<Option<super::Channel>, Error> {
        match super::Reader::new(
            &self.view,
            super::Limits {
                reads: self.limits,
                ..Default::default()
            },
        )
        .and_then(|r| r.query(channel))
        {
            Ok(channel) => Ok(Some(channel)),
            Err(super::Error::NotPresent) => Ok(None),
            Err(error) => Err(Error::Channel(error)),
        }
    }
}
