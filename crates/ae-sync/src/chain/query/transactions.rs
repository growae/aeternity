use ae_chain::repository::retention::Reachability;
// aec_db:find_tx_with_location / aehttp_dispatch_ext, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::*;
use ae_chain::repository::{Read, View};
use ae_mempool::pool::{Location, Signed};
use ae_storage::pool::Stored;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request {
    Hash(Hash256),
    Info(Hash256),
    Micro(Hash256),
    // None denotes a positive index larger than usize, never a wrapped value.
    MicroIndex { hash: Hash256, index: Option<usize> },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Info {
        kind: ae_tx::TransactionKind,
        info: Result<ae_chain::transaction_info::Info, ae_chain::transaction_info::Error>,
    },
    NotMined,
    Transaction {
        transaction: Box<Signed>,
        header: Option<Header>,
    },
    Transactions {
        transactions: Vec<Signed>,
        header: Header,
    },
    MissingTransaction,
    MissingBlock,
    InvalidIndex,
}

pub fn read<S: Read>(view: View<S>, request: Request) -> Result<Reply, repository::Error> {
    read_with_gc(view, request, Some(Reachability::from(true)), &mut None)
}

fn read_with_gc<S: Read>(
    view: View<S>,
    request: Request,
    reachability: Option<Reachability>,
    selected: &mut Option<Location>,
) -> Result<Reply, repository::Error> {
    let hash = match request {
        Request::Hash(hash) | Request::Info(hash) => {
            let stored = Stored::load(view)?;
            return match stored.find_transaction(hash)? {
                None => Ok(Reply::MissingTransaction),
                Some((location, transaction)) => {
                    *selected = Some(location);
                    if matches!(request, Request::Info(_)) {
                        let Location::Block(block) = location else {
                            return Ok(Reply::NotMined);
                        };
                        use ae_chain::transaction_info as info;
                        let result =
                            info::repository::Reader::new(stored.chain(), Default::default())
                                .and_then(|provider| {
                                    let mut provider = provider.with_reachability(reachability);
                                    info::select(
                                        &transaction,
                                        block,
                                        &mut provider,
                                        Default::default(),
                                    )
                                });
                        return Ok(Reply::Info {
                            kind: transaction.transaction().view().kind(),
                            info: result,
                        });
                    }
                    let header = match location {
                        Location::Pool => None,
                        Location::Block(block) => Some(stored.chain().require_header(block)?),
                        _ => return Err(repository::Error::Corrupt("located transaction")),
                    };
                    Ok(Reply::Transaction {
                        transaction: Box::new(transaction),
                        header,
                    })
                }
            };
        }
        Request::Micro(hash) | Request::MicroIndex { hash, .. } => hash,
    };
    let Some(Block::Micro(micro)) = view.block(hash)? else {
        return Ok(Reply::MissingBlock);
    };
    let header = Header::Micro(micro.header);
    match request {
        Request::Micro(_) => Ok(Reply::Transactions {
            transactions: micro.transactions,
            header,
        }),
        Request::MicroIndex { index, .. } => {
            let Some(index) = index
                .and_then(|i| i.checked_sub(1))
                .filter(|i| *i < micro.transactions.len())
            else {
                return Ok(Reply::InvalidIndex);
            };
            // Consume in stored order, including duplicate transaction entries.
            let transaction = micro
                .transactions
                .into_iter()
                .nth(index)
                .expect("checked index");
            Ok(Reply::Transaction {
                transaction: Box::new(transaction),
                header: Some(header),
            })
        }
        Request::Hash(_) | Request::Info(_) => unreachable!(),
    }
}

#[derive(Clone, Copy)]
enum Scope {
    Any,
    Micro,
    Hash,
    Info,
}

pub struct Permit<'a, O> {
    importer: &'a Importer<O>,
    reservation: blocking::Reservation,
    reachability: Option<Reachability>,
    scope: Scope,
}
impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    // Rendering executes on the same joined worker as the database read.
    // Reserve before API hash validation. Rendering credit is supplied by the
    // adapter and added to the repository read admission estimate.
    pub fn transaction_query(&self, rendering_bytes: usize) -> Result<Permit<'_, O>, Error> {
        self.reserve_transactions(rendering_bytes, Scope::Any)
    }
    // Both the location and the signed transaction come from one database
    // snapshot, including pending membership. No pool actor call is needed.
    pub fn transaction_hash_query(&self, rendering_bytes: usize) -> Result<Permit<'_, O>, Error> {
        self.reserve_transactions(rendering_bytes, Scope::Hash)
    }
    // The receipt, transaction location and GC state are read from one
    // committed view. During a download they can share the snapshot worker.
    pub fn transaction_info_query(&self, rendering_bytes: usize) -> Result<Permit<'_, O>, Error> {
        self.reserve_transactions(rendering_bytes, Scope::Info)
    }
    // The adapter already knows the route before it validates the hash.
    pub fn micro_transaction_query(&self, rendering_bytes: usize) -> Result<Permit<'_, O>, Error> {
        self.reserve_transactions(rendering_bytes, Scope::Micro)
    }
    fn reserve_transactions(
        &self,
        rendering_bytes: usize,
        scope: Scope,
    ) -> Result<Permit<'_, O>, Error> {
        self.check_open()?;
        let config = &self.context.config;
        let reads = self.context.db.read_config();
        let weight = reads
            .max_block_bytes
            .checked_add(reads.max_transaction_record_bytes)
            .and_then(|n| n.checked_add(config.messages.work_bytes))
            .and_then(|n| n.checked_add(rendering_bytes))
            .ok_or(Error::Busy)?;
        Ok(Permit {
            importer: self,
            reservation: match scope {
                Scope::Any => self.jobs.reserve(weight)?,
                Scope::Micro | Scope::Hash | Scope::Info => self.reserve_snapshot(weight)?,
            },
            scope,
            reachability: Some(Reachability::from(true)),
        })
    }
}
impl<O: MapOrder + Send + Sync + 'static> Permit<'_, O> {
    pub fn with_reachability(mut self, access: Option<Reachability>) -> Self {
        self.reachability = access;
        self
    }
    pub fn submit<T: Send + 'static>(
        self,
        request: Request,
        render: impl FnOnce(Reply) -> T + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.submit_located(request, move |reply, _| render(reply))
    }
    // Hash and info queries return their location from the same lookup as
    // the body, even when the transaction has no call info. Microblock
    // responses are addressed by block hash and leave the location unset.
    pub fn submit_located<T: Send + 'static>(
        self,
        request: Request,
        render: impl FnOnce(Reply, Option<Location>) -> T + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        self.importer.check_open()?;
        match (self.scope, request) {
            (Scope::Any, _)
            | (Scope::Hash, Request::Hash(_))
            | (Scope::Info, Request::Info(_))
            | (Scope::Micro, Request::Micro(_) | Request::MicroIndex { .. }) => {}
            _ => return Err(Error::Configuration),
        }
        let context = self.importer.context.clone();
        let reachability = self.reachability;
        let pending = self.reservation.submit(move |cancel| {
            context.check(&cancel, None)?;
            let mut location = None;
            let reply = read_with_gc(context.db.view()?, request, reachability, &mut location)?;
            context.check(&cancel, None)?;
            let result = render(reply, location);
            context.check(&cancel, None)?;
            Ok(result)
        })?;
        Ok(Ticket {
            pending,
            timeout: self.importer.context.config.timeout,
        })
    }
}
