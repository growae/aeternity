// aec_chain / aehttp_dispatch_ext block queries, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::*;
use ae_chain::repository::{HeaderRecord, Read, View, serving};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request {
    Top,
    CurrentKey,
    KeyHash(Hash256),
    KeyHeight(u128),
    MicroHeader(Hash256),
    MicroCount(Hash256),
    CurrentGeneration,
    GenerationHash(Hash256),
    GenerationHeight(u128),
}
impl Request {
    fn header_only(self) -> bool {
        matches!(
            self,
            Self::Top | Self::CurrentKey | Self::KeyHash(_) | Self::KeyHeight(_)
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Key,
    Micro,
}
impl Kind {
    fn of(header: &Header) -> Self {
        match header {
            Header::Key(_) => Self::Key,
            Header::Micro(_) => Self::Micro,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientHeader {
    pub header: Header,
    pub previous: Kind,
    pub seal_present: Option<bool>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Missing {
    Block,
    Previous,
    Key,
    Micro,
    ChainTooShort,
    NotOnChain,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Header(ClientHeader),
    Count(usize),
    Generation {
        key: ClientHeader,
        micros: Vec<Hash256>,
    },
    Missing(Missing),
}

fn header<S: Read>(
    view: &View<S>,
    record: HeaderRecord,
    genesis: bool,
) -> Result<Reply, repository::Error> {
    let HeaderRecord {
        header,
        seal_present,
    } = record;
    let previous = if genesis && header.common().height == 0 {
        Kind::Key
    } else {
        let Some(previous) = view.header(Hash256(header.common().previous_hash))? else {
            return Ok(Reply::Missing(Missing::Previous));
        };
        Kind::of(&previous)
    };
    Ok(Reply::Header(ClientHeader {
        header,
        previous,
        seal_present,
    }))
}
fn canonical<S: Read>(view: &View<S>, height: u128) -> Result<Option<Hash256>, repository::Error> {
    match u64::try_from(height) {
        Ok(height) => view.canonical_key(height),
        Err(_) => Ok(None),
    }
}
// Pure selection on a caller-owned immutable view. Runtime callers use
// Importer::blocks, which reserves and joins the storage work.
pub fn read<S: Read>(
    view: &View<S>,
    request: Request,
    limits: serving::Limits,
) -> Result<Reply, repository::Error> {
    let missing = |why| Ok(Reply::Missing(why));
    // Top and key lookups need only authenticated header records. The explicit
    // microblock route uses get_micro_block_by_hash in aehttp_dispatch_ext.
    let record = match request {
        Request::Top | Request::CurrentKey => {
            let Some(top) = view.status().tip else {
                return missing(Missing::Block);
            };
            let record = view
                .header_record(top)?
                .ok_or(repository::Error::Missing(top))?;
            if request == Request::CurrentKey
                && let Header::Micro(micro) = &record.header
            {
                view.header_record(Hash256(micro.common.previous_key_hash))?
            } else {
                Some(record)
            }
        }
        Request::KeyHash(hash) => view.header_record(hash)?,
        Request::MicroHeader(hash) => {
            let Some(Block::Micro(micro)) = view.block(hash)? else {
                return missing(Missing::Micro);
            };
            return header(
                view,
                HeaderRecord {
                    header: Header::Micro(micro.header),
                    seal_present: None,
                },
                false,
            );
        }
        Request::KeyHeight(height) => {
            let Some(hash) = canonical(view, height)? else {
                return missing(Missing::ChainTooShort);
            };
            view.header_record(hash)?
        }
        Request::MicroCount(hash) => {
            return match view.block(hash)? {
                Some(Block::Micro(micro)) => Ok(Reply::Count(micro.transactions.len())),
                _ => missing(Missing::Micro),
            };
        }
        Request::CurrentGeneration | Request::GenerationHash(_) | Request::GenerationHeight(_) => {
            let hash = match request {
                Request::GenerationHash(hash) => hash,
                Request::GenerationHeight(height) => {
                    let Some(hash) = canonical(view, height)? else {
                        return missing(Missing::ChainTooShort);
                    };
                    hash
                }
                _ => {
                    let top = view.status().tip.ok_or(repository::Error::Uninitialized)?;
                    let height = view.require_header(top)?.common().height;
                    let Some(hash) = view.canonical_key(height)? else {
                        return missing(Missing::Block);
                    };
                    hash
                }
            };
            let Some(generation) = serving::generation_summary(view, hash, true, limits)? else {
                return missing(if matches!(request, Request::GenerationHash(_)) {
                    Missing::NotOnChain
                } else {
                    Missing::Block
                });
            };
            let key = view
                .header_record(hash)?
                .ok_or(repository::Error::Missing(hash))?;
            return match header(view, key, true)? {
                Reply::Header(key) => Ok(Reply::Generation {
                    key,
                    micros: generation.micros,
                }),
                reply => Ok(reply),
            };
        }
    };
    let Some(record) = record else {
        return missing(Missing::Block);
    };
    match (&record.header, request) {
        (Header::Micro(_), Request::KeyHash(_)) => missing(Missing::Key),
        _ => header(view, record, true),
    }
}

pub struct Permit<'a, O> {
    importer: &'a Importer<O>,
    reservation: blocking::Reservation,
    header_only: bool,
    limits: serving::Limits,
}
enum Budget {
    Header,
    Full,
    HttpSnapshot,
}
impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    // Reserve before callback-level parameter decoding, matching the native
    // read queue. Dropping a permit on an invalid hash releases its budget.
    pub fn block_query(&self) -> Result<Permit<'_, O>, Error> {
        self.reserve_blocks(Budget::HttpSnapshot)
    }
    pub fn block_header_query(&self) -> Result<Permit<'_, O>, Error> {
        self.reserve_blocks(Budget::Header)
    }
    fn reserve_blocks(&self, budget: Budget) -> Result<Permit<'_, O>, Error> {
        let context = &self.context;
        let limits = serving::Limits {
            items: context.config.blocks.min(context.config.messages.items),
            bytes: context
                .config
                .messages
                .body_bytes
                .min(context.config.messages.work_bytes),
        };
        let header_only = matches!(budget, Budget::Header);
        let reservation = if header_only {
            self.reserve_header()?
        } else {
            // Hash vector capacity is retained alongside a single full-block read.
            let weight = limits
                .items
                .checked_mul(64)
                .and_then(|n| n.checked_add(context.config.messages.body_bytes))
                .and_then(|n| n.checked_add(context.config.messages.work_bytes))
                .ok_or(Error::Busy)?;
            self.check_open()?;
            if matches!(budget, Budget::HttpSnapshot) {
                self.reserve_snapshot(weight)?
            } else {
                self.jobs.reserve(weight)?
            }
        };
        Ok(Permit {
            importer: self,
            header_only,
            reservation,
            limits,
        })
    }
    pub fn blocks(&self, request: Request) -> Result<Ticket<Reply>, Error> {
        let budget = if request.header_only() {
            Budget::Header
        } else {
            Budget::Full
        };
        self.reserve_blocks(budget)?.submit(request)
    }
    pub fn micro_blocks_between(&self, from: u64, to: u64) -> Result<Ticket<Vec<Block>>, Error> {
        self.reserve_blocks(Budget::Full)?
            .submit_micro_history(from, to)
    }
}
impl<O: MapOrder + Send + Sync + 'static> Permit<'_, O> {
    // Uses the same read-job and byte reservations as other block queries.
    // wait_retained keeps those credits with the full returned block bodies.
    pub fn submit_micro_history(self, from: u64, to: u64) -> Result<Ticket<Vec<Block>>, Error> {
        self.importer.check_open()?;
        let context = self.importer.context.clone();
        if self.header_only {
            return Err(Error::Configuration);
        }
        let limits = serving::MicroHistoryLimits {
            key_headers: self.limits.items,
            blocks: self.limits,
        };
        let pending = self.reservation.submit(move |cancel| {
            context.check(&cancel, None)?;
            let view = context.db.view()?;
            let reply = serving::micro_blocks_between(&view, from, to, limits)?;
            context.check(&cancel, None)?;
            Ok(reply)
        })?;
        Ok(Ticket {
            pending,
            timeout: self.importer.context.config.timeout,
        })
    }
    pub fn submit(self, request: Request) -> Result<Ticket<Reply>, Error> {
        self.importer.check_open()?;
        let context = self.importer.context.clone();
        if self.header_only && !request.header_only() {
            return Err(Error::Configuration);
        }
        let limits = self.limits;
        let pending = self.reservation.submit(move |cancel| {
            context.check(&cancel, None)?;
            let view = context.db.view()?;
            let reply = read(&view, request, limits)?;
            context.check(&cancel, None)?;
            Ok(reply)
        })?;
        Ok(Ticket {
            pending,
            timeout: self.importer.context.config.timeout,
        })
    }
}
