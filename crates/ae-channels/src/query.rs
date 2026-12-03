// aesc_fsm handle_call_ queries, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use ae_execution::channels::state::{self, ProofKey, State};
use ae_state::{calls::Call, contracts, transport};
use ae_types::{AccountPublicKey, Unsigned};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub enum Request {
    Round,
    Balances(Vec<AccountPublicKey>),
    OffchainState,
    Contract([u8; 32]),
    ContractCall {
        contract: [u8; 32],
        caller: AccountPublicKey,
        round: Unsigned,
    },
    Poi(Vec<ProofKey>),
}
#[derive(Debug)]
pub enum Reply {
    Round(Unsigned),
    Balances(Vec<(AccountPublicKey, Unsigned)>),
    OffchainState(BTreeMap<&'static str, String>),
    Contract {
        contract: Box<contracts::Contract>,
        store: contracts::store::Contents,
    },
    ContractCall(Box<Call>),
    Poi(Vec<u8>),
}
#[derive(Debug)]
pub enum Error {
    NoState,
    NotFound,
    CallNotFound,
    InvalidArguments,
    Capacity,
    State(Box<state::Error>),
    Contract(contracts::Error),
    Transport(transport::Error),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    Ready,
    Postpone,
    NotReady,
    UnknownRequest,
}
pub fn admission(phase: &str, request: &Request) -> Admission {
    if phase == "awaiting_open" {
        return Admission::NotReady;
    }
    if !matches!(request, Request::ContractCall { .. }) || phase == "open" {
        return Admission::Ready;
    }
    if matches!(
        phase,
        "awaiting_signature"
            | "awaiting_locked"
            | "awaiting_update_ack"
            | "awaiting_leave_ack"
            | "mutual_closing"
    ) {
        Admission::Postpone
    } else {
        Admission::UnknownRequest
    }
}
impl Request {
    pub fn input_bytes(&self) -> Result<usize, Error> {
        match self {
            Self::Balances(keys) if keys.len() <= 4096 => Ok(512 + keys.len() * 32),
            Self::Poi(keys) if keys.len() <= 4096 => Ok(512 + keys.len() * 40),
            Self::ContractCall { round, .. } if round.as_bytes().len() > 4096 => {
                Err(Error::Capacity)
            }
            Self::ContractCall { round, .. } if *round == 0.into() => Err(Error::InvalidArguments),
            Self::Balances(_) | Self::Poi(_) => Err(Error::Capacity),
            _ => Ok(8192),
        }
    }
}
// Maximum is an operational response budget. Larger requests may retry with a
// larger budget; it does not change ledger contents or native missing-key rules.
pub fn read(state: &State, request: &Request, maximum: usize) -> Result<Reply, Error> {
    request.input_bytes()?;
    if maximum == 0 || maximum > 16 << 20 {
        return Err(Error::Capacity);
    }
    let limits = transport::Limits {
        max_input_bytes: maximum,
        max_work_bytes: maximum.saturating_mul(4),
        max_items: 65536,
        max_entries: 65536,
        max_depth: 128,
        max_key_bytes: 4096,
    };
    let state_error = |e| match e {
        state::Error::Transport(transport::Error::ResourceLimit) => Error::Capacity,
        e => Error::State(Box::new(e)),
    };
    match request {
        Request::Round => {
            let (n, _) = state.latest_signed().map_err(|_| Error::NoState)?;
            if n.as_bytes().len() > maximum {
                return Err(Error::Capacity);
            }
            Ok(Reply::Round(n))
        }
        Request::Balances(keys) => {
            let mut values = Vec::new();
            let mut used = 0usize;
            for key in keys {
                if let Some(value) = state.balance(*key).map_err(|_| Error::InvalidArguments)? {
                    used = used.saturating_add(96 + value.as_bytes().len());
                    if used > maximum {
                        return Err(Error::Capacity);
                    }
                    values.push((*key, value));
                }
            }
            Ok(Reply::Balances(values))
        }
        Request::OffchainState => {
            // Check combined canonical size before encoding the four API fields.
            let bytes = state.serialize(limits).map_err(state_error)?;
            if bytes.len().saturating_add(2) / 3 * 4 + 512 > maximum {
                return Err(Error::Capacity);
            }
            Ok(Reply::OffchainState(
                state.serialize_for_client(limits).map_err(state_error)?,
            ))
        }
        Request::Contract(key) => {
            let loaded = state
                .trees()
                .contracts
                .lookup(*key, Default::default())
                .map_err(Error::Contract)?
                .ok_or(Error::NotFound)?;
            let record = loaded.contract.serialize().map_err(Error::Contract)?;
            let remaining = maximum
                .checked_sub(record.len() + 512)
                .ok_or(Error::Capacity)?;
            let (store, raw_bytes) = loaded
                .store
                .expect("store requested")
                .subtree_within_bytes(&[], remaining)
                .map_err(|e| {
                    if e == contracts::Error::ResourceLimit {
                        Error::Capacity
                    } else {
                        Error::Contract(e)
                    }
                })?;
            let entries = store
                .len()
                .saturating_mul(std::mem::size_of::<(Vec<u8>, Vec<u8>)>() + 32);
            if raw_bytes.saturating_add(entries) > remaining {
                return Err(Error::Capacity);
            }
            Ok(Reply::Contract {
                contract: Box::new(loaded.contract),
                store,
            })
        }
        Request::ContractCall {
            contract,
            caller,
            round,
        } => {
            let call = state
                .contract_call(*contract, *caller, round)
                .map_err(state_error)?
                .ok_or(Error::CallNotFound)?;
            let collections = call.log.iter().fold(512usize, |n, entry| {
                n.saturating_add(std::mem::size_of::<ae_state::calls::LogEntry>())
                    .saturating_add(
                        entry
                            .topics
                            .len()
                            .saturating_mul(std::mem::size_of::<Vec<u8>>()),
                    )
            });
            if call
                .serialize()
                .map_err(Error::Contract)?
                .len()
                .saturating_add(collections)
                > maximum
            {
                return Err(Error::Capacity);
            }
            Ok(Reply::ContractCall(Box::new(call)))
        }
        Request::Poi(keys) => {
            let proof = state.proof(keys, limits).map_err(|e| match e {
                state::Error::Transport(transport::Error::NotPresent) => Error::NotFound,
                e => state_error(e),
            })?;
            Ok(Reply::Poi(proof.serialize(limits).map_err(|e| {
                if e == transport::Error::ResourceLimit {
                    Error::Capacity
                } else {
                    Error::Transport(e)
                }
            })?))
        }
    }
}
#[cfg(test)]
mod tests;
