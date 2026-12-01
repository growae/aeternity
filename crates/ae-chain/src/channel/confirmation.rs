// aesc_chain_watcher current_depth/check_req(tx_hash), aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::repository::{self as repo, Read, View, point};
use ae_types::{Hash256, Unsigned};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Progress {
    Confirmed { depth: Unsigned },
    Waiting { check_at: Unsigned },
}
pub fn progress(top: &Unsigned, included: Option<&Unsigned>, minimum: &Unsigned) -> Progress {
    match included {
        None => Progress::Waiting {
            check_at: top.add(&1.into()),
        },
        Some(height) => match top.checked_sub(height) {
            Ok(depth) if &depth >= minimum => Progress::Confirmed { depth },
            _ => Progress::Waiting {
                check_at: height.add(minimum),
            },
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Inclusion {
    pub block: Hash256,
    pub height: u64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observation {
    pub revision: u64,
    pub tip: Hash256,
    pub height: u64,
    pub inclusion: Option<Inclusion>,
}
impl Observation {
    pub fn progress(&self, minimum: &Unsigned) -> Progress {
        progress(
            &self.height.into(),
            self.inclusion
                .as_ref()
                .map(|i| Unsigned::from(i.height))
                .as_ref(),
            minimum,
        )
    }
}

// Canonical location and membership indices are committed atomically with the
// selected tip. Read all of them from one snapshot; side-branch storage alone
// is never confirmation. No state-tree scan or full transaction decode is needed.
pub fn observe<S: Read>(
    view: &View<S>,
    transaction: Hash256,
    limits: point::Limits,
) -> Result<Observation, repo::Error> {
    let view = point::view(view, limits)?;
    let status = view.status();
    let tip = status.tip.ok_or(repo::Error::Uninitialized)?;
    let height = view.require_header(tip)?.common().height;
    let inclusion = match view.location(transaction)? {
        None => None,
        Some(block) => {
            if !view.is_canonical(block)? {
                return Err(repo::Error::Corrupt("noncanonical transaction location"));
            }
            let included_height = view.require_header(block)?.common().height;
            if included_height > height {
                return Err(repo::Error::Corrupt("transaction location ahead of tip"));
            }
            Some(Inclusion {
                block,
                height: included_height,
            })
        }
    };
    Ok(Observation {
        revision: status.revision,
        tip,
        height,
        inclusion,
    })
}

#[cfg(test)]
mod tests;
