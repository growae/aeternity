// aesc_chain_watcher:check_req(close/unlock), aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Channel, Limits, Reader};
use crate::repository::{Read, View};
use ae_types::{Hash256, Unsigned};

// Only the status fields used by close/unlock decisions. Full watcher status
// and callback payloads also carry version, transaction and client metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    Absent,
    Active,
    Locked { until: Unsigned },
}
impl Status {
    pub fn from_channel(channel: Option<&Channel>) -> Self {
        match channel {
            None => Self::Absent,
            Some(channel) if channel.is_active() => Self::Active,
            Some(channel) => Self::Locked {
                until: channel.locked_until.clone(),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mode {
    Close { minimum_depth: Unsigned },
    Unlock,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Progress {
    Unchanged,
    Waiting { check_at: Unsigned },
    MinimumDepth,
    Unlocked,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Completed,
    // The original unlock handler raises case_clause for these statuses.
    // Preserve a failure instead of inventing an unlocked notification.
    InvalidUnlockStatus(Status),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    mode: Mode,
    locked_until: Option<Unsigned>,
    check_at: Option<Unsigned>,
    completed: bool,
}
impl Request {
    pub fn new(mode: Mode) -> Self {
        Self {
            mode,
            locked_until: None,
            check_at: None,
            completed: false,
        }
    }
    pub fn mode(&self) -> &Mode {
        &self.mode
    }
    pub fn locked_until(&self) -> Option<&Unsigned> {
        self.locked_until.as_ref()
    }
    pub fn check_at(&self) -> Option<&Unsigned> {
        self.check_at.as_ref()
    }
    pub fn is_complete(&self) -> bool {
        self.completed
    }
    // The caller selects requests affected by the native fork audit. A global
    // reset on every fork would incorrectly discard unaffected cached heights.
    pub fn reset_for_fork(&mut self) -> Result<(), Error> {
        if self.completed {
            return Err(Error::Completed);
        }
        self.locked_until = None;
        self.check_at = None;
        Ok(())
    }
    // One native check, not a polling loop or scheduling decision. In
    // particular, first discovering a close never completes it in this call.
    pub fn check(&mut self, top: &Unsigned, status: &Status) -> Result<Progress, Error> {
        if self.completed {
            return Err(Error::Completed);
        }
        let progress = match &self.mode {
            Mode::Close { minimum_depth } => {
                if let Some(until) = &self.locked_until {
                    let check_at = until.add(minimum_depth);
                    if top >= &check_at {
                        Progress::MinimumDepth
                    } else {
                        Progress::Waiting { check_at }
                    }
                } else {
                    let until = match status {
                        Status::Active => return Ok(Progress::Unchanged),
                        Status::Absent => top.clone(),
                        Status::Locked { until } => until.clone(),
                    };
                    let check_at = until.add(minimum_depth);
                    self.locked_until = Some(until);
                    Progress::Waiting { check_at }
                }
            }
            Mode::Unlock => match status {
                Status::Locked { until } if until == &0.into() || until < top => Progress::Unlocked,
                Status::Locked { until } => Progress::Waiting {
                    check_at: until.add(&1.into()),
                },
                status => return Err(Error::InvalidUnlockStatus(status.clone())),
            },
        };
        match &progress {
            Progress::Waiting { check_at } => self.check_at = Some(check_at.clone()),
            Progress::MinimumDepth | Progress::Unlocked => self.completed = true,
            Progress::Unchanged => (),
        }
        Ok(progress)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observation {
    pub revision: u64,
    pub tip: Hash256,
    pub height: u64,
    pub channel: Option<Channel>,
}
impl Observation {
    pub fn status(&self) -> Status {
        Status::from_channel(self.channel.as_ref())
    }
}
// Header height and channel state share one immutable view and cumulative
// point-read budget. Missing/corrupt backing state is not an absent channel.
pub fn observe<S: Read>(
    view: &View<S>,
    channel: [u8; 32],
    limits: Limits,
) -> Result<Observation, super::Error> {
    let reader = Reader::new(view, limits)?;
    let status = reader.view.status();
    let tip = status.tip.ok_or(super::Error::NoStateTrees)?;
    let height = reader.view.require_header(tip)?.common().height;
    let channel = match reader.query(channel) {
        Ok(channel) => Some(channel),
        Err(super::Error::NotPresent) => None,
        Err(error) => return Err(error),
    };
    Ok(Observation {
        revision: status.revision,
        tip,
        height,
        channel,
    })
}

#[cfg(test)]
mod tests;
