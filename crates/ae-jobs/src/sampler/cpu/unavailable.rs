//! A local CPU service deliberately has no acquisition provider. This returned
//! non-list reading follows the ordinary CPU callback path; it is not a failed
//! host read, an implicit host activation, or a substitute for a lost service.
use super::{ReadError, Reading, Source};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    NotStarted,
    Disabled,
}

#[derive(Clone, Copy, Debug)]
pub struct Unavailable {
    reason: Reason,
}
impl Unavailable {
    pub fn new(reason: Reason) -> Self {
        Self { reason }
    }
    pub fn reason(&self) -> Reason {
        self.reason
    }
}
impl Source for Unavailable {
    fn unavailable_reason(&self) -> Option<Reason> {
        Some(self.reason)
    }
    fn read(&mut self) -> Result<Reading, ReadError> {
        Ok(Reading::NonList)
    }
}

#[cfg(test)]
mod tests;
