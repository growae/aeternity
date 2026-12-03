use super::*;

pub(in crate::channels) fn tag(tag: SignTag) -> signing::Tag {
    match tag {
        SignTag::Create => signing::Tag::Create,
        SignTag::FundingCreated => signing::Tag::FundingCreated,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Action {
    Accept,
    Postpone,
    Protocol,
}
pub(super) fn funding_action(phase: Phase, tag: SignTag) -> Action {
    match phase {
        Phase::AwaitingSignature(expected) if expected == tag => Action::Accept,
        Phase::AwaitingLocked => Action::Protocol,
        _ => Action::Postpone,
    }
}
#[cfg(test)]
mod tests;
