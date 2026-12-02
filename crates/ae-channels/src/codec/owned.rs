// Preserve logical peer-message fields separately from their lossy wire encoding.
use super::{Error, Limits, Message, MinimumDepthStrategy};
use num_bigint::BigInt;
use std::sync::Arc;

type Blob = Arc<[u8]>;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedMessage {
    body: Body,
    retained_bytes: usize,
}
#[derive(Debug, Clone, PartialEq, Eq)]
enum Body {
    ChannelOpen(Open),
    ChannelAccept(Accept),
    ChannelReestablish(Reestablish),
    ChannelReestablishAck(Reestablish),
    FundingCreated(Created),
    FundingSigned(Signed),
    Update(Created),
    UpdateAck(Data),
    UpdateError(Rejected),
    DepositCreated(Created),
    DepositSigned(Signed),
    DepositLocked(Data),
    DepositError(Rejected),
    WithdrawCreated(Created),
    WithdrawSigned(Signed),
    WithdrawLocked(Data),
    WithdrawError(Rejected),
    Error(Data),
    Shutdown(Signed),
    ShutdownAck(Signed),
    ShutdownError(Rejected),
    FundingLocked {
        temporary_channel_id: Blob,
        channel_id: Blob,
    },
    Leave {
        channel_id: Blob,
    },
    LeaveAck {
        channel_id: Blob,
    },
    Inband {
        channel_id: Blob,
        from: Blob,
        to: Blob,
        info: Blob,
    },
}
#[derive(Debug, Clone, PartialEq, Eq)]
struct Open {
    chain_hash: Blob,
    temporary_channel_id: Blob,
    lock_period: BigInt,
    push_amount: BigInt,
    initiator_amount: BigInt,
    responder_amount: BigInt,
    channel_reserve: BigInt,
    initiator: Blob,
    responder: Blob,
}
impl Open {
    fn check(value: &super::Open<'_>, budget: &mut Budget) -> Result<(), Error> {
        budget.blob(value.chain_hash)?;
        budget.blob(value.temporary_channel_id)?;
        budget.number(&value.lock_period)?;
        budget.number(&value.push_amount)?;
        budget.number(&value.initiator_amount)?;
        budget.number(&value.responder_amount)?;
        budget.number(&value.channel_reserve)?;
        budget.blob(value.initiator)?;
        budget.blob(value.responder)?;
        Ok(())
    }
    fn capture(value: &super::Open<'_>) -> Self {
        Self {
            chain_hash: value.chain_hash.into(),
            temporary_channel_id: value.temporary_channel_id.into(),
            lock_period: value.lock_period.clone(),
            push_amount: value.push_amount.clone(),
            initiator_amount: value.initiator_amount.clone(),
            responder_amount: value.responder_amount.clone(),
            channel_reserve: value.channel_reserve.clone(),
            initiator: value.initiator.into(),
            responder: value.responder.into(),
        }
    }
    fn message(&self) -> super::Open<'_> {
        super::Open {
            chain_hash: &self.chain_hash,
            temporary_channel_id: &self.temporary_channel_id,
            lock_period: self.lock_period.clone(),
            push_amount: self.push_amount.clone(),
            initiator_amount: self.initiator_amount.clone(),
            responder_amount: self.responder_amount.clone(),
            channel_reserve: self.channel_reserve.clone(),
            initiator: &self.initiator,
            responder: &self.responder,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
struct Accept {
    chain_hash: Blob,
    temporary_channel_id: Blob,
    minimum_depth: BigInt,
    minimum_depth_strategy: Option<MinimumDepthStrategy>,
    initiator_amount: BigInt,
    responder_amount: BigInt,
    channel_reserve: BigInt,
    initiator: Blob,
    responder: Blob,
}
impl Accept {
    fn check(value: &super::Accept<'_>, budget: &mut Budget) -> Result<(), Error> {
        budget.blob(value.chain_hash)?;
        budget.blob(value.temporary_channel_id)?;
        budget.number(&value.minimum_depth)?;
        if let Some(MinimumDepthStrategy::Other(name)) = &value.minimum_depth_strategy {
            budget.blob(name.as_bytes())?;
        }
        budget.number(&value.initiator_amount)?;
        budget.number(&value.responder_amount)?;
        budget.number(&value.channel_reserve)?;
        budget.blob(value.initiator)?;
        budget.blob(value.responder)?;
        Ok(())
    }
    fn capture(value: &super::Accept<'_>) -> Self {
        Self {
            chain_hash: value.chain_hash.into(),
            temporary_channel_id: value.temporary_channel_id.into(),
            minimum_depth: value.minimum_depth.clone(),
            minimum_depth_strategy: value.minimum_depth_strategy.clone(),
            initiator_amount: value.initiator_amount.clone(),
            responder_amount: value.responder_amount.clone(),
            channel_reserve: value.channel_reserve.clone(),
            initiator: value.initiator.into(),
            responder: value.responder.into(),
        }
    }
    fn message(&self) -> super::Accept<'_> {
        super::Accept {
            chain_hash: &self.chain_hash,
            temporary_channel_id: &self.temporary_channel_id,
            minimum_depth: self.minimum_depth.clone(),
            minimum_depth_strategy: self.minimum_depth_strategy.clone(),
            initiator_amount: self.initiator_amount.clone(),
            responder_amount: self.responder_amount.clone(),
            channel_reserve: self.channel_reserve.clone(),
            initiator: &self.initiator,
            responder: &self.responder,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
struct Reestablish {
    chain_hash: Blob,
    channel_id: Blob,
    tx: Blob,
}
impl Reestablish {
    fn check(value: &super::Reestablish<'_>, budget: &mut Budget) -> Result<(), Error> {
        budget.blob(value.chain_hash)?;
        budget.blob(value.channel_id)?;
        budget.blob(value.tx)?;
        Ok(())
    }
    fn capture(value: &super::Reestablish<'_>) -> Self {
        Self {
            chain_hash: value.chain_hash.into(),
            channel_id: value.channel_id.into(),
            tx: value.tx.into(),
        }
    }
    fn message(&self) -> super::Reestablish<'_> {
        super::Reestablish {
            chain_hash: &self.chain_hash,
            channel_id: &self.channel_id,
            tx: &self.tx,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
struct Created {
    channel_id: Blob,
    block_hash: Blob,
    tx: Blob,
    updates: Vec<Blob>,
}
impl Created {
    fn check(value: &super::Created<'_>, budget: &mut Budget) -> Result<(), Error> {
        budget.blob(value.channel_id)?;
        budget.blob(value.block_hash)?;
        budget.blob(value.tx)?;
        for item in &value.updates {
            budget.blob(item)?;
        }
        Ok(())
    }
    fn capture(value: &super::Created<'_>) -> Self {
        Self {
            channel_id: value.channel_id.into(),
            block_hash: value.block_hash.into(),
            tx: value.tx.into(),
            updates: value
                .updates
                .iter()
                .map(|value| Blob::from(*value))
                .collect(),
        }
    }
    fn message(&self) -> super::Created<'_> {
        super::Created {
            channel_id: &self.channel_id,
            block_hash: &self.block_hash,
            tx: &self.tx,
            updates: self.updates.iter().map(AsRef::as_ref).collect(),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
struct Signed {
    channel_id: Blob,
    block_hash: Blob,
    tx: Blob,
}
impl Signed {
    fn check(value: &super::Signed<'_>, budget: &mut Budget) -> Result<(), Error> {
        budget.blob(value.channel_id)?;
        budget.blob(value.block_hash)?;
        budget.blob(value.tx)?;
        Ok(())
    }
    fn capture(value: &super::Signed<'_>) -> Self {
        Self {
            channel_id: value.channel_id.into(),
            block_hash: value.block_hash.into(),
            tx: value.tx.into(),
        }
    }
    fn message(&self) -> super::Signed<'_> {
        super::Signed {
            channel_id: &self.channel_id,
            block_hash: &self.block_hash,
            tx: &self.tx,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
struct Data {
    channel_id: Blob,
    data: Blob,
}
impl Data {
    fn check(value: &super::Data<'_>, budget: &mut Budget) -> Result<(), Error> {
        budget.blob(value.channel_id)?;
        budget.blob(value.data)?;
        Ok(())
    }
    fn capture(value: &super::Data<'_>) -> Self {
        Self {
            channel_id: value.channel_id.into(),
            data: value.data.into(),
        }
    }
    fn message(&self) -> super::Data<'_> {
        super::Data {
            channel_id: &self.channel_id,
            data: &self.data,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
struct Rejected {
    channel_id: Blob,
    round: BigInt,
    error_code: BigInt,
}
impl Rejected {
    fn check(value: &super::Rejected<'_>, budget: &mut Budget) -> Result<(), Error> {
        budget.blob(value.channel_id)?;
        budget.number(&value.round)?;
        budget.number(&value.error_code)?;
        Ok(())
    }
    fn capture(value: &super::Rejected<'_>) -> Self {
        Self {
            channel_id: value.channel_id.into(),
            round: value.round.clone(),
            error_code: value.error_code.clone(),
        }
    }
    fn message(&self) -> super::Rejected<'_> {
        super::Rejected {
            channel_id: &self.channel_id,
            round: self.round.clone(),
            error_code: self.error_code.clone(),
        }
    }
}
struct Budget {
    used: usize,
    maximum: usize,
}
impl Budget {
    fn add(&mut self, bytes: usize) -> Result<(), Error> {
        self.used = self
            .used
            .checked_add(bytes)
            .filter(|n| *n <= self.maximum)
            .ok_or(Error::ResourceLimit)?;
        Ok(())
    }
    fn blob(&mut self, value: &[u8]) -> Result<(), Error> {
        self.add(64)?;
        self.add(value.len())
    }
    fn number(&mut self, value: &BigInt) -> Result<(), Error> {
        self.add(64)?;
        self.add(
            usize::try_from(value.bits().div_ceil(8).max(1)).map_err(|_| Error::ResourceLimit)?,
        )
    }
}
impl OwnedMessage {
    pub fn capture(
        message: &Message<'_>,
        wire: Limits,
        retained_bytes: usize,
    ) -> Result<Self, Error> {
        // Validate and account every field before allocating a retained copy.
        // Wire size alone misses truncated IDs, integers and vector overhead.
        message.encoded_len(wire)?;
        let mut budget = Budget {
            used: 0,
            maximum: retained_bytes,
        };
        budget.add(256)?;
        match message {
            Message::ChannelOpen(value) => Open::check(value, &mut budget)?,
            Message::ChannelAccept(value) => Accept::check(value, &mut budget)?,
            Message::ChannelReestablish(value) | Message::ChannelReestablishAck(value) => {
                Reestablish::check(value, &mut budget)?
            }
            Message::FundingCreated(value)
            | Message::Update(value)
            | Message::DepositCreated(value)
            | Message::WithdrawCreated(value) => Created::check(value, &mut budget)?,
            Message::FundingSigned(value)
            | Message::DepositSigned(value)
            | Message::WithdrawSigned(value)
            | Message::Shutdown(value)
            | Message::ShutdownAck(value) => Signed::check(value, &mut budget)?,
            Message::UpdateAck(value)
            | Message::DepositLocked(value)
            | Message::WithdrawLocked(value)
            | Message::Error(value) => Data::check(value, &mut budget)?,
            Message::UpdateError(value)
            | Message::DepositError(value)
            | Message::WithdrawError(value)
            | Message::ShutdownError(value) => Rejected::check(value, &mut budget)?,
            Message::FundingLocked {
                temporary_channel_id,
                channel_id,
            } => {
                budget.blob(temporary_channel_id)?;
                budget.blob(channel_id)?;
            }
            Message::Leave { channel_id } => {
                budget.blob(channel_id)?;
            }
            Message::LeaveAck { channel_id } => {
                budget.blob(channel_id)?;
            }
            Message::Inband {
                channel_id,
                from,
                to,
                info,
            } => {
                budget.blob(channel_id)?;
                budget.blob(from)?;
                budget.blob(to)?;
                budget.blob(info)?;
            }
        }
        let body = match message {
            Message::ChannelOpen(value) => Body::ChannelOpen(Open::capture(value)),
            Message::ChannelAccept(value) => Body::ChannelAccept(Accept::capture(value)),
            Message::ChannelReestablish(value) => {
                Body::ChannelReestablish(Reestablish::capture(value))
            }
            Message::ChannelReestablishAck(value) => {
                Body::ChannelReestablishAck(Reestablish::capture(value))
            }
            Message::FundingCreated(value) => Body::FundingCreated(Created::capture(value)),
            Message::FundingSigned(value) => Body::FundingSigned(Signed::capture(value)),
            Message::Update(value) => Body::Update(Created::capture(value)),
            Message::UpdateAck(value) => Body::UpdateAck(Data::capture(value)),
            Message::UpdateError(value) => Body::UpdateError(Rejected::capture(value)),
            Message::DepositCreated(value) => Body::DepositCreated(Created::capture(value)),
            Message::DepositSigned(value) => Body::DepositSigned(Signed::capture(value)),
            Message::DepositLocked(value) => Body::DepositLocked(Data::capture(value)),
            Message::DepositError(value) => Body::DepositError(Rejected::capture(value)),
            Message::WithdrawCreated(value) => Body::WithdrawCreated(Created::capture(value)),
            Message::WithdrawSigned(value) => Body::WithdrawSigned(Signed::capture(value)),
            Message::WithdrawLocked(value) => Body::WithdrawLocked(Data::capture(value)),
            Message::WithdrawError(value) => Body::WithdrawError(Rejected::capture(value)),
            Message::Error(value) => Body::Error(Data::capture(value)),
            Message::Shutdown(value) => Body::Shutdown(Signed::capture(value)),
            Message::ShutdownAck(value) => Body::ShutdownAck(Signed::capture(value)),
            Message::ShutdownError(value) => Body::ShutdownError(Rejected::capture(value)),
            Message::FundingLocked {
                temporary_channel_id,
                channel_id,
            } => Body::FundingLocked {
                temporary_channel_id: Blob::from(*temporary_channel_id),
                channel_id: Blob::from(*channel_id),
            },
            Message::Leave { channel_id } => Body::Leave {
                channel_id: Blob::from(*channel_id),
            },
            Message::LeaveAck { channel_id } => Body::LeaveAck {
                channel_id: Blob::from(*channel_id),
            },
            Message::Inband {
                channel_id,
                from,
                to,
                info,
            } => Body::Inband {
                channel_id: Blob::from(*channel_id),
                from: Blob::from(*from),
                to: Blob::from(*to),
                info: Blob::from(*info),
            },
        };
        Ok(Self {
            body,
            retained_bytes: budget.used,
        })
    }
    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }
    pub fn message(&self) -> Message<'_> {
        match &self.body {
            Body::ChannelOpen(value) => Message::ChannelOpen(value.message()),
            Body::ChannelAccept(value) => Message::ChannelAccept(value.message()),
            Body::ChannelReestablish(value) => Message::ChannelReestablish(value.message()),
            Body::ChannelReestablishAck(value) => Message::ChannelReestablishAck(value.message()),
            Body::FundingCreated(value) => Message::FundingCreated(value.message()),
            Body::FundingSigned(value) => Message::FundingSigned(value.message()),
            Body::Update(value) => Message::Update(value.message()),
            Body::UpdateAck(value) => Message::UpdateAck(value.message()),
            Body::UpdateError(value) => Message::UpdateError(value.message()),
            Body::DepositCreated(value) => Message::DepositCreated(value.message()),
            Body::DepositSigned(value) => Message::DepositSigned(value.message()),
            Body::DepositLocked(value) => Message::DepositLocked(value.message()),
            Body::DepositError(value) => Message::DepositError(value.message()),
            Body::WithdrawCreated(value) => Message::WithdrawCreated(value.message()),
            Body::WithdrawSigned(value) => Message::WithdrawSigned(value.message()),
            Body::WithdrawLocked(value) => Message::WithdrawLocked(value.message()),
            Body::WithdrawError(value) => Message::WithdrawError(value.message()),
            Body::Error(value) => Message::Error(value.message()),
            Body::Shutdown(value) => Message::Shutdown(value.message()),
            Body::ShutdownAck(value) => Message::ShutdownAck(value.message()),
            Body::ShutdownError(value) => Message::ShutdownError(value.message()),
            Body::FundingLocked {
                temporary_channel_id,
                channel_id,
            } => Message::FundingLocked {
                temporary_channel_id,
                channel_id,
            },
            Body::Leave { channel_id } => Message::Leave { channel_id },
            Body::LeaveAck { channel_id } => Message::LeaveAck { channel_id },
            Body::Inband {
                channel_id,
                from,
                to,
                info,
            } => Message::Inband {
                channel_id,
                from,
                to,
                info,
            },
        }
    }
}
