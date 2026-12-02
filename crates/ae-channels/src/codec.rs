// aesc_codec, aeternity fa2a6d7. Copyright (c) 2017, aeternity developers.
// ISC notice: LICENSE.
use num_bigint::{BigInt, Sign};
mod owned;
pub use owned::OwnedMessage;

pub const MAX_INBAND_MESSAGE: usize = 65_000;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub message_bytes: usize,
    pub updates: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            message_bytes: 1024 * 1024,
            updates: 16_384,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Malformed,
    IdentifierTooShort,
    InbandFromTooLong,
    InbandToTooLong,
    InbandMessageTooLong,
    ResourceLimit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MinimumDepthStrategy {
    Undefined,
    TxFee,
    Other(String),
}
impl MinimumDepthStrategy {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Undefined => "undefined",
            Self::TxFee => "txfee",
            Self::Other(name) => name,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Open<'a> {
    pub chain_hash: &'a [u8],
    pub temporary_channel_id: &'a [u8],
    pub lock_period: BigInt,
    pub push_amount: BigInt,
    pub initiator_amount: BigInt,
    pub responder_amount: BigInt,
    pub channel_reserve: BigInt,
    pub initiator: &'a [u8],
    pub responder: &'a [u8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Accept<'a> {
    pub chain_hash: &'a [u8],
    pub temporary_channel_id: &'a [u8],
    pub minimum_depth: BigInt,
    pub minimum_depth_strategy: Option<MinimumDepthStrategy>,
    pub initiator_amount: BigInt,
    pub responder_amount: BigInt,
    pub channel_reserve: BigInt,
    pub initiator: &'a [u8],
    pub responder: &'a [u8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reestablish<'a> {
    pub chain_hash: &'a [u8],
    pub channel_id: &'a [u8],
    pub tx: &'a [u8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Created<'a> {
    // Funding uses the temporary ID; updates, deposits and withdrawals use the on-chain ID.
    pub channel_id: &'a [u8],
    pub block_hash: &'a [u8],
    pub tx: &'a [u8],
    pub updates: Vec<&'a [u8]>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signed<'a> {
    pub channel_id: &'a [u8],
    pub block_hash: &'a [u8],
    pub tx: &'a [u8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Data<'a> {
    pub channel_id: &'a [u8],
    // Transaction, transaction hash or error bytes according to the message kind.
    pub data: &'a [u8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejected<'a> {
    pub channel_id: &'a [u8],
    pub round: BigInt,
    pub error_code: BigInt,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message<'a> {
    ChannelOpen(Open<'a>),
    ChannelAccept(Accept<'a>),
    ChannelReestablish(Reestablish<'a>),
    ChannelReestablishAck(Reestablish<'a>),
    FundingCreated(Created<'a>),
    FundingSigned(Signed<'a>),
    FundingLocked {
        temporary_channel_id: &'a [u8],
        channel_id: &'a [u8],
    },
    Update(Created<'a>),
    UpdateAck(Data<'a>),
    UpdateError(Rejected<'a>),
    DepositCreated(Created<'a>),
    DepositSigned(Signed<'a>),
    DepositLocked(Data<'a>),
    DepositError(Rejected<'a>),
    WithdrawCreated(Created<'a>),
    WithdrawSigned(Signed<'a>),
    WithdrawLocked(Data<'a>),
    WithdrawError(Rejected<'a>),
    Leave {
        channel_id: &'a [u8],
    },
    LeaveAck {
        channel_id: &'a [u8],
    },
    Inband {
        channel_id: &'a [u8],
        from: &'a [u8],
        to: &'a [u8],
        info: &'a [u8],
    },
    Error(Data<'a>),
    Shutdown(Signed<'a>),
    ShutdownAck(Signed<'a>),
    ShutdownError(Rejected<'a>),
}

impl Message<'_> {
    pub fn name(&self) -> &'static str {
        match self {
            Self::ChannelOpen(_) => "channel_open",
            Self::ChannelAccept(_) => "channel_accept",
            Self::ChannelReestablish(_) => "channel_reestablish",
            Self::ChannelReestablishAck(_) => "channel_reest_ack",
            Self::FundingCreated(_) => "funding_created",
            Self::FundingSigned(_) => "funding_signed",
            Self::FundingLocked { .. } => "funding_locked",
            Self::Update(_) => "update",
            Self::UpdateAck(_) => "update_ack",
            Self::UpdateError(_) => "update_error",
            Self::DepositCreated(_) => "deposit_created",
            Self::DepositSigned(_) => "deposit_signed",
            Self::DepositLocked(_) => "deposit_locked",
            Self::DepositError(_) => "deposit_error",
            Self::WithdrawCreated(_) => "withdraw_created",
            Self::WithdrawSigned(_) => "withdraw_signed",
            Self::WithdrawLocked(_) => "withdraw_locked",
            Self::WithdrawError(_) => "withdraw_error",
            Self::Leave { .. } => "leave",
            Self::LeaveAck { .. } => "leave_ack",
            Self::Inband { .. } => "inband_msg",
            Self::Error(_) => "error",
            Self::Shutdown(_) => "shutdown",
            Self::ShutdownAck(_) => "shutdown_ack",
            Self::ShutdownError(_) => "shutdown_error",
        }
    }

    pub fn tag(&self) -> u8 {
        match self {
            Self::ChannelOpen(_) => 1,
            Self::ChannelAccept(_) => 2,
            Self::ChannelReestablish(_) => 3,
            Self::ChannelReestablishAck(_) => 4,
            Self::FundingCreated(_) => 5,
            Self::FundingSigned(_) => 6,
            Self::FundingLocked { .. } => 7,
            Self::Update(_) => 8,
            Self::UpdateAck(_) => 9,
            Self::UpdateError(_) => 10,
            Self::DepositCreated(_) => 11,
            Self::DepositSigned(_) => 12,
            Self::DepositLocked(_) => 13,
            Self::DepositError(_) => 14,
            Self::WithdrawCreated(_) => 15,
            Self::WithdrawSigned(_) => 16,
            Self::WithdrawLocked(_) => 17,
            Self::WithdrawError(_) => 18,
            Self::Leave { .. } => 94,
            Self::LeaveAck { .. } => 95,
            Self::Inband { .. } => 96,
            Self::Error(_) => 97,
            Self::Shutdown(_) => 98,
            Self::ShutdownAck(_) => 99,
            Self::ShutdownError(_) => 100,
        }
    }

    fn write(&self, w: &mut Writer) -> Result<(), Error> {
        w.bytes(&[self.tag()])?;
        match self {
            Self::ChannelOpen(m) => {
                w.id(m.chain_hash)?;
                w.id(m.temporary_channel_id)?;
                w.integer(&m.lock_period, 2)?;
                w.integer(&m.push_amount, 8)?;
                w.integer(&m.initiator_amount, 8)?;
                w.integer(&m.responder_amount, 8)?;
                w.integer(&m.channel_reserve, 8)?;
                w.id(m.initiator)?;
                w.id(m.responder)?;
            }
            Self::ChannelAccept(m) => {
                w.id(m.chain_hash)?;
                w.id(m.temporary_channel_id)?;
                w.integer(&m.minimum_depth, 4)?;
                if let Some(strategy) = &m.minimum_depth_strategy {
                    w.bytes(&[u8::from(strategy.as_str() == "txfee")])?;
                }
                w.integer(&m.initiator_amount, 8)?;
                w.integer(&m.responder_amount, 8)?;
                w.integer(&m.channel_reserve, 8)?;
                w.id(m.initiator)?;
                w.id(m.responder)?;
            }
            Self::ChannelReestablish(m) | Self::ChannelReestablishAck(m) => {
                w.id(m.chain_hash)?;
                w.id(m.channel_id)?;
                w.data(m.tx)?;
            }
            Self::FundingCreated(m)
            | Self::Update(m)
            | Self::DepositCreated(m)
            | Self::WithdrawCreated(m) => {
                if m.updates.len() > w.limits.updates {
                    return Err(Error::ResourceLimit);
                }
                w.id(m.channel_id)?;
                w.id(m.block_hash)?;
                w.data(m.tx)?;
                for data in &m.updates {
                    w.data(data)?;
                }
            }
            Self::FundingSigned(m)
            | Self::DepositSigned(m)
            | Self::WithdrawSigned(m)
            | Self::Shutdown(m)
            | Self::ShutdownAck(m) => {
                w.id(m.channel_id)?;
                w.id(m.block_hash)?;
                w.data(m.tx)?;
            }
            Self::FundingLocked {
                temporary_channel_id,
                channel_id,
            } => {
                w.id(temporary_channel_id)?;
                w.id(channel_id)?;
            }
            Self::UpdateAck(m)
            | Self::DepositLocked(m)
            | Self::WithdrawLocked(m)
            | Self::Error(m) => {
                w.id(m.channel_id)?;
                w.data(m.data)?;
            }
            Self::UpdateError(m)
            | Self::DepositError(m)
            | Self::WithdrawError(m)
            | Self::ShutdownError(m) => {
                w.id(m.channel_id)?;
                w.integer(&m.round, 4)?;
                w.integer(&m.error_code, 2)?;
            }
            Self::Leave { channel_id } | Self::LeaveAck { channel_id } => {
                w.id(channel_id)?;
            }
            Self::Inband {
                channel_id,
                from,
                to,
                info,
            } => {
                if from.len() > 32 {
                    return Err(Error::InbandFromTooLong);
                }
                if to.len() > 32 {
                    return Err(Error::InbandToTooLong);
                }
                if info.len() > MAX_INBAND_MESSAGE {
                    return Err(Error::InbandMessageTooLong);
                }
                w.id(channel_id)?;
                w.id(from)?;
                w.id(to)?;
                w.data(info)?;
            }
        }
        Ok(())
    }

    pub fn encoded_len(&self, limits: Limits) -> Result<usize, Error> {
        let mut w = Writer {
            limits,
            len: 0,
            out: None,
        };
        self.write(&mut w)?;
        Ok(w.len)
    }

    pub fn encode(&self, limits: Limits) -> Result<Vec<u8>, Error> {
        let len = self.encoded_len(limits)?;
        let mut out = Vec::new();
        out.try_reserve_exact(len)
            .map_err(|_| Error::ResourceLimit)?;
        let mut w = Writer {
            limits,
            len: 0,
            out: Some(out),
        };
        self.write(&mut w)?;
        Ok(w.out.expect("allocated output"))
    }
}

struct Writer {
    limits: Limits,
    len: usize,
    out: Option<Vec<u8>>,
}
impl Writer {
    fn bytes(&mut self, b: &[u8]) -> Result<(), Error> {
        self.len = self
            .len
            .checked_add(b.len())
            .filter(|&n| n <= self.limits.message_bytes)
            .ok_or(Error::ResourceLimit)?;
        if let Some(out) = &mut self.out {
            out.extend_from_slice(b);
        }
        Ok(())
    }
    fn id(&mut self, b: &[u8]) -> Result<(), Error> {
        self.bytes(b.get(..32).ok_or(Error::IdentifierTooShort)?)
    }
    fn integer(&mut self, n: &BigInt, width: usize) -> Result<(), Error> {
        // Erlang bit syntax retains the low bits, also for negative or oversized integers.
        // Reading one magnitude digit bounds the work independently of the integer's size.
        let mut low = n.iter_u64_digits().next().unwrap_or(0);
        if n.sign() == Sign::Minus {
            low = low.wrapping_neg();
        }
        self.bytes(&low.to_be_bytes()[8 - width..])
    }
    fn data(&mut self, b: &[u8]) -> Result<(), Error> {
        // The original encoder wraps this prefix while writing the complete payload.
        // Consequently some locally encodable messages cannot be decoded again.
        self.bytes(&(b.len() as u16).to_be_bytes())?;
        self.bytes(b)
    }
}

struct Reader<'a> {
    rest: &'a [u8],
}
impl<'a> Reader<'a> {
    fn bytes(&mut self, n: usize) -> Result<&'a [u8], Error> {
        let b = self.rest.get(..n).ok_or(Error::Malformed)?;
        self.rest = &self.rest[n..];
        Ok(b)
    }
    fn id(&mut self) -> Result<&'a [u8], Error> {
        self.bytes(32)
    }
    fn integer(&mut self, n: usize) -> Result<BigInt, Error> {
        Ok(BigInt::from_bytes_be(Sign::Plus, self.bytes(n)?))
    }
    fn data(&mut self) -> Result<&'a [u8], Error> {
        let b = self.bytes(2)?;
        self.bytes(usize::from(u16::from_be_bytes([b[0], b[1]])))
    }
    fn created(&mut self, limits: Limits) -> Result<Created<'a>, Error> {
        let channel_id = self.id()?;
        let block_hash = self.id()?;
        let tx = self.data()?;
        // Validate and count before allocating the reference list. Payloads stay borrowed.
        let mut scan = Reader { rest: self.rest };
        let mut count = 0usize;
        while !scan.rest.is_empty() {
            if count == limits.updates {
                return Err(Error::ResourceLimit);
            }
            scan.data()?;
            count += 1;
        }
        let mut updates = Vec::new();
        updates
            .try_reserve_exact(count)
            .map_err(|_| Error::ResourceLimit)?;
        while !self.rest.is_empty() {
            updates.push(self.data()?);
        }
        Ok(Created {
            channel_id,
            block_hash,
            tx,
            updates,
        })
    }
    fn signed(&mut self) -> Result<Signed<'a>, Error> {
        Ok(Signed {
            channel_id: self.id()?,
            block_hash: self.id()?,
            tx: self.data()?,
        })
    }
    fn data_message(&mut self) -> Result<Data<'a>, Error> {
        Ok(Data {
            channel_id: self.id()?,
            data: self.data()?,
        })
    }
    fn rejected(&mut self) -> Result<Rejected<'a>, Error> {
        Ok(Rejected {
            channel_id: self.id()?,
            round: self.integer(4)?,
            error_code: self.integer(2)?,
        })
    }
}

pub fn decode(bytes: &[u8], limits: Limits) -> Result<Message<'_>, Error> {
    if bytes.len() > limits.message_bytes {
        return Err(Error::ResourceLimit);
    }
    let mut r = Reader { rest: bytes };
    let tag = r.bytes(1)?[0];
    let m = match tag {
        1 => Message::ChannelOpen(Open {
            chain_hash: r.id()?,
            temporary_channel_id: r.id()?,
            lock_period: r.integer(2)?,
            push_amount: r.integer(8)?,
            initiator_amount: r.integer(8)?,
            responder_amount: r.integer(8)?,
            channel_reserve: r.integer(8)?,
            initiator: r.id()?,
            responder: r.id()?,
        }),
        2 => {
            let has_strategy = match r.rest.len() {
                157 => true,
                156 => false,
                _ => return Err(Error::Malformed),
            };
            Message::ChannelAccept(Accept {
                chain_hash: r.id()?,
                temporary_channel_id: r.id()?,
                minimum_depth: r.integer(4)?,
                minimum_depth_strategy: if has_strategy {
                    Some(if r.bytes(1)?[0] == 1 {
                        MinimumDepthStrategy::TxFee
                    } else {
                        MinimumDepthStrategy::Undefined
                    })
                } else {
                    None
                },
                initiator_amount: r.integer(8)?,
                responder_amount: r.integer(8)?,
                channel_reserve: r.integer(8)?,
                initiator: r.id()?,
                responder: r.id()?,
            })
        }
        3 | 4 => {
            let m = Reestablish {
                chain_hash: r.id()?,
                channel_id: r.id()?,
                tx: r.data()?,
            };
            if tag == 3 {
                Message::ChannelReestablish(m)
            } else {
                Message::ChannelReestablishAck(m)
            }
        }
        5 => Message::FundingCreated(r.created(limits)?),
        6 => Message::FundingSigned(r.signed()?),
        7 => Message::FundingLocked {
            temporary_channel_id: r.id()?,
            channel_id: r.id()?,
        },
        8 => Message::Update(r.created(limits)?),
        9 => Message::UpdateAck(r.data_message()?),
        10 => Message::UpdateError(r.rejected()?),
        11 => Message::DepositCreated(r.created(limits)?),
        12 => Message::DepositSigned(r.signed()?),
        13 => Message::DepositLocked(r.data_message()?),
        14 => Message::DepositError(r.rejected()?),
        15 => Message::WithdrawCreated(r.created(limits)?),
        16 => Message::WithdrawSigned(r.signed()?),
        17 => Message::WithdrawLocked(r.data_message()?),
        18 => Message::WithdrawError(r.rejected()?),
        94 => Message::Leave {
            channel_id: r.id()?,
        },
        95 => Message::LeaveAck {
            channel_id: r.id()?,
        },
        96 => Message::Inband {
            channel_id: r.id()?,
            from: r.id()?,
            to: r.id()?,
            info: r.data()?,
        },
        97 => Message::Error(r.data_message()?),
        98 => Message::Shutdown(r.signed()?),
        99 => Message::ShutdownAck(r.signed()?),
        100 => Message::ShutdownError(r.rejected()?),
        _ => return Err(Error::Malformed),
    };
    if !r.rest.is_empty() {
        return Err(Error::Malformed);
    }
    Ok(m)
}
