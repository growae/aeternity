// aeapi:tx_spend_operations and tx_spend_op, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::http::dry_run::response::{Error, Limits};
use ae_codec::api::{self, ApiType};
use ae_execution::{Event, contracts, dry_run, fate_chain::TransferEvent, transactions};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use num_bigint::{BigInt, Sign};
use serde_json::{Value, json};

pub use ae_chain::rosetta::BlockEvent;
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    pub events: usize,
    pub operations: usize,
    pub bytes: usize,
}
pub(crate) const TRANSACTION_BYTES: usize = 512;
struct Budget {
    bytes: usize,
    events: usize,
    operations: usize,
}
impl Budget {
    fn new(limits: Limits) -> Self {
        Self {
            bytes: limits.json_bytes,
            events: limits.events,
            operations: limits.events,
        }
    }
    fn charge(&mut self, bytes: usize) -> Result<(), Error> {
        self.bytes = self.bytes.checked_sub(bytes).ok_or(Error::Capacity)?;
        Ok(())
    }
    fn event(&mut self) -> Result<(), Error> {
        self.events = self.events.checked_sub(1).ok_or(Error::Capacity)?;
        Ok(())
    }
    fn operation(
        &mut self,
        out: &mut Vec<Value>,
        account: AccountPublicKey,
        amount: &Unsigned,
        debit: bool,
        kind: &str,
    ) -> Result<(), Error> {
        self.operations = self.operations.checked_sub(1).ok_or(Error::Capacity)?;
        // Charge decimal conversion and JSON containers before allocating. This
        // is an operational response bound, not a consensus amount restriction.
        self.charge(
            1536usize
                .checked_add(
                    amount
                        .as_bytes()
                        .len()
                        .checked_mul(3)
                        .ok_or(Error::Capacity)?,
                )
                .and_then(|n| n.checked_add(kind.len().checked_mul(6)?))
                .ok_or(Error::Capacity)?,
        )?;
        let value = BigInt::from_bytes_be(
            if debit { Sign::Minus } else { Sign::Plus },
            amount.as_bytes(),
        )
        .to_string();
        out.try_reserve(1).map_err(|_| Error::Capacity)?;
        out.push(json!({"operation_identifier":{"index":out.len()},"type":kind,"status":"SUCCESS","account":{"address":api::encode(ApiType::AccountPubkey,account.as_ref())},"amount":{"value":value,"currency":{"symbol":"AE","decimals":18}}}));
        Ok(())
    }
    fn primitive(&mut self, out: &mut Vec<Value>, event: &Event) -> Result<(), Error> {
        let (account, amount, debit, info) = match event {
            Event::Spend { from, to, amount } => {
                self.operation(out, *from, amount, true, "Spend.amount")?;
                return self.operation(out, *to, amount, false, "Spend.amount");
            }
            Event::ContractDelta {
                account,
                amount,
                debit,
                info,
            } => (*account, amount, *debit, *info),
            Event::FeeDebit { account, amount } => (*account, amount, true, "Chain.fee"),
            Event::OracleQueryFee { account, amount } => {
                (*account, amount, false, "Oracle.queryfee")
            }
            Event::OracleRefund { account, amount } => (*account, amount, false, "Oracle.refund"),
            Event::NameDebit { account, amount } => (*account, amount, true, "Name.lock"),
            Event::NameRefund { account, amount } => (*account, amount, false, "Name.refund"),
            Event::NameFeeLocked { amount } => {
                (AccountPublicKey::ZERO, amount, false, "Chain.lock")
            }
        };
        self.operation(out, account, amount, debit, info)
    }
    fn transaction_event(
        &mut self,
        out: &mut Vec<Value>,
        event: &transactions::Event,
    ) -> Result<(), Error> {
        self.event()?;
        match event {
            transactions::Event::Primitive(event) => self.primitive(out, event),
            transactions::Event::Channel { .. } => Ok(()),
            transactions::Event::Contract(event) => match event {
                contracts::Event::Delta {
                    account,
                    amount,
                    debit,
                    info,
                } => self.operation(out, *account, amount, *debit, info),
                contracts::Event::Aevm(event) => self.primitive(out, &event.event),
                contracts::Event::Internal(event) => match event {
                    TransferEvent::Delta {
                        account,
                        debit,
                        amount,
                    } => self.operation(out, *account, amount, *debit, "Spend.amount"),
                    TransferEvent::NameDelta {
                        info,
                        account,
                        debit,
                        amount,
                    }
                    | TransferEvent::OracleDelta {
                        info,
                        account,
                        debit,
                        amount,
                    } => self.operation(out, *account, amount, *debit, info),
                    // Rosetta ignores internal-call metadata, including the
                    // native revoke/deployment shapes public dry-run cannot serialize.
                    TransferEvent::InternalCall(_)
                    | TransferEvent::NameCall { .. }
                    | TransferEvent::OracleCall { .. }
                    | TransferEvent::DeploymentCall { .. } => Ok(()),
                },
            },
        }
    }
    fn transaction(&mut self, hash: &[u8], operations: Vec<Value>) -> Result<Value, Error> {
        self.charge(TRANSACTION_BYTES)?;
        Ok(
            json!({"transaction_identifier":{"hash":api::encode(ApiType::TxHash,hash)},"operations":operations}),
        )
    }
}
// Results are paired with the original signed hashes, never the dummy signed
// hashes created by dry-run preparation. Preserve the returned event order.
pub fn transactions<A, C>(
    output: &dry_run::Output<A, C>,
    hashes: &[Hash256],
    limits: Limits,
) -> Result<Value, Error> {
    transactions_with_usage(output, hashes, limits).map(|(body, _)| body)
}
pub(crate) fn transactions_with_usage<A, C>(
    output: &dry_run::Output<A, C>,
    hashes: &[Hash256],
    limits: Limits,
) -> Result<(Value, Usage), Error> {
    if output.results.len() != hashes.len() {
        return Err(Error::NativeShape);
    }
    if hashes.len() > limits.results {
        return Err(Error::Capacity);
    }
    let mut budget = Budget::new(limits);
    budget.charge(32)?;
    let mut transactions = Vec::new();
    for (result, hash) in output.results.iter().zip(hashes) {
        let success = result.result.as_ref().map_err(|_| Error::NativeShape)?;
        let mut operations = Vec::new();
        // Error/revert call objects still contain successful fee balance
        // effects. Original Rosetta emits SUCCESS for every surviving effect.
        for event in &success.events {
            budget.transaction_event(&mut operations, &event.value)?;
        }
        transactions.push(budget.transaction(hash.as_ref(), operations)?);
    }
    Ok((
        Value::Array(transactions),
        Usage {
            events: limits.events - budget.events,
            operations: limits.events - budget.operations,
            bytes: limits.json_bytes - budget.bytes,
        },
    ))
}
pub fn synthetic(events: &[BlockEvent], limits: Limits) -> Result<Value, Error> {
    synthetic_with_usage(events, limits).map(|(value, _)| value)
}
pub(crate) fn synthetic_with_usage(
    events: &[BlockEvent],
    limits: Limits,
) -> Result<(Value, Usage), Error> {
    if limits.results == 0 {
        return Err(Error::Capacity);
    }
    let mut budget = Budget::new(limits);
    let mut operations = Vec::new();
    for event in events {
        budget.event()?;
        match event {
            BlockEvent::Reward { account, amount } => {
                budget.operation(&mut operations, *account, amount, false, "Chain.reward")?
            }
            BlockEvent::Fork { account, amount } => {
                budget.operation(&mut operations, *account, amount, false, "Chain.amount")?
            }
            BlockEvent::Balance(event) => budget.primitive(&mut operations, event)?,
        }
    }
    let body = budget.transaction(&[], operations)?;
    Ok((
        body,
        Usage {
            events: limits.events - budget.events,
            operations: limits.events - budget.operations,
            bytes: limits.json_bytes - budget.bytes,
        },
    ))
}

#[cfg(test)]
mod tests;
