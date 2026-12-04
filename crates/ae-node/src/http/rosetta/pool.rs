// aehttp_dispatch_rosetta and aec_next_nonce, aeternity fa2a6d7. ISC: LICENSE.
mod source;
use super::{Operation, construction, error};
use crate::http::{construction::SourceError, response::Response};
use ae_codec::api::{self, ApiType};
use ae_mempool::pool::Signed;
use ae_types::Unsigned;
use serde_json::{Value, json};
pub(super) use source::{Live, current, same_importer};
use std::sync::Arc;

type Failure = SourceError<Response>;
type Result<T> = std::result::Result<T, Failure>;
pub(super) trait Source {
    fn fee(&mut self) -> Result<Unsigned>;
    fn nonce(&mut self, account: [u8; 32]) -> Result<Option<Unsigned>>;
    fn pending(&mut self) -> Result<Vec<Arc<Signed>>>;
}
fn decimal(value: &Unsigned) -> Result<String> {
    // Do not let a small binary integer request unbounded decimal work.
    if value.as_bytes().len() > 2048 {
        return Err(SourceError::Capacity);
    }
    Ok(num_bigint::BigUint::from_bytes_be(value.as_bytes()).to_string())
}
fn metadata(source: &mut impl Source, account: [u8; 32]) -> Result<Value> {
    let price = source.fee()?;
    decimal(&price)?;
    let fee = decimal(&price.mul_u64(20_000))?;
    let nonce = source.nonce(account)?.ok_or(SourceError::Native)?;
    let nonce: Value = serde_json::from_str(&decimal(&nonce)?).map_err(|_| SourceError::Native)?;
    Ok(
        json!({"metadata":{"nonce":nonce,"fee":fee},"suggested_fee":[{"value":fee,"currency":{"symbol":"AE","decimals":18}}]}),
    )
}
fn pending(source: &mut impl Source) -> Result<Value> {
    let transactions = source.pending()?;
    if transactions.len() > 100_000 {
        return Err(SourceError::Capacity);
    }
    // Preserve peek order and duplicates; never truncate a complete listing.
    Ok(
        json!({"transaction_identifiers":transactions.iter().map(|tx|json!({"hash":api::encode(ApiType::TxHash,tx.hash().as_ref())})).collect::<Vec<_>>()}),
    )
}
pub(super) fn execute(
    op: Operation,
    input: &Value,
    maximum: usize,
    source: &mut impl Source,
) -> std::result::Result<(u16, Value), Response> {
    let result = match op {
        Operation::Metadata => {
            if input["network_identifier"]["blockchain"] != "aeternity"
                || input["network_identifier"].get("network").is_none()
                || input["options"].get("from").is_none()
            {
                return Ok((500, error(8)));
            }
            let account = match construction::account(&input["options"]["from"], maximum) {
                Ok(account) => account.value,
                Err(construction::Error::Invalid(code)) => return Ok((500, error(code))),
                Err(construction::Error::Capacity) => return Err(Response::unavailable(true)),
            };
            metadata(source, account)
        }
        Operation::Mempool => {
            // Native mempool does not inspect the network value at all. Its
            // unmatched blockchain pattern falls through to the 501 handler.
            if input["network_identifier"]["blockchain"] != "aeternity" {
                return Ok((501, json!({})));
            }
            pending(source)
        }
        _ => return Err(Response::internal()),
    };
    match result {
        Ok(body) => Ok((200, body)),
        Err(SourceError::Native) if op == Operation::Metadata => Ok((500, error(8))),
        Err(SourceError::Native) => Err(Response::internal()),
        Err(SourceError::Capacity) => Err(Response::unavailable(true)),
        Err(SourceError::Operational(response)) => Err(response),
    }
}

#[cfg(test)]
mod tests;
