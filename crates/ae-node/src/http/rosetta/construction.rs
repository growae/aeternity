use super::Operation;
use ae_codec::api::{self, ApiType};
use ae_tx::{
    CanonicalTransaction, SignedTransaction, Spend, Transaction, TransactionLeaf, TransactionLimits,
};
use ae_types::{AccountPublicKey, Id, Signature, Unsigned};
use num_bigint::{BigInt, Sign};
use serde_json::{Value, json};

#[derive(Debug)]
pub(super) enum Error {
    Invalid(u8),
    Capacity,
}
type Result<T> = std::result::Result<T, Error>;
fn invalid() -> Error {
    Error::Invalid(8)
}
fn text(v: &Value) -> Result<&str> {
    v.as_str().ok_or_else(invalid)
}
fn field<'a>(v: &'a Value, key: &str) -> Result<&'a Value> {
    v.get(key).ok_or_else(invalid)
}
fn integer(s: &str) -> Result<BigInt> {
    if s.len() > 4096 {
        return Err(Error::Capacity);
    }
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    s.parse().map_err(|_| invalid())
}
fn unsigned(n: BigInt) -> Result<Unsigned> {
    if n.sign() == Sign::Minus {
        return Err(invalid());
    }
    Unsigned::from_decimal(&n.to_string()).map_err(|_| invalid())
}
pub(super) fn hex(s: &str, maximum: usize) -> Result<Vec<u8>> {
    if s.len() / 2 > maximum {
        return Err(Error::Capacity);
    }
    if !s.len().is_multiple_of(2) {
        return Err(invalid());
    }
    fn digit(b: u8) -> Result<u8> {
        match b {
            b'0'..=b'9' => Ok(b - b'0'),
            b'a'..=b'f' => Ok(b - b'a' + 10),
            b'A'..=b'F' => Ok(b - b'A' + 10),
            _ => Err(invalid()),
        }
    }
    s.as_bytes()
        .chunks_exact(2)
        .map(|b| Ok(digit(b[0])? * 16 + digit(b[1])?))
        .collect()
}
fn api_bytes(s: &str, kind: ApiType, maximum: usize, invalid_code: u8) -> Result<Vec<u8>> {
    if s.split_once('_')
        .and_then(|(p, _)| ApiType::from_prefix(p))
        .is_some_and(|p| !p.is_base64())
        && s.len() > 4096
    {
        return Err(Error::Capacity);
    }
    if s.len() > maximum.saturating_mul(2).saturating_add(64) {
        return Err(Error::Capacity);
    }
    let (actual, bytes) =
        api::decode_with_limit(s, maximum).map_err(|_| Error::Invalid(invalid_code))?;
    if actual != kind {
        return Err(Error::Invalid(invalid_code));
    }
    Ok(bytes)
}
pub(super) fn account(v: &Value, maximum: usize) -> Result<Id> {
    let s = v.as_str().ok_or(Error::Invalid(6))?;
    let bytes = api_bytes(s, ApiType::AccountPubkey, maximum, 6)?;
    Ok(Id::new(
        ae_types::IdTag::Account,
        bytes.try_into().map_err(|_| Error::Invalid(6))?,
    ))
}
fn operation(v: &Value) -> Result<(&Value, BigInt)> {
    if v["type"] != "Spend.amount"
        || v["amount"]["currency"]["symbol"] != "AE"
        || v["amount"]["currency"]["decimals"] != json!(18)
    {
        return Err(invalid());
    }
    field(&v["operation_identifier"], "index")?;
    let address = field(&v["account"], "address")?;
    let amount = integer(text(&v["amount"]["value"])?)?;
    Ok((address, amount))
}
fn pair(v: &Value, maximum: usize) -> Result<(Id, Id, BigInt, String)> {
    let values = v.as_array().filter(|v| v.len() == 2).ok_or_else(invalid)?;
    let (from, _) = operation(&values[0])?;
    let from_id = account(from, maximum)?;
    let (to, amount) = operation(&values[1])?;
    let to_id = account(to, maximum)?;
    Ok((from_id, to_id, amount, text(from)?.into()))
}
fn limits(maximum: usize) -> (TransactionLimits, ae_state::transport::Config<'static>) {
    (
        TransactionLimits {
            rlp: ae_codec::rlp::DecodeLimits {
                max_input_bytes: maximum,
                max_items: 65536,
                max_depth: 64,
            },
            max_layers: 64,
            max_total_bytes: 32 << 20,
        },
        ae_state::transport::Config {
            limits: ae_state::transport::Limits {
                max_input_bytes: maximum,
                max_items: 65536,
                max_depth: 64,
                max_entries: 65536,
                max_work_bytes: 32 << 20,
                ..Default::default()
            },
            ..Default::default()
        },
    )
}
fn tx_error(e: ae_tx::Error) -> Error {
    if e.is_operational() {
        Error::Capacity
    } else {
        invalid()
    }
}
fn decode(v: &Value, maximum: usize) -> Result<Transaction> {
    let bytes = api_bytes(text(v)?, ApiType::Transaction, maximum, 8)?;
    let (limits, state) = limits(maximum);
    Transaction::decode_with_state_config(&bytes, limits, state).map_err(tx_error)
}
pub(super) fn signed(v: &Value, maximum: usize) -> Result<SignedTransaction<Transaction>> {
    let bytes = api_bytes(text(v)?, ApiType::Transaction, maximum, 8)?;
    let (limits, state) = limits(maximum);
    SignedTransaction::decode_with_state_config(&bytes, limits, state).map_err(tx_error)
}
pub(super) fn execute(op: Operation, v: &Value, network: &[u8], maximum: usize) -> Result<Value> {
    if v["network_identifier"]["blockchain"] != "aeternity" {
        return Err(invalid());
    }
    if op != Operation::Derive {
        field(&v["network_identifier"], "network")?;
    }
    match op {
        Operation::Derive => {
            if v["public_key"]["curve_type"] != "edwards25519" {
                return Err(invalid());
            }
            let bytes = hex(text(&v["public_key"]["hex_bytes"])?, maximum)?;
            if bytes.len() != 32 {
                return Err(Error::Invalid(6));
            }
            let address = api::encode(ApiType::AccountPubkey, &bytes);
            Ok(json!({"address":address,"account_identifier":{"address":address}}))
        }
        Operation::Preprocess => {
            let (_, _, _, from) = pair(&v["operations"], maximum)?;
            Ok(json!({"options":{"from":from}}))
        }
        Operation::Payloads => {
            // Read required metadata before operations, but defer integer parsing
            // until after native address checks. Request network is not compared.
            let nonce = field(&v["metadata"], "nonce")?;
            let fee = field(&v["metadata"], "fee")?;
            let (from, to, amount, address) = pair(&v["operations"], maximum)?;
            let mut spend = Spend::new(AccountPublicKey(from.value), to).map_err(tx_error)?;
            spend.set_amount(unsigned(amount)?);
            spend.set_fee(unsigned(integer(text(fee)?)?)?);
            let n = nonce.as_number().ok_or_else(invalid)?;
            spend.set_nonce(unsigned(integer(n.as_str())?)?);
            let bytes = spend.encode();
            let hash = ae_crypto::blake2b_256(&bytes);
            let payload = network
                .iter()
                .chain(hash.as_ref())
                .map(|b| format!("{b:02X}"))
                .collect::<String>();
            Ok(
                json!({"unsigned_transaction":api::encode(ApiType::Transaction,&bytes),"payloads":[{"account_identifier":{"address":address},"hex_bytes":payload,"signature_type":"ed25519"}]}),
            )
        }
        Operation::Parse => {
            let is_signed = v["signed"].as_bool().ok_or_else(invalid)?;
            // Parsing needs only a borrowed view, even for a spend with a large payload.
            let envelope;
            let transaction = if is_signed {
                envelope = signed(&v["transaction"], maximum)?;
                envelope.transaction()
            } else {
                &decode(&v["transaction"], maximum)?
            };
            if !transaction.layers().is_empty() {
                return Err(invalid());
            }
            let TransactionLeaf::Spend(spend) = transaction.leaf() else {
                return Err(invalid());
            };
            let from = api::encode(ApiType::AccountPubkey, spend.sender().as_ref());
            let to = api::encode_id(spend.recipient());
            if spend.amount().as_bytes().len() > 2048 {
                return Err(Error::Capacity);
            }
            let value = num_bigint::BigUint::from_bytes_be(spend.amount().as_bytes()).to_string();
            let negative = if value == "0" {
                value.clone()
            } else {
                format!("-{value}")
            };
            let operation = |i, address, amount| json!({"operation_identifier":{"index":i},"type":"Spend.amount","account":{"address":address},"amount":{"value":amount,"currency":{"symbol":"AE","decimals":18}}});
            let operations = vec![operation(0, &from, negative), operation(1, &to, value)];
            let signers = if is_signed {
                json!([{"address":from}])
            } else {
                json!([])
            };
            Ok(Value::Object(serde_json::Map::from_iter([
                ("operations".into(), Value::Array(operations)),
                ("account_identifier_signers".into(), signers),
            ])))
        }
        Operation::Combine => {
            let signatures = v["signatures"]
                .as_array()
                .filter(|v| v.len() == 1)
                .ok_or_else(invalid)?;
            let signature = &signatures[0];
            if signature["public_key"]["curve_type"] != "edwards25519"
                || signature["signature_type"] != "ed25519"
                || signature["signing_payload"]["signature_type"] != "ed25519"
            {
                return Err(invalid());
            }
            field(&signature["public_key"], "hex_bytes")?;
            let payload = &signature["signing_payload"];
            field(&payload["account_identifier"], "address")?;
            // Native combine requires this deprecated field even though the
            // payloads response omits it; its contents are not authenticated.
            field(payload, "address")?;
            field(payload, "hex_bytes")?;
            let bytes = hex(text(&signature["hex_bytes"])?, maximum)?;
            let tx = decode(&v["unsigned_transaction"], maximum)?;
            let sig = Signature::try_from(bytes.as_slice()).map_err(|_| invalid())?;
            let signed = SignedTransaction::new(tx, vec![sig]);
            Ok(json!({"signed_transaction":api::encode(ApiType::Transaction,&signed.encode())}))
        }
        Operation::Hash => {
            let tx = signed(&v["signed_transaction"], maximum)?;
            Ok(
                json!({"transaction_identifier":{"hash":api::encode(ApiType::TxHash,tx.hash().as_ref())}}),
            )
        }
        _ => Err(invalid()),
    }
}
