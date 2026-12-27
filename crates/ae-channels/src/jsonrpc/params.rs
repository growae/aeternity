use super::*;
use ae_codec::api::{self, ApiType};
pub(super) enum Failure {
    Error(Error),
    Silent,
}
impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::Error(error)
    }
}
pub(super) type Result<T> = std::result::Result<T, Failure>;
pub(super) fn integer(value: &Value, strings: bool) -> Option<BigInt> {
    let text = match value {
        Value::Number(n) => n.as_str(),
        Value::String(s) if strings => s,
        _ => return None,
    };
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}
pub(super) fn number(value: &Value) -> Result<Argument> {
    integer(value, false)
        .map(Argument::Integer)
        .ok_or_else(|| Error::atom("not_a_number").into())
}
pub(super) fn hash(value: &Value, kind: ApiType) -> Option<Vec<u8>> {
    api::decode_as(kind, value.as_str()?).ok()
}
pub(super) fn bytes(value: &Value, kind: ApiType, name: &str) -> Result<Argument> {
    hash(value, kind)
        .map(Argument::Binary)
        .ok_or_else(|| Error::broken(&[name]).into())
}
pub(super) fn pair(
    a: &Value,
    ak: ApiType,
    an: &str,
    b: &Value,
    bk: ApiType,
    bn: &str,
) -> Result<(Argument, Argument)> {
    match (hash(a, ak), hash(b, bk)) {
        (Some(a), Some(b)) => Ok((Argument::Binary(a), Argument::Binary(b))),
        (None, Some(_)) => Err(Error::broken(&[an]).into()),
        (Some(_), None) => Err(Error::broken(&[bn]).into()),
        _ => Err(Error::broken(&[an, bn]).into()),
    }
}
pub(super) fn keys(value: &Value, kind: ApiType) -> Option<Vec<Argument>> {
    value
        .as_array()?
        .iter()
        .map(|v| hash(v, kind).map(Argument::Binary))
        .collect()
}
pub(super) fn options(method: &str, params: &Value) -> Result<BTreeMap<&'static str, Argument>> {
    let names: &[&str] = match method {
        "channels.message" => &["from"],
        "channels.history.fetch" => &["n", "type", "tag"],
        "channels.update.new"
        | "channels.update.new_contract"
        | "channels.update.call_contract"
        | "channels.dry_run.call_contract" => &["block_hash", "meta"],
        "channels.deposit" | "channels.withdraw" => {
            &["meta", "block_hash", "nonce", "nonce", "fee", "gas_price"]
        }
        "channels.shutdown"
        | "channels.close_solo"
        | "channels.snapshot_solo"
        | "channels.slash"
        | "channels.settle" => &["nonce", "nonce", "fee", "gas_price"],
        "channels.force_progress" => &["nonce"],
        _ => &[],
    };
    let mut options = BTreeMap::new();
    for &name in names {
        let map = params.as_object().ok_or(Failure::Silent)?;
        let Some(value) = map.get(name) else { continue };
        let invalid = || Failure::Error(Error::field(name, "invalid"));
        let parsed = match name {
            // sc_ws_utils:parse_by_type only decodes hashes for binary values.
            "block_hash" | "from" if !value.is_string() => return Err(invalid()),
            "block_hash" => Argument::Binary(
                value
                    .as_str()
                    .and_then(|s| api::decode_block_hash(s).ok())
                    .map(|(_, b)| b)
                    .ok_or_else(|| Error::field(name, "broken_encoding"))?,
            ),
            "from" => Argument::Binary(
                hash(value, ApiType::AccountPubkey)
                    .ok_or_else(|| Error::field(name, "broken_encoding"))?,
            ),
            "meta" => Argument::List(
                value
                    .as_array()
                    .ok_or_else(invalid)?
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .map(|s| Argument::Binary(s.as_bytes().to_vec()))
                            .ok_or_else(invalid)
                    })
                    .collect::<Result<_>>()?,
            ),
            "type" | "tag" => {
                let allowed: &[&'static str] = if name == "type" {
                    &["rpt", "rcv", "snd", "req"]
                } else {
                    &[
                        "info",
                        "on_chain_tx",
                        "conflict",
                        "update",
                        "leave",
                        "error",
                        "debug",
                    ]
                };
                Argument::List(
                    value
                        .as_array()
                        .ok_or_else(invalid)?
                        .iter()
                        .map(|v| {
                            allowed
                                .iter()
                                .find(|&&a| Some(a) == v.as_str())
                                .copied()
                                .map(Argument::Atom)
                                .ok_or_else(invalid)
                        })
                        .collect::<Result<_>>()?,
                )
            }
            _ => Argument::Integer(integer(value, true).ok_or_else(invalid)?),
        };
        options.insert(name, parsed);
    }
    Ok(options)
}
