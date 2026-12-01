// aehttp_dispatch_int:PostPayingFor, aeternity fa2a6d7. ISC: LICENSE.
use super::*;
use ae_tx::{SignedTransaction, Transaction};
use ae_types::Signature;
#[cfg(test)]
mod tests;

pub trait Authentication: Source {
    // Select current top environment/state independently of earlier nonce and
    // inner-builder reads. Verify in payer context with no inherited GA IDs.
    fn authenticate(
        &mut self,
        payer: [u8; 32],
        transaction: &SignedTransaction<Transaction>,
    ) -> Result<bool, SourceError<Self::Error>>;
}
pub fn build_paying_for<S: Authentication, O: MapOrder>(
    input: &Value,
    source: &mut S,
    config: &Config<'_, O>,
) -> Result<Value, Error<S::Error>> {
    prepare(input, &BTreeSet::new(), source, config)
}
fn prepare<S: Authentication, O: MapOrder>(
    input: &Value,
    undefined: &BTreeSet<String>,
    source: &mut S,
    config: &Config<'_, O>,
) -> Result<Value, Error<S::Error>> {
    let mut budget = Budget::new(config.limits);
    budget.input(input, 0)?;
    let input = input.as_object().ok_or_else(internal)?;
    budget.keys(input, config)?;
    let mut outer = Builder {
        input,
        undefined,
        data: BTreeMap::new(),
        budget,
    };
    for step in [
        Step::Required(&["payer_id", "fee", "tx"]),
        Step::Decode(&[("payer_id", Decode::Id(&[IdTag::Account]))]),
        Step::Nonce("payer_id"),
        Step::Integers(&["nonce", "fee"]),
    ] {
        outer.step(&step, source)?;
    }
    let envelope = outer.raw("tx")?.as_object().ok_or_else(internal)?;
    let inner = envelope.get("tx").ok_or_else(internal)?;
    let signatures = envelope.get("signatures").ok_or_else(internal)?;
    let kind = inner
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(internal)?;
    let operation = operation(kind).ok_or_else(internal)?;
    let payer = outer.id("payer_id")?;
    let (built, mut budget) = super::prepare_budget(
        operation,
        inner,
        &BTreeSet::new(),
        source,
        config,
        outer.budget,
    )
    .map_err(|error| match error {
        // Native produce_tx returns an HTTP tuple, while the PayingFor
        // error clause expects {error, HTTP}. Preserve that case-clause 500.
        Error::Rejected { .. } => internal(),
        other => other,
    })?;
    let encoded = built["tx"].as_str().ok_or_else(internal)?;
    budget.allocation(encoded.len())?;
    let bytes = api::decode_as(ApiType::Transaction, encoded).map_err(|_| internal())?;
    let limits = ae_tx::TransactionLimits {
        rlp: ae_codec::rlp::DecodeLimits {
            max_input_bytes: config.limits.input_bytes,
            max_items: config.limits.items,
            max_depth: config.limits.depth.min(256),
        },
        max_layers: 1,
        max_total_bytes: config.limits.input_bytes,
    };
    let tx = Transaction::decode_with_state_config(
        &bytes,
        limits,
        ae_state::transport::Config {
            limits: budget.proof_limits(),
            ..Default::default()
        },
    )
    .map_err(|e| {
        if e.is_operational() {
            Error::Capacity
        } else {
            internal()
        }
    })?;
    let signatures = signatures.as_array().ok_or_else(internal)?;
    budget.allocation(signatures.len().checked_mul(128).ok_or(Error::Capacity)?)?;
    let signatures = signatures
        .iter()
        .map(|raw| {
            let Some(Wire::Binary(bytes)) =
                budget.decode(raw, &Decode::Bytes(ApiType::Signature))?
            else {
                return Err(internal());
            };
            Signature::try_from(bytes.as_slice()).map_err(|_| internal())
        })
        .collect::<Result<Vec<_>, Error<S::Error>>>()?;
    let signed = SignedTransaction::new(tx, signatures);
    if !source
        .authenticate(payer.value, &signed)
        .map_err(super::source)?
    {
        return Err(reject(400, "Inner tx: invalid authentication"));
    }
    // Signed integers may reach authentication; the unsigned outer serializer
    // rejects negatives afterward, just as the original constructor does.
    let mut data = outer.data;
    let mut number = |key| match data.remove(key) {
        Some(Field::Integer(value)) => wire::unsigned(value),
        _ => Err(internal()),
    };
    let nonce = number("nonce")?;
    let fee = number("fee")?;
    budget.allocation(
        bytes
            .len()
            .checked_add(signed.signatures().len() * 64)
            .ok_or(Error::Capacity)?,
    )?;
    let signed_bytes = signed.encode();
    let wire = WireTransaction::new(
        TransactionKind::PayingFor,
        1,
        vec![
            ("payer_id".into(), Wire::Id(payer)),
            ("nonce".into(), Wire::Integer(nonce)),
            ("fee".into(), Wire::Integer(fee)),
            ("tx".into(), Wire::Binary(signed_bytes)),
        ],
    )
    .map_err(|_| internal())?
    .encode();
    let output = wire
        .len()
        .checked_add(4)
        .and_then(|n| n.div_ceil(3).checked_mul(4))
        .and_then(|n| n.checked_add(12))
        .ok_or(Error::Capacity)?;
    if output > config.limits.output_bytes {
        return Err(Error::Capacity);
    }
    budget.allocation(output)?;
    Ok(json!({"tx":api::encode(ApiType::Transaction,&wire)}))
}
fn operation(name: &str) -> Option<Operation> {
    if matches!(name, "SpendTx" | "SpendTxInput") {
        return Some(Operation::Spend);
    }
    Operation::ALL.into_iter().find(|op| {
        op.id()
            .strip_prefix("Post")
            .is_some_and(|id| name.strip_suffix("Tx") == Some(id))
    })
}
