use super::*;
use crate::block::MicroBlock;
use ae_codec::headers::Header;

mod header;
mod stream;
pub(super) use header::decode as header;

type Signed = ae_tx::SignedTransaction<ae_tx::Transaction>;

// Keep the canonical transport used for the identity check until the caller
// has charged this transaction. Only one encoded transaction is live at a time.
pub(super) struct RecordTransaction {
    signed: Signed,
    wire: Vec<u8>,
    hash: Hash256,
}
impl RecordTransaction {
    pub(super) fn checked(
        signed: Signed,
        expected: Hash256,
        mismatch: &'static str,
        legacy: Option<&[u8]>,
    ) -> Result<Self, Error> {
        let wire = signed.encode();
        if legacy.is_some_and(|bytes| bytes != wire) {
            return Err(Error::Corrupt("legacy transaction encoding"));
        }
        let hash = blake2b_256(&wire);
        if hash != expected {
            return Err(Error::Corrupt(mismatch));
        }
        Ok(Self { signed, wire, hash })
    }

    pub(super) fn into_signed(self) -> Signed {
        self.signed
    }
}
#[derive(Default)]
struct CompactBody {
    hashes: Vec<Value>,
    payload: usize,
}
impl CompactBody {
    fn push(&mut self, hash: Hash256, wire: &[u8]) -> Result<(), Error> {
        self.payload = self
            .payload
            .checked_add(binary_size(wire)?)
            .ok_or(Error::ResourceLimit)?;
        self.hashes.push(binary(hash.0));
        Ok(())
    }
}

const MAGIC: &[u8] = b"\0aeblock\x01";
const PRESENT_MAGIC: &[u8] = b"\0aeblock\x02";
fn payload(bytes: &[u8]) -> Result<(&[u8], bool), Error> {
    if let Some(payload) = bytes.strip_prefix(MAGIC) {
        Ok((payload, false))
    } else if let Some(payload) = bytes.strip_prefix(PRESENT_MAGIC) {
        Ok((payload, true))
    } else {
        Err(Error::Corrupt("block record version"))
    }
}
fn validate_presence(header: &Header, present: bool) -> Result<(), Error> {
    if present && !matches!(header, Header::Key(k) if k.seal == [0; 42]) {
        return Err(Error::Corrupt("block seal presence"));
    }
    Ok(())
}
fn framed_size(payload: usize) -> Result<usize, Error> {
    let prefix = if payload <= 55 {
        1
    } else {
        1 + (usize::BITS - payload.leading_zeros()).div_ceil(8) as usize
    };
    payload.checked_add(prefix).ok_or(Error::ResourceLimit)
}
fn binary_size(bytes: &[u8]) -> Result<usize, Error> {
    if matches!(bytes, [byte] if *byte <= 0x7f) {
        Ok(1)
    } else {
        framed_size(bytes.len())
    }
}
// Wire microblocks contain a header followed by one RLP object. Its tag
// occupies one byte, and transactions and the optional proof each have
// their own list framing. Compact records store only transaction hashes.
fn micro_size(
    header: usize,
    version: u32,
    transactions: usize,
    proof: &[u8],
) -> Result<usize, Error> {
    let version = Unsigned::from(u64::from(version));
    let proof = if proof.is_empty() {
        0
    } else {
        binary_size(proof)?
    };
    let fields = [
        1,
        binary_size(version.as_bytes())?,
        framed_size(transactions)?,
        framed_size(proof)?,
    ];
    let payload = fields.into_iter().try_fold(0usize, |size, field| {
        size.checked_add(field).ok_or(Error::ResourceLimit)
    })?;
    header
        .checked_add(framed_size(payload)?)
        .ok_or(Error::ResourceLimit)
}
pub(super) fn encode(block: &Block, config: &ReadConfig) -> Result<Vec<u8>, Error> {
    encode_with_presence(block, config, false)
}
pub(super) fn encode_with_presence(
    block: &Block,
    config: &ReadConfig,
    present: bool,
) -> Result<Vec<u8>, Error> {
    let header = block
        .header()
        .encode()
        .map_err(|_| Error::UnsupportedBlock)?;
    let mut body = CompactBody::default();
    if let Block::Micro(m) = block {
        if m.transactions.len() > config.max_transactions {
            return Err(Error::ResourceLimit);
        }
        for tx in &m.transactions {
            let wire = tx.encode();
            body.push(blake2b_256(&wire), &wire)?;
            if body.payload > config.max_block_bytes.saturating_sub(header.len()) {
                return Err(Error::ResourceLimit);
            }
        }
    }
    assemble(block, config, present, header, body).map(|(record, _)| record)
}

// Both writers and readers reconstruct the full compact record. On reads the
// transaction hashes and sizes come from the checked signed records, never
// from the unverified list in the block envelope.
fn assemble(
    block: &Block,
    config: &ReadConfig,
    present: bool,
    header: Vec<u8>,
    body: CompactBody,
) -> Result<(Vec<u8>, usize), Error> {
    let present = present && matches!(block, Block::Key(k) if k.seal == [0; 42]);
    let mut proof = Vec::new();
    let wire_size = match block {
        Block::Key(_) => header.len(),
        Block::Micro(m) => {
            if let Some(p) = &m.proof {
                proof = p.encode().map_err(|_| Error::UnsupportedBlock)?;
            }
            micro_size(header.len(), m.header.common.version, body.payload, &proof)?
        }
    };
    if wire_size > config.max_block_bytes {
        return Err(Error::ResourceLimit);
    }
    if Header::decode(&header, config.mode).map_err(|_| Error::UnsupportedBlock)? != block.header()
    {
        return Err(Error::UnsupportedBlock);
    }
    if let Block::Micro(m) = block
        && let Some(original) = &m.proof
        && fraud::Proof::decode(&proof, config.mode, config.body).map_err(fraud_error)?
            != **original
    {
        return Err(Error::UnsupportedBlock);
    }
    let mut fields = vec![binary(header), list(body.hashes), binary(proof)];
    if present {
        fields.push(binary([1]));
    }
    let payload = list(fields).encode();
    ae_codec::rlp::decode_with_limits(&payload, config.body).map_err(|_| Error::ResourceLimit)?;
    let mut out = if present { PRESENT_MAGIC } else { MAGIC }.to_vec();
    out.extend(payload);
    if out.len() > config.max_block_bytes {
        return Err(Error::ResourceLimit);
    }
    Ok((out, wire_size))
}
pub(super) fn decode<S: Read>(view: &View<S>, bytes: &[u8]) -> Result<(Block, usize), Error> {
    decode_with_transactions(view.config(), bytes, |hash| view.record_transaction(hash))
}
pub(super) fn decode_with_transactions(
    config: &ReadConfig,
    bytes: &[u8],
    mut transaction: impl FnMut(Hash256) -> Result<Option<RecordTransaction>, Error>,
) -> Result<(Block, usize), Error> {
    if bytes.len() > config.max_block_bytes {
        return Err(Error::ResourceLimit);
    }
    if !bytes.starts_with(b"\0aeblock") {
        let mut block = Block::decode(bytes, config.block()).map_err(read_error)?;
        if block
            .encode()
            .map_err(|_| Error::Corrupt("legacy block encoding"))?
            != bytes
        {
            return Err(Error::Corrupt("legacy block encoding"));
        }
        if let Block::Micro(m) = &mut block {
            for tx in &mut m.transactions {
                let wire = tx.encode();
                let latest = transaction(blake2b_256(&wire))?
                    .ok_or(Error::Corrupt("missing transaction"))?;
                if latest.wire != wire {
                    return Err(Error::Corrupt("legacy transaction binding"));
                }
                *tx = latest.signed;
            }
        }
        return Ok((block, bytes.len()));
    }
    let (payload, present) = payload(bytes)?;
    let rlp = ae_codec::rlp::decode_with_limits(payload, config.body).map_err(|e| {
        if e == ae_codec::rlp::DecodeError::ResourceLimit {
            Error::ResourceLimit
        } else {
            Error::Corrupt("block record RLP")
        }
    })?;
    let value = Value::from_rlp(&rlp);
    let f = fields(&value, if present { 4 } else { 3 })?;
    if present && blob(&f[3])? != [1] {
        return Err(Error::Corrupt("block seal presence"));
    }
    let header =
        Header::decode(blob(&f[0])?, config.mode).map_err(|_| Error::Corrupt("stored header"))?;
    validate_presence(&header, present)?;
    let hashes = items(&f[1])?;
    if hashes.len() > config.max_transactions {
        return Err(Error::ResourceLimit);
    }
    let proof = blob(&f[2])?;
    let mut body = CompactBody::default();
    let block = match header {
        Header::Key(k) => {
            if !hashes.is_empty() || !proof.is_empty() {
                return Err(Error::Corrupt("key body"));
            }
            Block::Key(k)
        }
        Header::Micro(header) => {
            let mut transactions = Vec::new();
            let mut used = 0usize;
            for h in hashes {
                let tx = transaction(hash(h)?)?.ok_or(Error::Corrupt("missing transaction"))?;
                used = used
                    .checked_add(tx.wire.len())
                    .ok_or(Error::ResourceLimit)?;
                if used > config.max_block_bytes {
                    return Err(Error::ResourceLimit);
                }
                body.push(tx.hash, &tx.wire)?;
                transactions.push(tx.signed);
            }
            let proof = if proof.is_empty() {
                None
            } else {
                Some(Box::new(
                    fraud::Proof::decode(proof, config.mode, config.body).map_err(fraud_error)?,
                ))
            };
            Block::Micro(MicroBlock {
                header,
                transactions,
                proof,
            })
        }
    };
    let header = block
        .header()
        .encode()
        .map_err(|_| Error::UnsupportedBlock)?;
    let (record, wire_size) = assemble(&block, config, present, header, body)?;
    if record != bytes {
        return Err(Error::Corrupt("block record encoding"));
    }
    Ok((block, wire_size))
}
fn fraud_error(error: fraud::Error) -> Error {
    if matches!(
        error,
        fraud::Error::Object(ae_codec::object::ObjectError::Rlp(
            ae_codec::rlp::DecodeError::ResourceLimit
        ))
    ) {
        Error::ResourceLimit
    } else {
        Error::Corrupt("stored fraud proof")
    }
}
fn read_error(error: crate::block::Error) -> Error {
    match error {
        crate::block::Error::Transaction(e) if e.is_operational() => {
            Error::TransactionStorage(ae_tx::storage::Error::Transaction(e))
        }
        e if e.is_operational() => Error::ResourceLimit,
        _ => Error::Corrupt("legacy block encoding"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_and_legacy_reads_preserve_native_micros_and_exact_wire_limits() {
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/erlang_light_blocks.json"
        ))
        .unwrap();
        let rows = data["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 352);
        let mut charges = 0;
        for row in rows {
            let input = hex::decode(row["input"].as_str().unwrap()).unwrap();
            let block = Block::decode(&input, Default::default()).unwrap();
            let Block::Micro(micro) = &block else {
                panic!("expected microblock")
            };
            let wire = block.encode().unwrap();
            let compact = encode(&block, &ReadConfig::default()).unwrap();
            let load = |raw: &[u8], cap: usize| {
                let config = ReadConfig {
                    max_block_bytes: cap,
                    ..Default::default()
                };
                let mut txs = micro.transactions.iter();
                let out = decode_with_transactions(&config, raw, |id| {
                    let tx = txs.next().expect("one lookup per transaction");
                    let bytes = ae_tx::storage::encode(tx, config.transaction_record())?;
                    let signed = ae_tx::storage::decode(&bytes, config.transaction_record())?;
                    RecordTransaction::checked(signed, id, "transaction hash", None).map(Some)
                })?;
                assert!(txs.next().is_none());
                Ok::<_, Error>(out)
            };
            for raw in [&compact, &wire] {
                let cap = wire.len().max(raw.len());
                let (loaded, size) = load(raw, cap).unwrap();
                assert_eq!(loaded, block);
                assert_eq!(size, wire.len());
                assert!(matches!(load(raw, cap - 1), Err(Error::ResourceLimit)));
            }
            if compact.len() < wire.len() {
                charges += 1;
            }
        }
        assert_eq!(charges, 272);
    }

    #[test]
    fn compact_reads_bind_each_record_to_its_position_even_when_sizes_match() {
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/erlang_light_blocks.json"
        ))
        .unwrap();
        let raw = hex::decode(data["rows"][1]["input"].as_str().unwrap()).unwrap();
        let block = Block::decode(&raw, Default::default()).unwrap();
        let Block::Micro(m) = &block else { panic!() };
        let config = ReadConfig::default();
        let compact = encode(&block, &config).unwrap();
        let original = m.transactions[0].clone();
        let mut changed = original.clone();
        changed.add_signatures([ae_types::Signature([37; 64])]);
        assert_ne!(changed.hash(), original.hash());
        assert!(matches!(
            RecordTransaction::checked(changed, original.hash(), "staged transaction hash", None),
            Err(Error::Corrupt("staged transaction hash"))
        ));
        assert!(matches!(
            RecordTransaction::checked(
                original.clone(),
                original.hash(),
                "transaction hash",
                Some(&[])
            ),
            Err(Error::Corrupt("legacy transaction encoding"))
        ));
        assert!(matches!(
            decode_with_transactions(&config, &compact, |_| Ok(None)),
            Err(Error::Corrupt("missing transaction"))
        ));
        // Individually valid records in a different order must fail the
        // independent comparison against the original compact envelope.
        let mut txs = m.transactions.iter().rev();
        let res = decode_with_transactions(&config, &compact, |_| {
            let tx = txs.next().unwrap().clone();
            let hash = tx.hash();
            RecordTransaction::checked(tx, hash, "transaction hash", None).map(Some)
        });
        assert!(matches!(res, Err(Error::Corrupt("block record encoding"))));
    }

    #[test]
    fn transport_size_matches_rlp_at_prefix_boundaries() {
        for version in [1, 4, 127, 128, 256, u32::MAX] {
            for length in [0, 1, 2, 54, 55, 56, 127, 255, 256, 65535, 65536] {
                let tx = vec![0x7f; length];
                let proof = vec![0x80; length];
                let version_bytes = Unsigned::from(u64::from(version));
                let body = list(vec![
                    binary([ae_codec::object::ObjectTag::MicroBlock as u8]),
                    binary(version_bytes.as_bytes()),
                    list(vec![binary(&tx)]),
                    list(if proof.is_empty() {
                        vec![]
                    } else {
                        vec![binary(&proof)]
                    }),
                ])
                .encode();
                assert_eq!(
                    micro_size(216, version, binary_size(&tx).unwrap(), &proof),
                    Ok(216 + body.len())
                );
            }
        }
        assert_eq!(
            micro_size(216, 1, usize::MAX, &[]),
            Err(Error::ResourceLimit)
        );
        assert_eq!(micro_size(usize::MAX, 1, 0, &[]), Err(Error::ResourceLimit));
    }
}
