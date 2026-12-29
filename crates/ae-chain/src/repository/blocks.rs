use super::*;
use crate::block::MicroBlock;
use ae_codec::headers::Header;

mod header;
mod stream;
pub(super) use header::decode as header;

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
    encode_record(block, config, present).map(|(record, _)| record)
}
fn encode_record(
    block: &Block,
    config: &ReadConfig,
    present: bool,
) -> Result<(Vec<u8>, usize), Error> {
    let present = present && matches!(block, Block::Key(k) if k.seal == [0; 42]);
    let header = block
        .header()
        .encode()
        .map_err(|_| Error::UnsupportedBlock)?;
    let mut hashes = Vec::new();
    let mut proof = Vec::new();
    let wire_size = match block {
        Block::Key(_) => header.len(),
        Block::Micro(m) => {
            if m.transactions.len() > config.max_transactions {
                return Err(Error::ResourceLimit);
            }
            let mut payload = 0usize;
            for tx in &m.transactions {
                let encoded = tx.encode();
                payload = payload
                    .checked_add(binary_size(&encoded)?)
                    .ok_or(Error::ResourceLimit)?;
                if payload > config.max_block_bytes.saturating_sub(header.len()) {
                    return Err(Error::ResourceLimit);
                }
                hashes.push(binary(blake2b_256(&encoded).0));
            }
            if let Some(p) = &m.proof {
                proof = p.encode().map_err(|_| Error::UnsupportedBlock)?;
            }
            micro_size(header.len(), m.header.common.version, payload, &proof)?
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
    let mut fields = vec![binary(header), list(hashes), binary(proof)];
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
    decode_with_transactions(view, bytes, |hash| view.transaction(hash))
}
pub(super) fn decode_with_transactions<S: Read>(
    view: &View<S>,
    bytes: &[u8],
    mut transaction: impl FnMut(
        Hash256,
    )
        -> Result<Option<ae_tx::SignedTransaction<ae_tx::Transaction>>, Error>,
) -> Result<(Block, usize), Error> {
    let config = view.config();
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
                let latest =
                    transaction(tx.hash())?.ok_or(Error::Corrupt("missing transaction"))?;
                if latest.encode() != tx.encode() {
                    return Err(Error::Corrupt("legacy transaction binding"));
                }
                *tx = latest;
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
                    .checked_add(tx.encode().len())
                    .ok_or(Error::ResourceLimit)?;
                if used > config.max_block_bytes {
                    return Err(Error::ResourceLimit);
                }
                transactions.push(tx);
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
    let (record, wire_size) = encode_record(&block, config, present)?;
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
