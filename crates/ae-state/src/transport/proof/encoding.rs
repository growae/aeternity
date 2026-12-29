use super::*;
use ae_codec::object::{FieldType as T, Value as V};

fn template() -> T {
    T::List(Box::new(T::Tuple(vec![
        T::Binary,
        T::List(Box::new(T::Tuple(vec![
            T::Binary,
            T::List(Box::new(T::Binary)),
        ]))),
    ])))
}
impl From<rlp::OutputLimit> for Error {
    fn from(_: rlp::OutputLimit) -> Self {
        Self::ResourceLimit
    }
}

fn entry<'a>(
    out: &mut rlp::ListWriter,
    b: &Budget,
    key: &[u8],
    values: impl Iterator<Item = Result<&'a [u8], Error>>,
) -> Result<(), Error> {
    b.entry(key)?;
    out.list(|pair| {
        pair.bytes(key)?;
        pair.list(|fields| {
            for value in values {
                let value = value?;
                b.charge(value.len().saturating_add(1))?;
                fields.bytes(value)?;
            }
            Ok(())
        })
    })
}

impl Proofs {
    pub fn serialize(&self, limits: Limits) -> Result<Vec<u8>, Error> {
        self.encode_parts(limits, None)
    }
    pub(super) fn encode_parts(
        &self,
        limits: Limits,
        packed: Option<&packed::Packed>,
    ) -> Result<Vec<u8>, Error> {
        let b = Budget::new(limits);
        let limit = if packed.is_some() {
            limits.max_work_bytes.min(limits.max_input_bytes)
        } else {
            limits.max_work_bytes
        };
        let out = rlp::ListWriter::encode(limit, |out| -> Result<(), Error> {
            out.bytes(&[ObjectTag::TreesPoi as u8])?;
            out.bytes(&[1])?;
            for (part, raw) in [
                (&self.accounts, None),
                (&self.calls, None),
                (&self.channels, None),
                (&self.contracts, packed),
                (&self.names, None),
                (&self.oracles, None),
            ] {
                out.list(|field| -> Result<(), Error> {
                    let Some(p) = part else { return Ok(()) };
                    field.list(|pair| {
                        pair.bytes(&p.root.0)?;
                        pair.list(|nodes| {
                            for (key, values) in &p.nodes {
                                entry(nodes, &b, key, values.iter().map(|v| Ok(v.as_slice())))?;
                            }
                            if let Some(raw) = raw {
                                debug_assert!(p.nodes.is_empty());
                                for (hash, range) in &raw.index {
                                    let bytes =
                                        &raw.bytes[range.start as usize..range.end as usize];
                                    let value = rlp::decode_with_limits(bytes, b.decode_limits())
                                        .map_err(object::ObjectError::from)?;
                                    let rlp::Rlp::List(values) = value else {
                                        return Err(Error::InvalidValue);
                                    };
                                    // Decode and re-encode, including permissive non-canonical inputs.
                                    entry(
                                        nodes,
                                        &b,
                                        &hash.0,
                                        values.into_iter().map(|v| match v {
                                            rlp::Rlp::Bytes(bytes) => Ok(bytes),
                                            _ => Err(Error::InvalidValue),
                                        }),
                                    )?;
                                }
                            }
                            Ok(())
                        })
                    })
                })?;
            }
            Ok(())
        })?;
        b.charge(out.len())?;
        Ok(out)
    }
    pub fn deserialize(bytes: &[u8], limits: Limits) -> Result<Self, Error> {
        let b = Budget::new(limits);
        let fields = b.decode(
            bytes,
            ObjectTag::TreesPoi,
            &[
                template(),
                template(),
                template(),
                template(),
                template(),
                template(),
            ],
        )?;
        let mut parts = fields.into_iter().map(|v| decode_part(v, &b));
        Ok(Self {
            accounts: parts.next().unwrap()?,
            calls: parts.next().unwrap()?,
            channels: parts.next().unwrap()?,
            contracts: parts.next().unwrap()?,
            names: parts.next().unwrap()?,
            oracles: parts.next().unwrap()?,
        })
    }
}
fn decode_part(v: V, b: &Budget) -> Result<Option<Proof>, Error> {
    let V::List(mut entries) = v else {
        return Err(Error::InvalidValue);
    };
    if entries.is_empty() {
        return Ok(None);
    }
    if entries.len() != 1 {
        return Err(Error::InvalidValue);
    }
    let V::Tuple(fields) = entries.pop().unwrap() else {
        return Err(Error::InvalidValue);
    };
    let mut fields = fields.into_iter();
    let (Some(V::Binary(root)), Some(V::List(nodes))) = (fields.next(), fields.next()) else {
        return Err(Error::InvalidValue);
    };
    let root = Hash256(root.try_into().map_err(|_| Error::InvalidValue)?);
    let mut out = Proof::new(root);
    for node in nodes {
        let V::Tuple(pair) = node else {
            return Err(Error::InvalidValue);
        };
        let mut pair = pair.into_iter();
        let (Some(V::Binary(key)), Some(V::List(values))) = (pair.next(), pair.next()) else {
            return Err(Error::InvalidValue);
        };
        b.entry(&key)?;
        let values = values
            .into_iter()
            .map(|v| match v {
                V::Binary(bytes) => {
                    b.charge(bytes.len())?;
                    Ok(bytes)
                }
                _ => Err(Error::InvalidValue),
            })
            .collect::<Result<Vec<_>, _>>()?;
        out.nodes.insert(key, values);
    }
    Ok(Some(out))
}
