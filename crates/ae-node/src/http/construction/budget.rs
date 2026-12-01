use super::*;
pub(super) struct Budget {
    pub limits: Limits,
    remaining: usize,
    bytes: usize,
    items: usize,
}
impl Budget {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            remaining: limits.work_bytes,
            bytes: 0,
            items: 0,
        }
    }
    pub fn charge<E>(&mut self, n: usize) -> Result<(), Error<E>> {
        self.remaining = self.remaining.checked_sub(n).ok_or(Error::Capacity)?;
        Ok(())
    }
    pub fn allocation<E>(&mut self, n: usize) -> Result<(), Error<E>> {
        self.charge(
            n.checked_mul(32)
                .and_then(|n| n.checked_add(256))
                .ok_or(Error::Capacity)?,
        )
    }
    pub fn input<E>(&mut self, v: &Value, depth: usize) -> Result<(), Error<E>> {
        if depth > self.limits.depth.min(256) || self.items >= self.limits.items {
            return Err(Error::Capacity);
        }
        self.items += 1;
        self.charge(128)?;
        let mut size = 0usize;
        match v {
            Value::String(s) => size = s.len(),
            Value::Number(n) => {
                let s = n.as_str();
                if s.len() > self.limits.number_chars {
                    return Err(Error::Capacity);
                }
                size = s.len();
            }
            Value::Array(a) => {
                if a.len() > self.limits.items - self.items {
                    return Err(Error::Capacity);
                }
                for v in a {
                    self.input(v, depth + 1)?;
                }
            }
            Value::Object(m) => {
                if m.len() > self.limits.items - self.items {
                    return Err(Error::Capacity);
                }
                for (k, v) in m {
                    if k.len() > self.limits.key_bytes {
                        return Err(Error::Capacity);
                    }
                    self.allocation(k.len())?;
                    size = size.checked_add(k.len()).ok_or(Error::Capacity)?;
                    self.input(v, depth + 1)?;
                }
            }
            _ => {}
        }
        self.bytes = self.bytes.checked_add(size).ok_or(Error::Capacity)?;
        if self.bytes > self.limits.input_bytes {
            return Err(Error::Capacity);
        }
        self.allocation(size)
    }
    pub fn integer<E>(&mut self, v: &Value) -> Result<BigInt, Error<E>> {
        use std::borrow::Cow;
        let text = match v {
            Value::String(s) => Cow::Borrowed(s.as_str()),
            Value::Number(n) => Cow::Borrowed(n.as_str()),
            Value::Array(v) => {
                if v.len() > self.limits.number_chars {
                    return Err(Error::Capacity);
                }
                self.allocation(v.len())?;
                Cow::Owned(
                    v.iter()
                        .map(|n| {
                            n.as_u64()
                                .and_then(|n| u8::try_from(n).ok())
                                .map(char::from)
                                .ok_or_else(internal)
                        })
                        .collect::<Result<String, Error<E>>>()?,
                )
            }
            _ => return Err(internal()),
        };
        if text.len() > self.limits.number_chars {
            return Err(Error::Capacity);
        }
        self.allocation(text.len())?;
        let digits = text.strip_prefix(['+', '-']).unwrap_or(&text);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(internal());
        }
        text.parse().map_err(|_| internal())
    }
    pub fn decode<E>(&mut self, v: &Value, want: &Decode) -> Result<Option<Wire>, Error<E>> {
        let Some(s) = v.as_str() else {
            return Ok(None);
        };
        if s.len() > self.limits.input_bytes {
            return Err(Error::Capacity);
        }
        if s.split_once('_')
            .and_then(|(p, _)| ApiType::from_prefix(p))
            .is_some_and(|k| !k.is_base64())
            && s.len() > self.limits.base58_bytes
        {
            return Err(Error::Capacity);
        }
        self.allocation(s.len())?;
        let Ok((kind, bytes)) = api::decode_with_limit(s, self.limits.input_bytes) else {
            return Ok(None);
        };
        Ok(match want {
            Decode::Bytes(expected) if kind == *expected => Some(Wire::Binary(bytes)),
            Decode::Id(allowed) => {
                let tag = match kind {
                    ApiType::AccountPubkey => IdTag::Account,
                    ApiType::ContractPubkey => IdTag::Contract,
                    ApiType::Channel => IdTag::Channel,
                    ApiType::Commitment => IdTag::Commitment,
                    ApiType::Name => IdTag::Name,
                    ApiType::OraclePubkey => IdTag::Oracle,
                    _ => return Ok(None),
                };
                match <[u8; 32]>::try_from(bytes.as_slice()) {
                    Ok(key) if allowed.contains(&tag) => Some(Wire::Id(Id::new(tag, key))),
                    _ => None,
                }
            }
            _ => None,
        })
    }
    pub fn keys<E, O: MapOrder>(
        &mut self,
        map: &Map<String, Value>,
        config: &Config<'_, O>,
    ) -> Result<(), Error<E>> {
        self.allocation(map.len().checked_mul(128).ok_or(Error::Capacity)?)?;
        let entries: Vec<_> = map.iter().collect();
        let keys: Vec<_> = entries
            .iter()
            .map(|(k, _)| Fate::String(k.as_bytes().to_vec()))
            .collect();
        let order = config
            .order
            .indices(
                &keys.iter().collect::<Vec<_>>(),
                Traversal::ToList,
                ae_vm_fate::Limits {
                    max_bytes: self.remaining,
                    max_nodes: self.limits.items,
                    max_depth: self.limits.depth,
                },
            )
            .map_err(|e| match e {
                ae_vm_fate::Error::ResourceLimit => Error::Capacity,
                e => Error::MapOrder(e),
            })?;
        if order.len() != entries.len() {
            return Err(Error::InvalidOrder);
        }
        let mut seen = vec![false; entries.len()];
        for &i in &order {
            let mark = seen.get_mut(i).ok_or(Error::InvalidOrder)?;
            if *mark {
                return Err(Error::InvalidOrder);
            }
            *mark = true;
        }
        for i in order {
            let (key, value) = entries[i];
            if !config.existing_keys.contains(key) {
                return Err(reject(400, format!("Invalid parameter: {key}")));
            }
            if let Value::Object(m) = value {
                self.keys(m, config)?;
            }
        }
        Ok(())
    }
    pub fn proof_limits(&self) -> ae_state::transport::Limits {
        ae_state::transport::Limits {
            max_input_bytes: self.limits.input_bytes,
            max_items: self.limits.items,
            max_depth: self.limits.depth,
            max_entries: self.limits.items,
            max_key_bytes: self.limits.key_bytes,
            max_work_bytes: self.remaining,
        }
    }
}
