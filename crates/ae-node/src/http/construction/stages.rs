use super::*;
impl<'a> Builder<'a> {
    pub(super) fn step<S: Source>(
        &mut self,
        step: &Step,
        source: &mut S,
    ) -> Result<(), Error<S::Error>> {
        match step {
            Step::Required(keys) => {
                let mut missing = Vec::new();
                for key in *keys {
                    if self.undefined.contains(*key) {
                        missing.push(*key);
                    } else {
                        let value = self.input.get(*key).ok_or_else(internal)?;
                        self.data.insert(key, Field::Raw(value));
                    }
                }
                fields_error(missing, "Not found")?;
            }
            Step::Optional(key, default) => {
                if !self.absent(key) {
                    self.data.insert(key, Field::Raw(&self.input[*key]));
                } else if matches!(default, DefaultValue::Zero) {
                    self.data.insert(key, Field::Integer(0.into()));
                }
            }
            Step::Decode(fields) => {
                let mut errors = Vec::new();
                for (key, decode) in *fields {
                    let raw = self.raw(key)?;
                    if let Some(v) = self.budget.decode(raw, decode)? {
                        self.data.insert(key, Field::Wire(v));
                    } else {
                        errors.push(*key);
                    }
                }
                fields_error(errors, "Invalid hash")?;
            }
            Step::Bytes(keys) => {
                self.decode_fields(keys, ApiType::ContractBytearray, "Not byte array")?
            }
            Step::Conditional(keys, ty) => {
                // Erlang numeric equality includes 1.0, prior to conversion.
                // A string "1" does not enable decoding.
                let raw_abi = match self.data.get("abi_version") {
                    Some(Field::Integer(i)) => i == &BigInt::from(1),
                    Some(Field::Raw(v)) => v.as_number().is_some_and(|n| n.as_f64() == Some(1.0)),
                    _ => false,
                };
                if raw_abi {
                    self.decode_fields(keys, *ty, "Invalid decode")?;
                }
            }
            Step::OptionalDecode(key, ty) => {
                let raw = self.raw(key)?;
                if let Some(v) = self.budget.decode(raw, &Decode::Bytes(*ty))? {
                    self.data.insert(key, Field::Wire(v));
                }
            }
            Step::Integers(keys) => {
                for key in *keys {
                    if !self.absent(key) {
                        let raw = &self.input[*key];
                        if let Value::Object(m) = raw {
                            if !m.contains_key("type") {
                                return Err(internal());
                            }
                            self.budget
                                .integer::<S::Error>(m.get("value").ok_or_else(internal)?)?;
                            self.data.insert(key, Field::Raw(raw));
                        } else {
                            let integer = self.budget.integer(raw)?;
                            self.data.insert(key, Field::Integer(integer));
                        }
                    }
                }
            }
            Step::Nonce(key) => {
                let nonce = if self.absent("nonce") {
                    let id = self.id(key)?;
                    let n = source
                        .nonce(id.value)
                        .map_err(super::source)?
                        .ok_or_else(|| reject(404, format!("Account of {key} not found")))?;
                    self.budget.allocation(n.as_bytes().len())?;
                    BigInt::from_bytes_be(Sign::Plus, n.as_bytes())
                } else {
                    self.budget.integer(&self.input["nonce"])?
                };
                self.data.insert("nonce", Field::Integer(nonce));
            }
            Step::Contract(key) => {
                let mut id = self.id(key)?;
                if id.tag == IdTag::Name {
                    let state = source.top_state().map_err(super::source)?;
                    id = source
                        .resolve_contract(&state, id.value)
                        .map_err(super::source)?
                        .ok_or_else(|| {
                            reject(
                                404,
                                format!(
                                    "Could not resolve contract address for '{}'",
                                    api::encode_id(id)
                                ),
                            )
                        })?;
                }
                let state = source.top_state().map_err(super::source)?;
                if id.tag != IdTag::Contract {
                    return Err(internal());
                }
                if !source
                    .contract_code_exists(&state, id.value)
                    .map_err(super::source)?
                {
                    return Err(reject(
                        404,
                        format!("Contract code for '{}' not found", api::encode_id(id)),
                    ));
                }
            }
            Step::Oracle(key) => {
                let id = self.id(key)?;
                if id.tag == IdTag::Oracle {
                    let state = source.top_state().map_err(super::source)?;
                    if !source
                        .oracle_exists(&state, id.value)
                        .map_err(super::source)?
                    {
                        return Err(reject(
                            404,
                            format!("Oracle address for key {key} not found"),
                        ));
                    }
                }
            }
            Step::OracleQuery(key, query) => {
                let id = self.id(key)?;
                let query_bytes = self.bytes(query)?.try_into().map_err(|_| internal())?;
                let state = source.top_state().map_err(super::source)?;
                if !source
                    .query_exists(&state, id.value, query_bytes)
                    .map_err(super::source)?
                {
                    return Err(reject(
                        404,
                        format!("Oracle query for key {query} not found"),
                    ));
                }
            }
            Step::Pointers(key) => {
                let raw = self.raw(key)?;
                let array = raw
                    .as_array()
                    .ok_or_else(|| reject(400, "Invalid pointers"))?;
                let mut pointers = Vec::new();
                for p in array.iter() {
                    let k = p
                        .get("key")
                        .and_then(Value::as_str)
                        .ok_or_else(|| reject(400, "Invalid pointers"))?;
                    let id = p.get("id").ok_or_else(|| reject(400, "Invalid pointers"))?;
                    let id = self
                        .budget
                        .decode(
                            id,
                            &Decode::Id(&[
                                IdTag::Account,
                                IdTag::Channel,
                                IdTag::Contract,
                                IdTag::Oracle,
                            ]),
                        )?
                        .ok_or_else(|| reject(400, "Invalid pointers"))?;
                    self.budget.allocation(k.len())?;
                    pointers.push(Wire::Tuple(vec![Wire::Binary(k.as_bytes().to_vec()), id]));
                }
                pointers.reverse();
                self.data.insert(key, Field::Wire(Wire::List(pointers)));
            }
            Step::Name(key) => {
                if let Err(e) = ae_codec::idna::to_ascii(self.bytes(key)?) {
                    let reason = match e {
                        ae_codec::idna::Error::NoRegistrar => "no_registrar",
                        ae_codec::idna::Error::RegistrarUnknown => "registrar_unknown",
                        ae_codec::idna::Error::MultipleNamespaces => "multiple_namespaces",
                        ae_codec::idna::Error::NoLabelInRegistrar => "no_label_in_registrar",
                        ae_codec::idna::Error::ReferenceException { .. } => return Err(internal()),
                        _ => "invalid_name",
                    };
                    return Err(reject(
                        400,
                        format!("Name validation failed with a reason: {reason}"),
                    ));
                }
            }
            Step::Delegates(key) => {
                let raw = self.raw(key)?;
                let field = if let Value::Object(m) = raw {
                    let first = m
                        .get("initiator")
                        .ok_or_else(|| reject(400, "Invalid hash: delegate_ids"))?;
                    let second = m
                        .get("responder")
                        .ok_or_else(|| reject(400, "Invalid hash: delegate_ids"))?;
                    Field::Split(self.delegates(first)?, self.delegates(second)?)
                } else {
                    Field::Wire(Wire::List(self.delegates(raw)?))
                };
                self.data.insert(key, field);
            }
            Step::Ttl(key, relative) => {
                let raw = self
                    .input
                    .get(*key)
                    .and_then(Value::as_object)
                    .ok_or_else(internal)?;
                let broken = || reject(400, format!("Broken TTL for key {key}"));
                let (ty, value) = (
                    raw.get("type").ok_or_else(broken)?,
                    raw.get("value").ok_or_else(broken)?,
                );
                let kind = match ty.as_str() {
                    Some("delta") => 0,
                    Some("block") if !relative => 1,
                    _ => {
                        if !matches!(ty, Value::String(_) | Value::Bool(_) | Value::Null) {
                            return Err(internal());
                        }
                        return Err(reject(
                            400,
                            format!(
                                "Invalid TTL type for key {key}; Allowed: {}",
                                if *relative { "delta" } else { "delta,block" }
                            ),
                        ));
                    }
                };
                self.data.insert(key, Field::Ttl(kind, value));
            }
            Step::Poi(key) => {
                use ae_state::transport::{Error as ProofError, Proofs};
                let limits = self.budget.proof_limits();
                let result =
                    Proofs::deserialize(self.bytes(key)?, limits).and_then(|p| p.serialize(limits));
                let bytes = match result {
                    Ok(v) => v,
                    Err(ProofError::ResourceLimit) => return Err(Error::Capacity),
                    Err(_) => return Err(reject(400, "Invalid proof of inclusion")),
                };
                self.budget.allocation(bytes.len())?;
                self.data.insert(key, Field::Wire(Wire::Binary(bytes)));
            }
        }
        Ok(())
    }
    fn decode_fields<E>(
        &mut self,
        keys: &'static [&'static str],
        ty: ApiType,
        reason: &str,
    ) -> Result<(), Error<E>> {
        let mut errors = Vec::new();
        for key in keys {
            let raw = self.raw(key)?;
            if let Some(v) = self.budget.decode(raw, &Decode::Bytes(ty))? {
                self.data.insert(key, Field::Wire(v));
            } else {
                errors.push(*key);
            }
        }
        fields_error(errors, reason)
    }
    fn delegates<E>(&mut self, raw: &Value) -> Result<Vec<Wire>, Error<E>> {
        let list = raw
            .as_array()
            .ok_or_else(|| reject(400, "Invalid hash: delegate_ids"))?;
        list.iter()
            .map(|v| {
                self.budget
                    .decode(v, &Decode::Id(&[IdTag::Account]))?
                    .ok_or_else(|| reject(400, "Invalid hash: delegate_ids"))
            })
            .collect()
    }
}
fn fields_error<E>(mut keys: Vec<&str>, reason: &str) -> Result<(), Error<E>> {
    if keys.is_empty() {
        Ok(())
    } else {
        keys.reverse();
        Err(reject(400, format!("{reason}: {}", keys.join(","))))
    }
}
