use super::*;
pub(super) fn unsigned<E>(n: BigInt) -> Result<Unsigned, Error<E>> {
    let (sign, bytes) = n.to_bytes_be();
    if sign == Sign::Minus {
        return Err(internal());
    }
    Unsigned::from_field_bytes(&bytes).map_err(|_| internal())
}
impl Builder<'_> {
    pub(super) fn finish<E>(mut self, op: Operation) -> Result<(Value, Budget), Error<E>> {
        let mut version = 1;
        if op == Operation::NameClaim && self.data.contains_key("name_fee") {
            version = 2;
        }
        if let Some(Field::Split(_, _)) = self.data.get("delegate_ids") {
            let Some(Field::Split(a, b)) = self.data.remove("delegate_ids") else {
                unreachable!()
            };
            self.data
                .insert("initiator_delegate_ids", Field::Wire(Wire::List(a)));
            self.data
                .insert("responder_delegate_ids", Field::Wire(Wire::List(b)));
            version = 2;
        }
        for (key, kind_name, value_name) in [
            (
                "oracle_ttl",
                if op == Operation::OracleRegister {
                    "ttl_type"
                } else {
                    "oracle_ttl_type"
                },
                if op == Operation::OracleRegister {
                    "ttl_value"
                } else {
                    "oracle_ttl_value"
                },
            ),
            ("query_ttl", "query_ttl_type", "query_ttl_value"),
            ("response_ttl", "response_ttl_type", "response_ttl_value"),
        ] {
            if let Some(Field::Ttl(kind, value)) = self.data.remove(key) {
                self.data.insert(kind_name, Field::Integer(kind.into()));
                self.data.insert(value_name, Field::Raw(value));
            }
        }
        if op == Operation::ContractCreate {
            let (Some(Field::Integer(vm)), Some(Field::Integer(abi))) = (
                self.data.remove("vm_version"),
                self.data.remove("abi_version"),
            ) else {
                return Err(internal());
            };
            // Erlang's 16-bit segments retain the low bits, even for signed or
            // arbitrarily wide integers. The historical equal <=2 case is raw.
            let packed = if vm == abi && abi <= BigInt::from(2) {
                abi
            } else {
                ((vm & BigInt::from(65535u32)) << 16) | (abi & BigInt::from(65535u32))
            };
            self.data.insert("ct_version", Field::Integer(packed));
        }
        self.data.entry("ttl").or_insert(Field::Integer(0.into()));
        let schema = op.kind().schema(version).ok_or_else(internal)?;
        let mut fields = Vec::new();
        for field in schema {
            let raw = self.data.remove(field.name.as_str()).ok_or_else(internal)?;
            let value = match raw {
                Field::Wire(v) => v,
                Field::Integer(n) => Wire::Integer(unsigned(n)?),
                Field::Raw(v) => match field.kind {
                    FieldType::Integer if v.is_number() => {
                        Wire::Integer(unsigned(self.budget.integer(v)?)?)
                    }
                    FieldType::Binary => {
                        let s = v.as_str().ok_or_else(internal)?;
                        self.budget.allocation(s.len())?;
                        Wire::Binary(s.as_bytes().to_vec())
                    }
                    _ => return Err(internal()),
                },
                _ => return Err(internal()),
            };
            fields.push((field.name, value));
        }
        let contract = if op == Operation::ContractCreate {
            let owner = fields
                .iter()
                .find_map(|(k, v)| {
                    if k == "owner_id" {
                        if let Wire::Id(id) = v {
                            Some(AccountPublicKey(id.value))
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                })
                .ok_or_else(internal)?;
            let nonce = fields
                .iter()
                .find_map(|(k, v)| {
                    if k == "nonce" {
                        if let Wire::Integer(n) = v {
                            Some(n)
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                })
                .ok_or_else(internal)?;
            Some(ae_state::contracts::contract_id(
                owner,
                ae_state::contracts::Nonce::Number(nonce),
            ))
        } else {
            None
        };
        let tx = WireTransaction::new(op.kind(), version, fields)
            .map_err(|_| internal())?
            .encode();
        let contract = contract.map(|id| api::encode(ApiType::ContractPubkey, &id.0));
        let response_bytes = tx
            .len()
            .checked_add(4)
            .and_then(|n| n.div_ceil(3).checked_mul(4))
            .and_then(|n| n.checked_add(3 + 9))
            .and_then(|n| n.checked_add(contract.as_ref().map_or(0, |s| 17 + s.len())))
            .ok_or(Error::Capacity)?;
        if response_bytes > self.budget.limits.output_bytes {
            return Err(Error::Capacity);
        }
        self.budget.allocation(response_bytes)?;
        let mut result = json!({"tx":api::encode(ApiType::Transaction,&tx)});
        if let Some(id) = contract {
            result["contract_id"] = id.into();
        }
        Ok((result, self.budget))
    }
}
