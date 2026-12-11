use super::*;
use ae_chain::forks::Deployment;
use ae_codec::api::{self, ApiType};
use ae_protocol::contracts::Version;

// Hardcoded Lima files are ordered objects, unlike Hyperchain genesis files.
// Preserve outer duplicates and nonce ties. The native inner map uses its
// last field value and an explicit pubkey field can replace the outer key.
pub fn decode(bytes: &[u8], limits: Limits) -> Result<Vec<Deployment>, Error> {
    let pairs = presets::ordered_object(bytes, limits.bytes, limits.contracts)?;
    let mut out = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        let mut spec = value.as_object().ok_or(Error::Shape)?.clone();
        spec.entry("pubkey").or_insert(Value::String(key));
        if spec.len() != 7 {
            return Err(Error::Configuration("fork contract fields"));
        }
        let field = |name| {
            spec.get(name)
                .ok_or(Error::Configuration("fork contract field"))
        };
        let binary = |name, kind| {
            api::decode_as(kind, field(name)?.as_str().ok_or(Error::Shape)?)
                .map_err(|_| Error::Address)
        };
        let unsigned = |name| presets::balance(field(name)?);
        let version = |name| {
            unsigned(name)?
                .to_u64()
                .ok()
                .and_then(|n| u16::try_from(n).ok())
                .ok_or(Error::Configuration("fork contract version"))
        };
        out.push(Deployment {
            key: binary("pubkey", ApiType::ContractPubkey)?
                .try_into()
                .map_err(|_| Error::Address)?,
            nonce: unsigned("nonce")?,
            amount: unsigned("amount")?,
            version: Version {
                vm: version("vm_version")?,
                abi: version("abi_version")?,
            },
            code: binary("code", ApiType::ContractBytearray)?,
            calldata: binary("call_data", ApiType::ContractBytearray)?,
        });
    }
    // Rosetta preserves file order. The transition engine sorts by nonce.
    Ok(out)
}

pub(super) fn canonical(migrations: &ae_chain::forks::PresetForks) -> Vec<u8> {
    if migrations.is_empty() {
        return vec![];
    }
    let encoded: Vec<_> = migrations
        .iter()
        .map(|(protocol, migration)| {
            let allocations =
                super::canonical_allocations(&[(*protocol, migration.allocations.clone())].into());
            let versions: Vec<_> = migration
                .contracts
                .iter()
                .map(|c| (c.version.vm.to_be_bytes(), c.version.abi.to_be_bytes()))
                .collect();
            rlp::encode(&Rlp::List(vec![
                Rlp::Bytes(&allocations),
                Rlp::List(
                    migration
                        .contracts
                        .iter()
                        .zip(&versions)
                        .map(|(c, (vm, abi))| {
                            Rlp::List(vec![
                                Rlp::Bytes(&c.key),
                                Rlp::Bytes(c.nonce.as_bytes()),
                                Rlp::Bytes(c.amount.as_bytes()),
                                Rlp::Bytes(vm),
                                Rlp::Bytes(abi),
                                Rlp::Bytes(&c.code),
                                Rlp::Bytes(&c.calldata),
                            ])
                        })
                        .collect(),
                ),
            ]))
        })
        .collect();
    rlp::encode(&Rlp::List(encoded.iter().map(|b| Rlp::Bytes(b)).collect()))
}
