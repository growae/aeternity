// Raw client contract arguments are resolved after selecting the pinned ledger.
use super::*;
use ae_types::AccountPublicKey;
use num_bigint::{BigInt, Sign};

#[derive(Debug, Clone)]
pub enum Contract {
    Create {
        vm_version: BigInt,
        abi_version: BigInt,
        code: Vec<u8>,
        deposit: Unsigned,
        call_data: Vec<u8>,
    },
    Call {
        contract: [u8; 32],
        abi_version: BigInt,
        amount: Unsigned,
        call_data: Vec<u8>,
    },
    ForceProgress {
        contract: [u8; 32],
        abi_version: BigInt,
        amount: Unsigned,
        call_data: Vec<u8>,
        gas: Unsigned,
        gas_price: Unsigned,
    },
}
impl Contract {
    pub fn input_bytes(&self) -> Option<usize> {
        let integer = |n: &BigInt| {
            let bytes = usize::try_from(n.bits().div_ceil(8)).ok()?;
            (bytes <= 4096).then_some(bytes)
        };
        let bytes = match self {
            Self::Create {
                vm_version,
                abi_version,
                code,
                deposit,
                call_data,
            } => integer(vm_version)?
                .checked_add(integer(abi_version)?)?
                .checked_add(code.len())?
                .checked_add(deposit.as_bytes().len())?
                .checked_add(call_data.len())?,
            Self::Call {
                abi_version,
                amount,
                call_data,
                ..
            }
            | Self::ForceProgress {
                abi_version,
                amount,
                call_data,
                ..
            } => integer(abi_version)?
                .checked_add(amount.as_bytes().len())?
                .checked_add(call_data.len())?,
        };
        let bytes = if let Self::ForceProgress { gas, gas_price, .. } = self {
            bytes
                .checked_add(gas.as_bytes().len())?
                .checked_add(gas_price.as_bytes().len())?
        } else {
            bytes
        };
        bytes.checked_add(std::mem::size_of::<Update>())
    }
    pub(super) fn update<A: ae_trie::NodeWriter + Clone, C: ae_trie::NodeWriter + Clone>(
        &self,
        actor: AccountPublicKey,
        state: &State<A, C>,
        reserve: &Unsigned,
    ) -> Result<Update, Error> {
        Ok(match self {
            Self::Create {
                vm_version,
                abi_version,
                code,
                deposit,
                call_data,
            } => {
                // Native assert_fields rejects the raw version pair. Do not
                // truncate it into a different valid VM or reject before pinning.
                let vm = u16::try_from(vm_version).map_err(|_| Error::NativeException)?;
                let abi = u16::try_from(abi_version).map_err(|_| Error::NativeException)?;
                Update::CreateContract {
                    owner: actor,
                    version: ae_protocol::contracts::Version { vm, abi },
                    code: code.clone(),
                    deposit: deposit.clone(),
                    call_data: call_data.clone(),
                }
            }
            Self::Call {
                contract,
                abi_version,
                amount,
                call_data,
            }
            | Self::ForceProgress {
                contract,
                abi_version,
                amount,
                call_data,
                ..
            } => {
                if abi_version.sign() == Sign::Minus {
                    ae_execution::channels::offchain::prepare_call(
                        actor,
                        *contract,
                        amount,
                        abi_version,
                        state.trees(),
                        reserve,
                    )
                    .map_err(|e| failure(state::Error::Execution(Box::new(e))))?;
                    // A stored contract ABI is unsigned, so this is unreachable.
                    return Err(Error::NativeException);
                }
                let (gas, gas_price) = match self {
                    Self::ForceProgress { gas, gas_price, .. } => (gas.clone(), gas_price.clone()),
                    _ => (1_000_000.into(), 1.into()),
                };
                Update::CallContract {
                    caller: actor,
                    contract: *contract,
                    abi_version: Unsigned::from_field_bytes(&abi_version.to_bytes_be().1)
                        .map_err(|_| Error::NativeException)?,
                    amount: amount.clone(),
                    gas,
                    gas_price,
                    call_data: call_data.clone(),
                    call_stack: vec![],
                }
            }
        })
    }
}

#[cfg(test)]
mod tests;
