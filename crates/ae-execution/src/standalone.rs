// One raw FATE invocation. No transaction admission or persistent publication.
use crate::fate_chain::{self, remote::State};
use ae_codec::sophia::SophiaCode;
use ae_protocol::{Protocol, contracts::Version as ContractVersion};
use ae_state::{
    accounts::Account,
    contracts::{Code, Contract},
};
use ae_types::AccountPublicKey;
use ae_vm_fate::{
    Limits, encoding,
    machine::{
        self, Executor,
        program::remote::{
            self,
            context::{Consensus, Environment},
            invocation,
        },
    },
    maps::{
        listing::Overrides,
        order::{Atom, Mixing, Otp26, WordSize},
    },
    types::Version,
    value::{ObjectPayload, Value},
};
use num_bigint::BigInt;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy)]
pub struct Profile {
    pub protocol: Protocol,
    pub vm_version: Version,
    pub gas: u64,
    pub max_steps: usize,
    pub limits: Limits,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Returned {
        accumulator: Value,
        gas_left: BigInt,
    },
    Abort {
        reason: machine::Reason,
        gas_left: BigInt,
    },
    Revert {
        value: Vec<u8>,
        gas_left: BigInt,
    },
    Exception(machine::Exception),
}

#[derive(Debug)]
pub enum Error {
    InactiveVersion,
    ResourceLimit,
    Data(ae_vm_fate::Error),
    Setup(fate_chain::Error),
    Store(remote::HostFailure<fate_chain::Error>),
    Vm(machine::Error<fate_chain::Error>),
    Suspended,
    Incomplete,
}

// erlang_fate_invocation.json, non-debug build. Its atom snapshot lacks max_ttl.
// Ordering that needs this missing index propagates InvalidOrderProfile.
pub fn order() -> Result<Otp26, ae_vm_fate::Error> {
    use Atom::*;
    Otp26::new(
        WordSize::Bits64,
        Mixing::Crc32c,
        BTreeMap::from([
            (Deleted, 9614),
            (Address, 2486),
            (Any, 53),
            (Bits, 4247),
            (Boolean, 2492),
            (Bytes, 4246),
            (Channel, 9612),
            (Contract, 9380),
            (ContractBytearray, 9412),
            (False, 0),
            (Integer, 344),
            (List, 372),
            (Map, 1259),
            (Oracle, 9522),
            (OracleQuery, 9523),
            (StoreMap, 9413),
            (String, 957),
            (True, 1),
            (Tuple, 4071),
            (TypeVariable, 9414),
            (TypeRep, 9613),
            (Variant, 9524),
            (Void, 2858),
        ]),
    )
}

const fn key(n: u8) -> [u8; 32] {
    let mut k = [0; 32];
    k[31] = n;
    k
}
const CONTRACT: [u8; 32] = key(1);
const CALLER: [u8; 32] = key(9);

fn host(bytecode: &[u8], version: ContractVersion, limits: Limits) -> Result<State, Error> {
    let mut state = State {
        name_claim_bid_timeout: None,
        contract_cache: Default::default(),
        auth_tx: None,
        accounts: Default::default(),
        contracts: Default::default(),
        height: 50,
        authentication: Default::default(),
        events: vec![],
        names: Default::default(),
        name_cache: Default::default(),
        oracles: Default::default(),
        oracle_reads: Default::default(),
        name_base: None,
        oracle_base: None,
        onchain: None,
        history: Default::default(),
        environment: Environment {
            auth_tx_hash: None,
            origin: CALLER,
            gas_price: 0.into(),
            fee: 0.into(),
            beneficiary: key(0),
            timestamp: 0.into(),
            difficulty: 0.into(),
            block_gas_limit: 6_000_000.into(),
            network_id: b"ae_dev".to_vec(),
            consensus: Consensus::Pow,
            key_hash: key(0),
        },
    };
    for k in [CONTRACT, CALLER] {
        state
            .accounts
            .enter(&Account::new(AccountPublicKey(k), 0.into()))
            .map_err(|e| Error::Setup(fate_chain::Error::Accounts(e)))?;
    }
    // Host lookups expect a Sophia envelope. The invocation itself gets the
    // original raw bytecode, with no invented source or signature metadata.
    let wrapped = SophiaCode {
        version: 3,
        source_hash: vec![],
        type_info: vec![],
        byte_code: bytecode.to_vec(),
        compiler_version: None,
        payable: true,
    }
    .encode()
    .map_err(|e| {
        Error::Setup(fate_chain::Error::Contracts(
            ae_state::contracts::Error::Object(e),
        ))
    })?;
    let contract = Contract {
        public_key: CONTRACT,
        owner: AccountPublicKey(CALLER),
        version,
        code: Code::Inline(wrapped),
        log: vec![],
        active: true,
        referrers: vec![],
        deposit: 0.into(),
        object_version: version.object_version(),
    };
    let metadata = encoding::encode(&Value::Map(BTreeMap::new()), limits).map_err(Error::Data)?;
    state
        .contracts
        .insert(&contract, &BTreeMap::from([(vec![0, 0], metadata)]))
        .map_err(|e| Error::Setup(fate_chain::Error::Contracts(e)))?;
    Ok(state)
}

pub fn run(bytecode: &[u8], calldata: &[u8], profile: Profile) -> Result<Outcome, Error> {
    let Profile {
        protocol,
        vm_version,
        gas,
        max_steps,
        limits,
    } = profile;
    let version = ContractVersion {
        vm: vm_version as u16,
        abi: 3,
    };
    if !version.can_call(protocol) {
        return Err(Error::InactiveVersion);
    }
    // Check byte counts before allocating the transient host wrapper. VM
    // decoding additionally charges one shared budget for code and calldata.
    let ceiling = Limits::default();
    if limits.max_depth > ceiling.max_depth
        || limits.max_bytes > ceiling.max_bytes
        || limits.max_nodes > ceiling.max_nodes
        || max_steps > ceiling.max_nodes
        || bytecode
            .len()
            .checked_add(calldata.len())
            .is_none_or(|n| n > limits.max_bytes)
    {
        return Err(Error::ResourceLimit);
    }
    let host = host(bytecode, version, limits)?;
    let (store, limits) = host
        .contract_store_source(CONTRACT, limits)
        .map_err(Error::Store)?;
    let spec = invocation::Spec {
        contract: CONTRACT,
        bytecode,
        calldata,
        vm_version,
        gas: Value::Integer(gas.into()),
        value: Value::Integer(0.into()),
        store,
        allow_init: true,
    };
    let env = invocation::Environment {
        protocol: protocol as u32,
        caller: Some(ObjectPayload::Bytes(CALLER.to_vec())),
        metering_floor: None,
        debug: false,
    };
    let executor = Executor {
        context: &machine::Context {
            current_contract: CONTRACT,
            vm_version,
            in_auth: false,
            on_chain: true,
            reserved_gas: 0.into(),
            arithmetic_word_size: WordSize::Bits64,
            unicode_profile: ae_vm_fate::unicode::Profile::Otp26Unicode15,
            bls_profile: ae_crypto::bls::Profile::Mcl11976beLlvm64VintArm64,
        },
        order: &order().map_err(Error::Data)?,
        overrides: &Overrides::default(),
        contracts: &BTreeMap::new(),
    };
    match executor
        .run_invocation(&spec, &env, &host, limits, max_steps)
        .map_err(Error::Vm)?
    {
        remote::Outcome::Returned { state, .. } => Ok(Outcome::Returned {
            accumulator: state.program.machine.accumulator.top,
            gas_left: state.program.machine.meter.gas,
        }),
        remote::Outcome::Abort { state, reason, .. } => Ok(Outcome::Abort {
            reason,
            gas_left: state.program.machine.meter.gas,
        }),
        remote::Outcome::Revert { state, value, .. } => Ok(Outcome::Revert {
            value,
            gas_left: state.program.machine.meter.gas,
        }),
        remote::Outcome::Exception(e) => Ok(Outcome::Exception(e)),
        remote::Outcome::Break { .. } => Err(Error::Suspended),
        remote::Outcome::Continue { .. } => Err(Error::Incomplete),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // erlang_fate_invocation.json, Ceres VM 8, debug disabled. These
    // instructions use no pre-existing storage, balances or network ID.
    const SCALAR: &str = "8cfe0000000100370007010354822f00822f00";
    const CALL: &str = "2b11000000013f";
    fn profile() -> Profile {
        Profile {
            protocol: Protocol::Ceres,
            vm_version: Version::Three,
            gas: 10_000,
            max_steps: 100,
            limits: Limits::default(),
        }
    }
    fn execute(code: &str, call: &str) -> Outcome {
        run(
            &hex::decode(code).unwrap(),
            &hex::decode(call).unwrap(),
            profile(),
        )
        .unwrap()
    }
    #[test]
    fn captured_order_and_native_accumulator() {
        assert_eq!(
            order()
                .unwrap()
                .hash(&Value::Integer(0.into()), Limits::default())
                .unwrap(),
            4_032_019_466
        );
        for (code, call) in [
            (SCALAR, CALL),
            ("8cfe44d6441f00370007010354822f00822f00", "2b1144d6441f3f"),
        ] {
            assert_eq!(
                execute(code, call),
                Outcome::Returned {
                    accumulator: Value::Integer(42.into()),
                    gas_left: 9986.into()
                }
            );
        }
    }
    #[test]
    fn captured_exit_revert_and_exception_remain_distinct() {
        assert_eq!(
            execute("92fe0000000100370007fc03196661696c6564822f00822f00", CALL),
            Outcome::Abort {
                reason: machine::Reason::UserExit(b"failed".to_vec()),
                gas_left: 0.into()
            }
        );
        assert_eq!(
            execute(
                "94fe0000000100370007fb03217265766572746564822f00822f00",
                CALL
            ),
            Outcome::Revert {
                value: b"reverted".to_vec(),
                gas_left: 9990.into()
            }
        );
        assert_eq!(
            execute("80", "ff"),
            Outcome::Exception(machine::Exception::Native("function_clause"))
        );
    }
    #[test]
    fn gas_exhaustion_is_distinct_from_operational_limits() {
        let code = hex::decode(SCALAR).unwrap();
        let call = hex::decode(CALL).unwrap();
        let execute = |p| run(&code, &call, p);
        assert_eq!(
            execute(Profile {
                gas: 13,
                ..profile()
            })
            .unwrap(),
            Outcome::Abort {
                reason: machine::Reason::OutOfGas,
                gas_left: 0.into()
            }
        );
        assert!(matches!(
            execute(Profile {
                max_steps: 0,
                ..profile()
            }),
            Err(Error::Vm(machine::Error::Data(
                ae_vm_fate::Error::ResourceLimit
            )))
        ));
        let limits = Limits {
            max_bytes: code.len() + call.len() - 1,
            ..Limits::default()
        };
        assert!(matches!(
            execute(Profile {
                limits,
                ..profile()
            }),
            Err(Error::ResourceLimit)
        ));
        assert!(matches!(
            execute(Profile {
                protocol: Protocol::Iris,
                ..profile()
            }),
            Err(Error::InactiveVersion)
        ));
    }
}
