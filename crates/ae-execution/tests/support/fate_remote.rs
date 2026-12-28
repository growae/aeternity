use super::*;
use ae_execution::fate_chain::{
    TransferEvent,
    remote::{State as Chain, Store as RemoteStore},
};
use ae_state::{StateRoots, accounts::Accounts, contracts::Contracts};
use ae_tx::CanonicalTransaction;
use ae_vm_fate::machine::program::remote::Host;
use ae_vm_fate::{
    machine::program::{Entry, Frame, LocalFrame, remote},
    value::{ObjectKind, ObjectPayload},
};
use serde_json::json;
use std::sync::Arc;
type ChainState<A, C> = remote::State<RemoteStore, Chain<A, C>>;
static REMOTE: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../fixtures/erlang_fate_remote.json")).unwrap()
});

pub(super) fn start<H: Host<ae_execution::fate_chain::Error>, O: ae_vm_fate::maps::MapOrder>(
    executor: &Executor<'_, RemoteStore, O>,
    row: &J,
    gas: &J,
    host: H,
) -> (remote::State<RemoteStore, H>, Limits) {
    let mut stores = Stores::new(Version::for_protocol(
        row["protocol"].as_u64().unwrap() as u32
    ));
    stores.put_contract(
        small(1),
        executor
            .contracts
            .get(&small(1))
            .cloned()
            .unwrap_or_else(|| RemoteStore(backend())),
    );
    let machine = State {
        accumulator: Accumulator {
            top: Value::Void,
            rest: Default::default(),
        },
        memory: Default::default(),
        stores,
        meter: Meter {
            protocol: row["protocol"].as_u64().unwrap() as u32,
            gas: number(gas),
            created_cells: number(&row["initial"]["cells"]),
            metering_floor: None,
        },
    };
    let out = executor
        .start_remote_program(
            remote::LoadedCode {
                code: Arc::new(program_tests::code(&row["codes"][0])),
                vm_version: executor.context.vm_version,
            },
            Value::Object(ObjectKind::Address, ObjectPayload::Bytes(small(9).to_vec())),
            host,
            &machine,
            &Entry {
                function: Value::String(vec![0, 0, 0, 1]),
                arguments: vec![],
                call_value: 0.into(),
                allow_init: false,
            },
            Limits::default(),
        )
        .unwrap();
    let remote::Outcome::Continue {
        state,
        remaining_limits,
    } = out
    else {
        panic!("entry failed")
    };
    (state, remaining_limits)
}
fn selected(name: &str) -> &'static J {
    rows(&REMOTE["cases"])
        .iter()
        .find(|row| {
            row["name"] == name && row["protocol"] == 6 && row["vm"] == 8 && row["callee_vm"] == 8
        })
        .unwrap()
}
pub(super) fn sources() -> BTreeMap<[u8; 32], RemoteStore> {
    (1..=3)
        .map(|n| (small(n), RemoteStore(backend())))
        .collect()
}

#[test]
fn protected_remote_work_limits_and_store_fetches_are_retryable_without_partial_publication() {
    let row = selected("store_body");
    let run = rows(&row["runs"]).last().unwrap();
    let order = otp_order::profile(&REMOTE["profile"]);
    let overrides = Overrides::default();
    let sources = sources();
    let mut context = context(row);
    context.current_contract = small(1);
    context.reserved_gas = number(&row["reserved"]);
    let executor = Executor {
        context: &context,
        order: &order,
        overrides: &overrides,
        contracts: &sources,
    };
    let (state, limits) = start(&executor, row, &run["gas"], chain(row));
    let before = format!("{state:?}");
    assert!(matches!(
        executor.run_remote_program(&state, limits, 1),
        Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
    ));
    let remote::Outcome::Continue {
        state: at_call,
        remaining_limits,
    } = executor.advance_remote_program(&state, limits).unwrap()
    else {
        panic!()
    };
    let at_call_before = format!("{at_call:?}");
    assert!(matches!(
        executor.advance_remote_program(
            &at_call,
            Limits {
                max_depth: 2,
                ..remaining_limits
            }
        ),
        Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
    ));
    assert_eq!(format!("{at_call:?}"), at_call_before);
    let mut missing = sources.clone();
    missing.remove(&small(2));
    let limited = Executor {
        context: &context,
        order: &order,
        overrides: &overrides,
        contracts: &missing,
    };
    assert!(
        matches!(limited.run_remote_program(&state,limits,100),Err(Error::NeedContract(k)) if k==small(2))
    );
    assert_eq!(format!("{state:?}"), before);
    let terminal = &REMOTE["results"][run["terminal"].as_u64().unwrap() as usize];
    assert!(
        check(
            executor.run_remote_program(&state, limits, 100).unwrap(),
            terminal
        )
        .is_none()
    );
}

#[derive(Debug, Clone)]
struct FailingHost {
    inner: Chain,
    code_failure: bool,
    transfer_failure: bool,
}
impl remote::StoreAccess<ae_execution::fate_chain::Error> for FailingHost {
    fn store_loaded(
        &mut self,
        key: [u8; 32],
        limits: Limits,
    ) -> Result<Limits, remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.store_loaded(key, limits)
    }
}
impl Host<ae_execution::fate_chain::Error> for FailingHost {
    fn is_on_chain(&self) -> bool {
        self.inner.is_on_chain()
    }
    fn dry_run(&self) -> bool {
        self.inner.dry_run()
    }
    fn deploy(
        &mut self,
        creator: [u8; 32],
        source: &Value,
        amount: &Value,
        vm: VmVersion,
        protocol: u32,
        limits: Limits,
    ) -> Result<[u8; 32], remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner
            .deploy(creator, source, amount, vm, protocol, limits)
    }
    fn remove_deployment(
        &mut self,
        contract: [u8; 32],
        current: [u8; 32],
        amount: &Value,
        limits: Limits,
    ) -> Result<(), remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner
            .remove_deployment(contract, current, amount, limits)
    }

    fn auth_transaction(
        &mut self,
        vm: VmVersion,
        limits: Limits,
    ) -> Result<(BigInt, Value), remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.auth_transaction(vm, limits)
    }
    fn code(
        &mut self,
        key: &[u8],
        limits: Limits,
    ) -> Result<Option<remote::LoadedCode>, remote::HostFailure<ae_execution::fate_chain::Error>>
    {
        if self.code_failure {
            return Err(remote::HostFailure::Backend(
                ae_execution::fate_chain::Error::Contracts(ae_state::contracts::Error::Tree(
                    ae_trie::Error::Backend("injected code read".into()),
                )),
            ));
        }
        self.inner.code(key, limits)
    }
    fn transfer(
        &mut self,
        from: [u8; 32],
        to: [u8; 32],
        value: &BigInt,
    ) -> Result<(), remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.transfer(from, to, value)?;
        if self.transfer_failure {
            return Err(remote::HostFailure::Backend(
                ae_execution::fate_chain::Error::Accounts(ae_state::accounts::AccountError::Tree(
                    ae_trie::Error::Backend("injected transfer after write".into()),
                )),
            ));
        }
        Ok(())
    }
    fn spend(
        &mut self,
        f: [u8; 32],
        t: &[u8],
        v: &BigInt,
    ) -> Result<(), remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.spend(f, t, v)
    }
    fn oracle_read(
        &mut self,
        r: remote::hosts::OracleRead<'_>,
        l: Limits,
    ) -> Result<Value, remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.oracle_read(r, l)
    }
    fn oracle_write(
        &mut self,
        r: &remote::oracle_write::Request,
        p: u32,
        l: Limits,
    ) -> Result<
        remote::oracle_write::ResultValue,
        remote::HostFailure<ae_execution::fate_chain::Error>,
    > {
        self.inner.oracle_write(r, p, l)
    }
    fn name_hash(
        &mut self,
        op: &'static str,
        n: &[u8],
        l: Limits,
    ) -> Result<[u8; 32], remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.name_hash(op, n, l)
    }
    fn name_read(
        &mut self,
        n: &[u8],
        p: Option<&[u8]>,
        l: Limits,
    ) -> Result<Option<remote::names::Read>, remote::HostFailure<ae_execution::fate_chain::Error>>
    {
        self.inner.name_read(n, p, l)
    }
    fn name_write(
        &mut self,
        r: &remote::names::Request,
        p: u32,
        v: VmVersion,
        l: Limits,
    ) -> Result<BigInt, remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.name_write(r, p, v, l)
    }
    fn verify_delegation(
        &mut self,
        k: &[u8],
        m: &[u8],
        s: &[u8; 64],
        v: VmVersion,
    ) -> Result<bool, remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.verify_delegation(k, m, s, v)
    }
    fn environment(&self) -> &remote::context::Environment {
        self.inner.environment()
    }
    fn balance(
        &mut self,
        k: &[u8],
    ) -> Result<Option<BigInt>, remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.balance(k)
    }
    fn creator(
        &mut self,
        k: [u8; 32],
    ) -> Result<[u8; 32], remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.creator(k)
    }
    fn address_test(
        &mut self,
        w: remote::context::AddressTest,
        k: &[u8],
    ) -> Result<bool, remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.address_test(w, k)
    }
    fn block_hash(
        &mut self,
        h: u64,
        v: VmVersion,
        l: Limits,
    ) -> Result<[u8; 32], remote::HostFailure<ae_execution::fate_chain::Error>> {
        self.inner.block_hash(h, v, l)
    }
    fn height(&self) -> u64 {
        self.inner.height
    }
}
#[test]
fn owned_host_shares_local_steps_and_isolates_failed_transfers() {
    let row = selected("store_body");
    let run = rows(&row["runs"]).last().unwrap();
    let order = otp_order::profile(&REMOTE["profile"]);
    let overrides = Overrides::default();
    let sources = sources();
    let mut context = context(row);
    context.current_contract = small(1);
    context.reserved_gas = number(&row["reserved"]);
    let executor = Executor {
        context: &context,
        order: &order,
        overrides: &overrides,
        contracts: &sources,
    };
    let initial = Arc::new(FailingHost {
        inner: chain(row),
        code_failure: false,
        transfer_failure: true,
    });
    let before = format!("{initial:?}");
    let (entry, limits) = start(&executor, row, &run["gas"], initial.clone());
    let (owned, limits) = remote::OwnedState::from_state(entry, limits).unwrap();
    let mut checkpoint = owned.checkpoint(limits);
    let remote::OwnedOutcome::Continue {
        state: at_call,
        remaining_limits,
    } = executor
        .advance_owned_remote_program(&owned, limits, &mut checkpoint)
        .unwrap()
    else {
        panic!("local instruction failed")
    };
    assert!(Arc::ptr_eq(at_call.host(), &initial));
    // The backend performs the transfer before reporting the error.
    assert!(matches!(
        executor.advance_owned_remote_program(&at_call, remaining_limits, &mut checkpoint),
        Err(Error::Backend(_))
    ));
    assert!(Arc::ptr_eq(at_call.host(), &initial));
    assert_eq!(format!("{initial:?}"), before);
    let (mut retry, limits) = at_call.into_state(remaining_limits).unwrap();
    Arc::make_mut(&mut retry.session.host).transfer_failure = false;
    let (retry, limits) = remote::OwnedState::from_state(retry, limits).unwrap();
    let remote::OwnedOutcome::Continue {
        state: entered,
        remaining_limits,
    } = executor
        .advance_owned_remote_program(&retry, limits, &mut checkpoint)
        .unwrap()
    else {
        panic!("retry did not enter callee")
    };
    assert!(!Arc::ptr_eq(entered.host(), retry.host()));
    let (state, limits) = entered.into_state(remaining_limits).unwrap();
    let remote::Outcome::Returned { state, .. } =
        executor.run_remote_program(&state, limits, 100).unwrap()
    else {
        panic!("retry did not return")
    };
    let expected = &REMOTE["results"][run["terminal"].as_u64().unwrap() as usize]["state"];
    assert_eq!(
        state.program.machine.accumulator.top,
        value(&expected["top"])
    );
    assert_eq!(state.program.machine.meter.gas, number(&expected["gas"]));
    assert_chain(&state.session.host.inner, &expected["chain"]);
    assert_stores(&state.program.machine.stores, &expected["stores"]);
    assert_eq!(format!("{initial:?}"), before);
}

#[test]
fn protected_call_does_not_swallow_host_failures_or_publish_a_mutated_host_attempt() {
    let row = selected("store_body");
    let run = rows(&row["runs"]).last().unwrap();
    let order = otp_order::profile(&REMOTE["profile"]);
    let overrides = Overrides::default();
    let sources = sources();
    let mut context = context(row);
    context.current_contract = small(1);
    context.reserved_gas = number(&row["reserved"]);
    let executor = Executor {
        context: &context,
        order: &order,
        overrides: &overrides,
        contracts: &sources,
    };
    for (code_failure, transfer_failure) in [(true, false), (false, true)] {
        let host = FailingHost {
            inner: chain(row),
            code_failure,
            transfer_failure,
        };
        let (mut state, limits) = start(&executor, row, &run["gas"], host);
        let before = format!("{state:?}");
        assert!(matches!(
            executor.run_remote_program(&state, limits, 100),
            Err(Error::Backend(_))
        ));
        assert_eq!(format!("{state:?}"), before);
        state.session.host.code_failure = false;
        state.session.host.transfer_failure = false;
        let remote::Outcome::Returned { state, .. } =
            executor.run_remote_program(&state, limits, 100).unwrap()
        else {
            panic!("retry did not return")
        };
        let expected = &REMOTE["results"][run["terminal"].as_u64().unwrap() as usize]["state"];
        assert_eq!(
            state.program.machine.accumulator.top,
            value(&expected["top"])
        );
        assert_eq!(state.program.machine.meter.gas, number(&expected["gas"]));
        assert_chain(&state.session.host.inner, &expected["chain"]);
        assert_stores(&state.program.machine.stores, &expected["stores"]);
        assert!(state.session.snapshots.is_empty());
        assert!(state.program.cursor.frames.is_empty());
    }
}
pub(super) fn key(j: &J) -> [u8; 32] {
    bytes(j).try_into().unwrap()
}
pub(super) fn small(n: u8) -> [u8; 32] {
    let mut key = [0; 32];
    key[31] = n;
    key
}
pub(super) fn tree(j: &J) -> Trie<MemoryStore> {
    let mut t = Trie::new(MemoryStore::default());
    for row in rows(j) {
        t.put(
            &Nibbles::from_bytes(&bytes(&row["key"])),
            TrieValue::Bytes(bytes(&row["encoded"])),
        )
        .unwrap();
    }
    t
}
pub(super) fn chain(row: &J) -> Chain {
    let a = tree(&row["initial"]["chain"]["accounts"]);
    let c = tree(&row["contracts"]);
    Chain {
        name_claim_bid_timeout: None,
        contract_cache: Default::default(),
        auth_tx: None,

        accounts: Accounts::from_root(a.root_hash(), a.into_store()).unwrap(),
        contracts: Contracts::from_root(c.root_hash(), c.into_store()).unwrap(),
        authentication: Default::default(),
        oracle_base: None,
        name_base: None,
        name_cache: Default::default(),
        names: Default::default(),
        height: row["height"].as_u64().unwrap(),
        events: vec![],
        oracles: Default::default(),
        oracle_reads: Default::default(),
        onchain: None,
        history: Default::default(),
        environment: ae_vm_fate::machine::program::remote::context::Environment {
            auth_tx_hash: None,
            origin: small(9),
            gas_price: 0.into(),
            fee: 0.into(),
            beneficiary: small(0),
            timestamp: 0.into(),
            difficulty: 0.into(),
            block_gas_limit: 6000000.into(),
            network_id: b"ae_mainnet".to_vec(),
            consensus: ae_vm_fate::machine::program::remote::context::Consensus::Pow,
            key_hash: small(0),
        },
    }
}
fn oracle_cache(c: &ae_execution::fate_chain::oracle::Cache) -> J {
    let mut items = Vec::new();
    for (key, value) in &c.oracles {
        items.push(json!([
            "oracle",
            hex::encode(key),
            hex::encode(value.serialize().unwrap())
        ]));
    }
    for ((oracle, query), value) in &c.queries {
        items.push(json!([
            "oracle_query",
            [hex::encode(oracle), hex::encode(query)],
            hex::encode(value.serialize().unwrap())
        ]));
    }
    json!(items)
}
fn name_cache(c: &ae_execution::fate_chain::names::Cache) -> J {
    let mut entries = vec![];
    for (k, v) in &c.commitments {
        entries.push(json!([
            "commitment",
            hex::encode(k),
            hex::encode(v.serialize().unwrap())
        ]));
    }
    for (k, v) in &c.names {
        entries.push(json!([
            "name",
            hex::encode(k),
            hex::encode(v.serialize().unwrap())
        ]));
    }
    for (k, v) in &c.auctions {
        entries.push(json!([
            "name_auction",
            hex::encode(k),
            hex::encode(v.serialize().unwrap())
        ]));
    }
    json!(entries)
}
pub(super) fn tree_entries<S: ae_trie::NodeReader>(tree: &Trie<S>) -> J {
    json!(
        tree.iter()
            .map(|r| {
                let (k, TrieValue::Bytes(v)) = r.unwrap() else {
                    panic!()
                };
                let k: Vec<_> = k
                    .as_slice()
                    .chunks_exact(2)
                    .map(|p| p[0] << 4 | p[1])
                    .collect();
                json!({"key":hex::encode(k),"encoded":hex::encode(v)})
            })
            .collect::<Vec<_>>()
    )
}
pub(super) fn assert_chain<A: ae_trie::NodeWriter + Clone, C: ae_trie::NodeWriter + Clone>(
    actual: &Chain<A, C>,
    expected: &J,
) {
    if expected.get("base_contracts").is_some() {
        assert_eq!(
            deployment_tests::snapshot(actual),
            *expected,
            "deployment chain"
        );
        return;
    }
    if expected.get("name_objects").is_some() {
        assert_eq!(
            tree_entries(actual.names.tree()),
            expected["name_objects"],
            "name objects"
        );
        assert_eq!(
            tree_entries(actual.names.cache()),
            expected["name_expiry_entries"],
            "name expiry entries"
        );
        assert_eq!(
            json!(actual.names.cache_root_hash().map(|h| hex::encode(h.0))),
            expected["name_expiry_root"],
            "name expiry root"
        );
        assert_eq!(
            name_cache(&actual.name_cache),
            expected["name_reads"],
            "name primitive cache"
        );
        assert_eq!(
            actual
                .onchain
                .as_ref()
                .map(|v| name_cache(&v.name_cache))
                .unwrap_or(J::Null),
            expected["onchain_name_reads"],
            "onchain name cache"
        );
    }
    if expected.get("oracle_objects").is_some() {
        assert_eq!(
            tree_entries(actual.oracles.tree()),
            expected["oracle_objects"],
            "oracle objects"
        );
        assert_eq!(
            tree_entries(actual.oracles.cache()),
            expected["oracle_cache_entries"],
            "oracle expiry cache"
        );
        assert_eq!(
            json!(actual.oracles.cache_root_hash().map(|h| hex::encode(h.0))),
            expected["oracle_cache_root"],
            "oracle expiry cache root"
        );
    }
    if expected.get("oracle_reads").is_some() {
        assert_eq!(
            oracle_cache(&actual.oracle_reads),
            expected["oracle_reads"],
            "local oracle cache"
        );
        assert_eq!(
            actual
                .onchain
                .as_ref()
                .map(|c| oracle_cache(&c.oracle_reads))
                .unwrap_or(J::Null),
            expected["onchain_oracle_reads"],
            "onchain oracle cache"
        );
    }
    let accounts: Vec<_> = actual
        .accounts
        .tree()
        .iter()
        .map(|r| {
            let (k, TrieValue::Bytes(v)) = r.unwrap() else {
                panic!()
            };
            let key: Vec<_> = k
                .as_slice()
                .chunks_exact(2)
                .map(|p| p[0] << 4 | p[1])
                .collect();
            json!({"key":hex::encode(key),"encoded":hex::encode(v)})
        })
        .collect();
    assert_eq!(json!(accounts), expected["accounts"], "chain accounts");
    assert_eq!(
        json!(actual.accounts.root_hash().map(|h| hex::encode(h.0))),
        expected["root"],
        "account root"
    );
    assert_eq!(
        json!(hex::encode(
            StateRoots {
                accounts: actual.accounts.root_hash(),
                contracts: actual.contracts.root_hash(),
                oracles: actual.oracles.root_hash(),
                names: actual.names.root_hash(),
                ..Default::default()
            }
            .hash()
            .0
        )),
        expected["tree_root"],
        "tree root"
    );
    assert_eq!(
        json!(actual.events.iter().map(event_json).collect::<Vec<_>>()),
        expected["events"],
        "chain events"
    );
}
pub(super) fn assert_stores<S: ae_trie::NodeReader + Clone>(
    actual: &Stores<RemoteStore<S>>,
    expected: &J,
) {
    let entries: BTreeMap<_, _> = rows(expected).iter().map(|e| (key(&e[0]), &e[1])).collect();
    assert_eq!(
        actual.keys().collect::<Vec<_>>(),
        entries.keys().collect::<Vec<_>>(),
        "store keys"
    );
    for n in entries.keys() {
        let a = actual.entry(n);
        let e = entries.get(n);
        assert_eq!(a.is_some(), e.is_some(), "contract store {n:?}");
        if let (Some(a), Some(e)) = (a, e) {
            assert_eq!(a.dirty(), e["dirty"].as_bool().unwrap());
            let terms: BTreeMap<_, _> = rows(&e["terms"])
                .iter()
                .map(|t| (number(&t[0]), (value(&t[1]), t[2].as_bool().unwrap())))
                .collect();
            assert_eq!(a.terms(), &terms, "store terms {n:?}");
            assert_eq!(
                a.backend().0.0.read_cache(),
                &pairs(&e["reads"]),
                "read cache {n:?}"
            );
            assert_eq!(
                a.backend().0.0.write_cache(),
                &pairs(&e["writes"]),
                "write cache {n:?}"
            );
            assert_eq!(
                a.backend().0.0.cached_subtrees(),
                &rows(&e["subtrees"])
                    .iter()
                    .map(bytes)
                    .collect::<BTreeSet<_>>()
            );
        }
    }
}
fn assert_local(f: &LocalFrame, e: &J) {
    assert_eq!(f.function, value(&e[4]));
    assert_eq!(f.bindings, program_tests::bindings(&e[5]));
    assert_eq!(f.return_block, value(&e[6]));
    assert_eq!(
        f.stack.iter().cloned().collect::<Vec<_>>(),
        rows(&e[7]).iter().map(value).collect::<Vec<_>>()
    );
    assert_eq!(f.memory, memory(&e[8]));
    assert_eq!(f.call_value, number(&e[9]));
}
pub(super) fn assert_remote<
    S: ae_trie::NodeReader + Clone,
    A: ae_trie::NodeWriter + Clone,
    C: ae_trie::NodeWriter + Clone,
>(
    actual: &remote::State<RemoteStore<S>, Chain<A, C>>,
    expected: &J,
    pc: bool,
) {
    let m = &actual.program.machine;
    let c = &actual.program.cursor;
    let s = &actual.session;
    assert_eq!(m.accumulator.top, value(&expected["top"]), "top");
    assert_eq!(
        m.accumulator.rest.iter().cloned().collect::<Vec<_>>(),
        rows(&expected["rest"])
            .iter()
            .map(value)
            .collect::<Vec<_>>(),
        "rest"
    );
    assert_eq!(m.memory, memory(&expected["memory"]), "memory");
    assert_eq!(m.meter.gas, number(&expected["gas"]), "gas");
    assert_eq!(m.meter.created_cells, number(&expected["cells"]), "cells");
    assert_stores(&m.stores, &expected["stores"]);
    assert_chain(&s.host, &expected["chain"]);
    assert_eq!(c.function, value(&expected["function"]), "function");
    assert_eq!(c.block, value(&expected["block"]), "block");
    if pc {
        assert_eq!(
            c.instruction,
            expected["pc"].as_u64().unwrap() as usize,
            "pc"
        );
    }
    debug_tests::assert_info(&c.debug, &expected["debug"]);
    assert_eq!(c.returned, expected["returned"].as_bool().unwrap());
    assert_eq!(c.call_value, number(&expected["call_value"]));
    assert_eq!(c.bindings, program_tests::bindings(&expected["bindings"]));
    assert_eq!(s.current_contract, key(&expected["current"]));
    assert_eq!(s.vm_version as u64, expected["vm"].as_u64().unwrap());
    assert_eq!(s.caller, value(&expected["caller"]));
    assert_eq!(
        s.seen_contracts,
        rows(&expected["seen"]).iter().map(key).collect::<Vec<_>>()
    );
    assert_eq!(
        s.code_cache.keys().copied().collect::<Vec<_>>(),
        rows(&expected["code_cache"])
            .iter()
            .map(key)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        c.frames.len(),
        rows(&expected["frames"]).len(),
        "frame count"
    );
    if !expected["creator_cache"].is_null() {
        assert_eq!(
            s.creator_cache,
            rows(&expected["creator_cache"])
                .iter()
                .map(|p| (key(&p[0]), key(&p[1])))
                .collect()
        );
        let logs: Vec<_> = rows(&expected["logs"])
            .iter()
            .map(|l| remote::context::Log {
                contract: key(&l[0]),
                payload: bytes(&l[2]),
                topics: rows(&l[1])
                    .iter()
                    .map(|v| match value(v) {
                        Value::Object(_, p) => p,
                        _ => panic!(),
                    })
                    .collect(),
            })
            .collect();
        assert_eq!(s.logs, logs, "logs");
    }
    let (mut caller, mut contract, mut vm) = (s.caller.clone(), s.current_contract, s.vm_version);
    for (f, e) in c.frames.iter().rev().zip(rows(&expected["frames"])) {
        match f {
            Frame::Init(f) => {
                assert_eq!(e[0], "init");
                assert_eq!(f.contract, key(&e[1]));
                assert_eq!(f.source, value(&e[2]));
                assert_eq!(f.amount, value(&e[3]));
                assert_eq!(f.protected, e[4].as_bool().unwrap());
            }
            Frame::Gas(n) => {
                assert_eq!(e[0], "gas");
                assert_eq!(*n, number(&e[1]));
            }
            Frame::Local(f) => {
                assert_eq!(e[0], "call");
                assert_eq!(caller, value(&e[1]));
                assert_eq!(contract, key(&e[2]));
                assert_eq!(vm as u64, e[3].as_u64().unwrap());
                assert_local(f, e);
            }
            Frame::Remote(f) => {
                assert_eq!(e[0], "call");
                assert_eq!(f.caller, value(&e[1]));
                assert_eq!(f.contract, key(&e[2]));
                assert_eq!(f.vm_version as u64, e[3].as_u64().unwrap());
                assert_local(&f.local, e);
                caller = f.caller.clone();
                contract = f.contract;
                vm = f.vm_version;
            }
            Frame::ReturnCheck(f) => {
                assert_eq!(e[0], "check");
                assert_eq!(f.bindings, program_tests::bindings(&e[1]));
                assert_eq!(f.protected, e[2].as_bool().unwrap());
                assert_eq!(f.returns, values::ty(&e[3]));
                let snap = s.snapshots.get(&f.checkpoint).unwrap();
                assert_stores(&snap.stores, &e[4]);
                assert_chain(&snap.host, &e[5]);
            }
        }
    }
}
pub(super) fn check<A: ae_trie::NodeWriter + Clone, C: ae_trie::NodeWriter + Clone>(
    out: remote::Outcome<RemoteStore, Chain<A, C>>,
    e: &J,
) -> Option<(ChainState<A, C>, Limits)> {
    match out {
        remote::Outcome::Break {
            state,
            remaining_limits,
        } => {
            assert_eq!(e["kind"], "break");
            assert!(state.program.cursor.suspended);
            assert_remote(&state, &e["state"], true);
            Some((state, remaining_limits))
        }
        remote::Outcome::Continue {
            state,
            remaining_limits,
        } => {
            assert_eq!(e["kind"], "next");
            assert_remote(&state, &e["state"], true);
            Some((state, remaining_limits))
        }
        remote::Outcome::Returned { state, .. } => {
            assert_eq!(e["kind"], "returned");
            assert_remote(&state, &e["state"], true);
            None
        }
        remote::Outcome::Abort { state, reason, .. } => {
            assert_eq!(e["kind"], "abort");
            assert_reason(&reason, &e["reason"]);
            assert_remote(&state, &e["state"], false);
            None
        }
        remote::Outcome::Revert {
            state, value: v, ..
        } => {
            assert_eq!(e["kind"], "revert");
            assert_eq!(v, bytes(&e["value"]));
            assert_remote(&state, &e["state"], false);
            None
        }
        remote::Outcome::Exception(exception) => {
            assert_eq!(e["kind"], "exception");
            match exception {
                Exception::UnknownInstruction => assert_eq!(e["reason"], "unknown_instruction"),
                Exception::Native(s) => assert_eq!(s, string(&e["reason"])),
                Exception::Host { .. } => {}
                Exception::Exit(s) => {
                    assert_eq!(s, "op_not_implemented_yet");
                    assert_eq!(e["reason"], "exit_unimplemented");
                }
                Exception::DetachedValueType {
                    value: v,
                    expected: t,
                } => {
                    assert_eq!(e["reason"], "detached_value_type");
                    assert_eq!(v, value(&e["value"]));
                    assert_eq!(t, string(&e["expected"]));
                }
                e => panic!("unexpected {e:?}"),
            };
            None
        }
    }
}
#[test]
fn remote_programs_and_protected_recovery_match_original_instruction_and_whole_engine_traces() {
    assert_eq!(REMOTE["base"], FIXTURE["base"]);
    let order = otp_order::profile(&REMOTE["profile"]);
    let overrides = Overrides::default();
    let sources = BTreeMap::from([
        (small(1), RemoteStore(backend())),
        (small(2), RemoteStore(backend())),
        (small(3), RemoteStore(backend())),
    ]);
    for row in rows(&REMOTE["cases"]) {
        let mut context = context(row);
        context.current_contract = small(1);
        context.reserved_gas = number(&row["reserved"]);
        let executor = Executor {
            context: &context,
            order: &order,
            overrides: &overrides,
            contracts: &sources,
        };
        let code = remote::LoadedCode {
            code: Arc::new(program_tests::code(&row["codes"][0])),
            vm_version: context.vm_version,
        };
        for run in rows(&row["runs"]) {
            let label = format!(
                "case {} {} protocol {} vm {} callee {} gas {}",
                row["case_id"],
                row["name"],
                row["protocol"],
                row["vm"],
                row["callee_vm"],
                run["gas"]
            );
            let mut stores = Stores::new(Version::for_protocol(
                row["protocol"].as_u64().unwrap() as u32
            ));
            stores.put_contract(small(1), RemoteStore(backend()));
            let machine = State {
                accumulator: Accumulator {
                    top: Value::Void,
                    rest: Default::default(),
                },
                memory: Default::default(),
                stores,
                meter: Meter {
                    protocol: row["protocol"].as_u64().unwrap() as u32,
                    gas: number(&run["gas"]),
                    created_cells: number(&row["initial"]["cells"]),
                    metering_floor: None,
                },
            };
            let start = executor
                .start_remote_program(
                    code.clone(),
                    Value::Object(ObjectKind::Address, ObjectPayload::Bytes(small(9).to_vec())),
                    chain(row),
                    &machine,
                    &Entry {
                        function: Value::String(vec![0, 0, 0, 1]),
                        arguments: vec![],
                        call_value: 0.into(),
                        allow_init: false,
                    },
                    Limits::default(),
                )
                .unwrap();
            let remote::Outcome::Continue {
                mut state,
                mut remaining_limits,
            } = start
            else {
                panic!("entry failed")
            };
            for (index, step) in rows(&run["steps"]).iter().enumerate() {
                let e = &REMOTE["results"][step.as_u64().unwrap() as usize];
                let out = executor
                    .advance_remote_program(&state, remaining_limits)
                    .unwrap_or_else(|e| panic!("{label} step {index}: {e:?}"));
                let checked =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| check(out, e)))
                        .unwrap_or_else(|error| {
                            eprintln!("{label} step {index}");
                            std::panic::resume_unwind(error)
                        });
                if let Some((next, limits)) = checked {
                    state = next;
                    remaining_limits = limits;
                } else {
                    assert_eq!(index + 1, rows(&run["steps"]).len());
                    break;
                }
            }
        }
    }
}

pub(super) fn event_json(e: &TransferEvent) -> J {
    match e {
        TransferEvent::DeploymentCall { info } => {
            json!({"kind":"internal_call","info":info,"transaction":null,"type":"non_tx","tx_hash":""})
        }
        TransferEvent::NameCall { info, transaction } => {
            json!({"kind":"internal_call","info":info,"transaction":transaction.as_ref().map(|t|hex::encode(t.encode())),"type":"non_tx","tx_hash":""})
        }
        TransferEvent::NameDelta {
            info,
            account,
            debit,
            amount,
        } => {
            let n = BigInt::from_bytes_be(num_bigint::Sign::Plus, amount.as_bytes());
            json!({"kind":"delta","key":hex::encode(account.0),"amount":if *debit {(-n).to_string()} else {n.to_string()},"info":info,"type":"non_tx","tx_hash":""})
        }
        TransferEvent::OracleCall { info, transaction } => {
            json!({"kind":"internal_call","info":info,"transaction":hex::encode(transaction.encode()),"type":"non_tx","tx_hash":""})
        }
        TransferEvent::OracleDelta {
            info,
            account,
            debit,
            amount,
        } => {
            let n = BigInt::from_bytes_be(num_bigint::Sign::Plus, amount.as_bytes());
            json!({"kind":"delta","key":hex::encode(account.0),"amount":if *debit {(-n).to_string()} else {n.to_string()},"info":info,"type":"non_tx","tx_hash":""})
        }
        TransferEvent::InternalCall(tx) => {
            json!({"kind":"internal_call","info":String::from_utf8_lossy(tx.payload()),"transaction":hex::encode(tx.encode()),"type":"non_tx","tx_hash":""})
        }
        TransferEvent::Delta {
            account,
            debit,
            amount,
        } => {
            let n = BigInt::from_bytes_be(num_bigint::Sign::Plus, amount.as_bytes());
            json!({"kind":"delta","key":hex::encode(account.0),"amount":if *debit {(-n).to_string()} else {n.to_string()},"info":"Spend.amount","type":"non_tx","tx_hash":""})
        }
    }
}

#[test]
fn reported_remote_exhaustion_keeps_exact_pc_and_retryable_input() {
    use ae_vm_fate::machine::resources::{Allowance, Checkpoint, Phase, Site};
    let row = selected("store_body");
    let run = rows(&row["runs"]).last().unwrap();
    let order = otp_order::profile(&REMOTE["profile"]);
    let overrides = Overrides::default();
    let sources = sources();
    let mut context = context(row);
    context.current_contract = small(1);
    context.reserved_gas = number(&row["reserved"]);
    let executor = Executor {
        context: &context,
        order: &order,
        overrides: &overrides,
        contracts: &sources,
    };
    let (mut state, ordinary_limits) = start(&executor, row, &run["gas"], chain(row));
    // An ordinary unused local value makes the state-copy accounting boundary
    // observable before the fixture's first instruction, without a host failure.
    let register = Register::Variable(Value::Integer(99.into()));
    state.program.machine.memory.insert(
        register.clone(),
        Value::List(vec![Value::Integer(1.into()); 128]),
    );
    let index = state
        .program
        .machine
        .memory
        .keys()
        .position(|key| key == &register)
        .unwrap();
    let before = format!("{state:?}");
    for max_nodes in [64, 65] {
        let limits = Limits {
            max_nodes,
            ..ordinary_limits
        };
        let mut checkpoint = Checkpoint::new(small(0), limits);
        assert!(matches!(
            executor.advance_remote_program_with_checkpoint(&state, limits, &mut checkpoint),
            Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
        ));
        assert!(matches!(
            executor.advance_remote_program(&state, limits),
            Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
        ));
        assert_eq!(checkpoint.site, Site::Advance);
        assert_eq!(checkpoint.phase, Phase::MemoryValue(index));
        assert_eq!(checkpoint.location.contract, small(1));
        assert_eq!(checkpoint.location.function, Some([0, 0, 0, 1]));
        assert_eq!(checkpoint.location.block, Some(0));
        assert_eq!(checkpoint.location.instruction, Some(0));
        assert!(checkpoint.location.opcode.is_some());
        let detail = checkpoint.value_walk.unwrap();
        assert_eq!(
            detail.dimension,
            ae_vm_fate::value::ResourceDimension::Nodes
        );
        assert_eq!(detail.visited_nodes, checkpoint.allowance.nodes);
        assert_eq!(detail.depth, 1);
        let charged = checkpoint.charged_before(Allowance::from(limits)).unwrap();
        assert_eq!(charged.0 + detail.visited_nodes, max_nodes);
        assert_eq!(format!("{state:?}"), before);
    }
    let mut checkpoint = Checkpoint::new(small(0), ordinary_limits);
    let observed = executor
        .advance_remote_program_with_checkpoint(&state, ordinary_limits, &mut checkpoint)
        .unwrap();
    let ordinary = executor
        .advance_remote_program(&state, ordinary_limits)
        .unwrap();
    assert_eq!(format!("{observed:?}"), format!("{ordinary:?}"));
    assert_eq!(format!("{state:?}"), before);
}

#[test]
fn owned_prefixes_preserve_borrowed_and_native_recovery_states() {
    use ae_vm_fate::machine::resources::Checkpoint;
    let order = otp_order::profile(&REMOTE["profile"]);
    let overrides = Overrides::default();
    let sources = sources();
    let mut checked = 0;
    let mut advanced = 0;
    let mut missing_retries = 0;
    let mut missing = sources.clone();
    missing.remove(&small(2));
    for name in [
        "cells_setup_failure",
        "revert_body",
        "nested_protected",
        "local_around_remote",
        "store_body",
    ] {
        let row = selected(name);
        let run = rows(&row["runs"]).last().unwrap();
        let steps = rows(&run["steps"]);
        assert!(steps.len() <= 9);
        let mut context = context(row);
        context.current_contract = small(1);
        context.reserved_gas = number(&row["reserved"]);
        let executor = Executor {
            context: &context,
            order: &order,
            overrides: &overrides,
            contracts: &sources,
        };
        // Each prefix is carried without reifying/refreezing between advances.
        // Consuming only at its end also checks the complete intermediate native
        // setup/body recovery state, not just the final return value.
        for prefix in 1..=steps.len() {
            let (initial, limits) = start(&executor, row, &run["gas"], chain(row));
            let mut borrowed = initial.clone();
            let mut borrowed_limits = limits;
            let (mut owned, mut owned_limits) =
                remote::OwnedState::from_state(initial, limits).unwrap();
            let mut checkpoint = Checkpoint::new(small(1), owned_limits);
            for (index, id) in steps.iter().take(prefix).enumerate() {
                let expected = &REMOTE["results"][id.as_u64().unwrap() as usize];
                let before = format!("{owned:?}");
                if name == "store_body" && prefix == steps.len() {
                    let without_store = Executor {
                        contracts: &missing,
                        ..executor
                    };
                    match without_store.advance_owned_remote_program(
                        &owned,
                        owned_limits,
                        &mut checkpoint,
                    ) {
                        Err(Error::NeedContract(key)) => {
                            assert_eq!(key, small(2));
                            assert_eq!(format!("{owned:?}"), before);
                            missing_retries += 1;
                        }
                        Ok(_) => {}
                        other => panic!("unexpected missing-store attempt: {other:?}"),
                    }
                }
                let old = executor
                    .advance_remote_program(&borrowed, borrowed_limits)
                    .unwrap();
                let out = executor
                    .advance_owned_remote_program(&owned, owned_limits, &mut checkpoint)
                    .unwrap();
                assert_eq!(format!("{owned:?}"), before, "{name} step {index}");
                advanced += 1;
                match (old, out) {
                    (
                        remote::Outcome::Continue {
                            state: next_old,
                            remaining_limits: old_limits,
                        },
                        remote::OwnedOutcome::Continue {
                            state: next,
                            remaining_limits,
                        },
                    ) => {
                        assert!(remaining_limits.max_nodes <= owned_limits.max_nodes);
                        assert!(remaining_limits.max_bytes <= owned_limits.max_bytes);
                        if name != "local_around_remote" {
                            // These four native programs have no Local frames: the
                            // owning seam must preserve the exact old allowance,
                            // including work spent during failed protected setup.
                            assert_eq!(remaining_limits.max_nodes, old_limits.max_nodes);
                            assert_eq!(remaining_limits.max_bytes, old_limits.max_bytes);
                            assert_eq!(remaining_limits.max_depth, old_limits.max_depth);
                        }
                        borrowed = next_old;
                        borrowed_limits = old_limits;
                        owned = next;
                        owned_limits = remaining_limits;
                        if index + 1 == prefix {
                            let (actual, after_move) = owned.into_state(owned_limits).unwrap();
                            assert_eq!(after_move.max_nodes, owned_limits.max_nodes);
                            assert_eq!(after_move.max_bytes, owned_limits.max_bytes);
                            assert_eq!(
                                format!("{actual:?}"),
                                format!("{borrowed:?}"),
                                "{name} prefix {prefix}"
                            );
                            assert!(
                                check(
                                    remote::Outcome::Continue {
                                        state: actual,
                                        remaining_limits: after_move
                                    },
                                    expected
                                )
                                .is_some()
                            );
                            checked += 1;
                            break;
                        }
                    }
                    (old, remote::OwnedOutcome::Terminal(out)) => {
                        assert_eq!(index + 1, steps.len());
                        assert_eq!(index + 1, prefix);
                        assert!(check(old, expected).is_none());
                        assert!(check(out, expected).is_none());
                        checked += 1;
                        break;
                    }
                    other => panic!("{name} prefix {prefix} step {index}: {other:?}"),
                }
            }
        }
    }
    assert_eq!(checked, 29);
    assert_eq!(advanced, 106);
    assert_eq!(missing_retries, 1);
}

#[test]
fn owned_hd_push_matches_borrowed_dispatch_and_protected_unwind() {
    use ae_vm_fate::machine::resources::{Allowance, Checkpoint, Phase, Site};

    let order = otp_order::profile(&REMOTE["profile"]);
    let overrides = Overrides::default();
    let sources = sources();
    let lima = rows(&REMOTE["cases"])
        .iter()
        .find(|r| r["name"] == "store_body" && r["protocol"] == 4)
        .unwrap();
    let list = Value::List(vec![
        Value::Tuple(vec![
            Value::String(vec![4; 65]),
            Value::Void
        ]);
        4
    ]);
    let head = Value::String(vec![7; 61]);
    for (row, protected) in [(lima, false), (selected("store_body"), true)] {
        let mut context = context(row);
        context.current_contract = small(1);
        let executor = Executor {
            context: &context,
            order: &order,
            overrides: &overrides,
            contracts: &sources,
        };
        let run = rows(&row["runs"]).last().unwrap();
        let (mut entry, limits) = start(&executor, row, &run["gas"], chain(row));
        if protected {
            // Use the real CALL_PGR snapshot and return frames from the fixture.
            for _ in 0..2 {
                let remote::Outcome::Continue { state, .. } =
                    executor.advance_remote_program(&entry, limits).unwrap()
                else {
                    panic!()
                };
                entry = state;
            }
            assert_eq!(entry.session.current_contract, small(2));
            assert!(!entry.session.snapshots.is_empty());
        }
        // PUSH is important here. Entering through from_state at HD would
        // bypass the signed continuation's lookahead and top sharing.
        let loaded = entry
            .session
            .code_cache
            .get_mut(&entry.session.current_contract)
            .unwrap();
        let Value::String(id) = &entry.program.cursor.function else {
            panic!()
        };
        let function = Arc::make_mut(&mut loaded.code)
            .functions
            .get_mut(id)
            .unwrap();
        let arg = |n: u8| Operand::Argument(Value::Integer(n.into()));
        function.blocks.insert(
            0,
            vec![
                Instruction {
                    opcode: Opcode::Push,
                    operands: vec![arg(2)],
                },
                Instruction {
                    opcode: Opcode::Hd,
                    operands: vec![Operand::Stack, arg(1)],
                },
                Instruction {
                    opcode: Opcode::Return,
                    operands: vec![],
                },
            ],
        );
        let register = |n: u8| Register::Argument(Value::Integer(n.into()));
        entry
            .program
            .machine
            .memory
            .insert(register(2), list.clone());
        let protocol = entry.program.machine.meter.protocol;
        // If PUSH exhausts gas before HD, the abort must expose the same
        // stack the borrowed dispatcher sees. Also cover the protected
        // handler unwinding from the entry state before PUSH.
        for gas in [0, Opcode::Push.gas_at_protocol(protocol)] {
            let mut initial = entry.clone();
            initial.program.machine.meter.gas = gas.into();
            let expected = executor.advance_remote_program(&initial, limits).unwrap();
            let (owned, allowance) = remote::OwnedState::from_state(initial, limits).unwrap();
            let mut checkpoint = owned.checkpoint(allowance);
            let actual = match executor
                .advance_owned_remote_program(&owned, allowance, &mut checkpoint)
                .unwrap()
            {
                remote::OwnedOutcome::Continue {
                    state,
                    remaining_limits,
                } => {
                    let (state, remaining_limits) = state.into_state(remaining_limits).unwrap();
                    remote::Outcome::Continue {
                        state,
                        remaining_limits,
                    }
                }
                remote::OwnedOutcome::Terminal(result) => result,
            };
            assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
            if !protected && gas != 0 {
                let remote::Outcome::Abort {
                    state,
                    reason: Reason::OutOfGas,
                    ..
                } = actual
                else {
                    panic!()
                };
                assert_eq!(state.program.machine.accumulator.top, list);
            }
        }
        let hd = Opcode::Hd.gas_at_protocol(protocol);
        let mut hit_top = false;
        let mut hit_unwind = false;
        for input in [
            None,
            Some(Value::Boolean(false)),
            Some(Value::List(vec![])),
            Some(Value::List(vec![head.clone()])),
        ] {
            // Include out-of-gas both before HD and when allocating its cell.
            for gas in [0, hd, hd + 1, hd + 100] {
                let mut initial = entry.clone();
                let machine = &mut initial.program.machine;
                machine.meter.gas = (Opcode::Push.gas_at_protocol(protocol) + 1 + gas).into();
                if let Some(value) = &input {
                    machine.memory.insert(register(1), value.clone());
                }
                let remote::Outcome::Continue { state: plain, .. } =
                    executor.advance_remote_program(&initial, limits).unwrap()
                else {
                    panic!()
                };
                let (owned, allowance) = remote::OwnedState::from_state(initial, limits).unwrap();
                let mut checkpoint = owned.checkpoint(allowance);
                let remote::OwnedOutcome::Continue { state: held, .. } = executor
                    .advance_owned_remote_program(&owned, allowance, &mut checkpoint)
                    .unwrap()
                else {
                    panic!()
                };
                assert_eq!(plain.program.machine.meter.gas, gas.into());
                let before = format!("{held:?}");
                // Retry the same entry under the full allowance after all cuts.
                let caps = std::iter::once(Limits {
                    max_depth: 1,
                    ..limits
                })
                .chain((0..=64).step_by(4).map(|max_nodes| Limits {
                    max_nodes,
                    ..limits
                }))
                .chain((0..=1000).step_by(22).map(|max_bytes| Limits {
                    max_bytes,
                    ..limits
                }))
                .chain([limits]);
                for cap in caps {
                    let mut a = Checkpoint::new(small(1), cap);
                    let mut b = a;
                    let expected =
                        executor.advance_remote_program_with_checkpoint(&plain, cap, &mut a);
                    let actual = executor
                        .advance_owned_remote_program(&held, cap, &mut b)
                        .map(|out| match out {
                            remote::OwnedOutcome::Continue {
                                state,
                                remaining_limits,
                            } => {
                                let (state, remaining_limits) =
                                    state.into_state(remaining_limits).unwrap();
                                remote::Outcome::Continue {
                                    state,
                                    remaining_limits,
                                }
                            }
                            remote::OwnedOutcome::Terminal(outcome) => outcome,
                        });
                    hit_top |= a.phase == Phase::Accumulator(0) && a.value_walk.is_some();
                    hit_unwind |= a.site == Site::ProtectedUnwind;
                    // Reifying a terminal owned frame vector publishes one
                    // final cursor checkpoint after instruction dispatch.
                    if let Ok(remote::Outcome::Abort {
                        state,
                        remaining_limits,
                        ..
                    }) = &expected
                    {
                        a = Checkpoint::at_cursor(
                            state.session.current_contract,
                            &state.program.cursor,
                            *remaining_limits,
                        );
                        a.phase(Phase::Cursor, *remaining_limits);
                    }
                    assert_eq!(a, b);
                    assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
                    if Allowance::from(cap) == Allowance::from(limits) {
                        let valid = matches!(&input,Some(Value::List(xs)) if !xs.is_empty());
                        match actual.unwrap() {
                            remote::Outcome::Continue { state, .. } if valid && gas > hd => {
                                let machine = state.program.machine;
                                assert_eq!(machine.meter.gas, (gas - hd - 1).into());
                                assert_eq!(machine.accumulator.top, head);
                                assert_eq!(machine.accumulator.rest[0], list);
                            }
                            remote::Outcome::Continue { state, .. } if protected => {
                                assert_eq!(state.session.current_contract, small(1));
                                assert!(state.session.snapshots.is_empty());
                            }
                            remote::Outcome::Abort { state, reason, .. } if !protected => {
                                let acc = state.program.machine.accumulator;
                                if valid && gas == hd {
                                    assert_eq!(acc.top, head);
                                    assert_eq!(acc.rest[0], list);
                                } else {
                                    assert_eq!(acc.top, list);
                                }
                                if gas < hd || valid {
                                    assert_eq!(reason, Reason::OutOfGas);
                                }
                            }
                            other => panic!("unexpected HD result: {other:?}"),
                        }
                    }
                }
                assert_eq!(format!("{held:?}"), before);
                let (entry, left) = held.into_state(limits).unwrap();
                assert_eq!(format!("{entry:?}"), format!("{plain:?}"));
                assert_eq!(Allowance::from(left), Allowance::from(limits));
            }
        }
        assert!(hit_top && hit_unwind);
    }
}
