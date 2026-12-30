use super::*;
use remote_tests::small;

static HOSTS: LazyLock<J> =
    LazyLock::new(|| super::load_fate_fixture("erlang_fate_oracle_writes.json"));
fn unpack(row: &J) -> J {
    let mut row = row.clone();
    for field in rows(&HOSTS["input_fields"]) {
        let field = string(field);
        let index = row[field].as_u64().unwrap() as usize;
        row[field] = HOSTS["inputs"][index].clone();
    }
    row
}
#[test]
fn oracle_writes_delegations_and_rollback_match_original_instruction_and_whole_engine() {
    assert_eq!(HOSTS["base"], FIXTURE["base"]);
    let order = otp_order::profile(&HOSTS["profile"]);
    let overrides = Overrides::default();
    let sources = remote_tests::sources();
    for packed in rows(&HOSTS["cases"]) {
        let row = unpack(packed);
        let mut context = context(&row);
        context.current_contract = small(1);
        context.reserved_gas = 18.into();
        let executor = Executor {
            context: &context,
            order: &order,
            overrides: &overrides,
            contracts: &sources,
        };
        let host = context_tests::chain_base(&row);
        for run in rows(&row["runs"]) {
            let (mut state, mut limits) =
                context_tests::start_with_host(&executor, &row, &run["gas"], host.clone());
            for (index, step) in rows(&run["steps"]).iter().enumerate() {
                let expected = &HOSTS["results"][step.as_u64().unwrap() as usize];
                let label = format!(
                    "case {} {} protocol {} vm {} gas {} step {}",
                    row["case_id"], row["name"], row["protocol"], row["vm"], run["gas"], index
                );
                let out = executor
                    .advance_remote_program(&state, limits)
                    .unwrap_or_else(|e| panic!("{label}: {e:?}"));
                if let remote::Outcome::Exception(Exception::Host { operation, detail }) = &out {
                    assert_eq!(*operation, "get_account", "{label}");
                    assert_eq!(detail, "account_not_found", "{label}");
                    assert_eq!(expected["reason"], "aeprimop_state", "{label}");
                }
                let checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    remote_tests::check(out, expected)
                }))
                .unwrap_or_else(|e| {
                    eprintln!("{label}");
                    std::panic::resume_unwind(e)
                });
                if let Some((next, budget)) = checked {
                    state = next;
                    limits = budget;
                } else {
                    assert_eq!(index + 1, rows(&run["steps"]).len());
                    break;
                }
            }
        }
    }
}

use ae_execution::fate_chain::remote::State as Chain;
use ae_state::{accounts::Accounts, contracts::Contracts, oracles::Oracles};
use ae_trie::{NodeReader, NodeWriter};
use ae_vm_fate::machine::program::remote::{
    self, Host, HostFailure,
    oracle_write::{Request, Ttl},
};
use std::{cell::Cell, rc::Rc};

fn selected(id: u64) -> J {
    unpack(
        rows(&HOSTS["cases"])
            .iter()
            .find(|r| r["case_id"] == id && r["protocol"] == 6 && r["vm"] == 8)
            .unwrap(),
    )
}
fn terminal(row: &J) -> &J {
    let run = rows(&row["runs"])
        .iter()
        .find(|r| r["gas"] == "200000")
        .unwrap();
    &HOSTS["results"][run["terminal"].as_u64().unwrap() as usize]
}
#[derive(Clone, Debug, Default)]
pub(super) struct Faults {
    pub writes_left: Rc<Cell<Option<usize>>>,
    pub reads_left: Rc<Cell<Option<usize>>>,
    pub fail_reads: Rc<Cell<bool>>,
}
#[derive(Clone, Debug)]
pub(super) struct FaultStore {
    inner: MemoryStore,
    faults: Faults,
}
impl NodeReader for FaultStore {
    fn node(&self, hash: &ae_types::Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        if self.faults.fail_reads.get() {
            return Err(ae_trie::Error::Backend("injected oracle read".into()));
        }
        if let Some(left) = self.faults.reads_left.get() {
            if left == 0 {
                return Err(ae_trie::Error::Backend("injected read budget".into()));
            }
            self.faults.reads_left.set(Some(left - 1));
        }
        self.inner.node(hash)
    }
}
impl NodeWriter for FaultStore {
    fn put_node(&mut self, hash: ae_types::Hash256, bytes: Vec<u8>) -> Result<(), ae_trie::Error> {
        if let Some(left) = self.faults.writes_left.get() {
            if left == 0 {
                return Err(ae_trie::Error::Backend("injected oracle write".into()));
            }
            self.faults.writes_left.set(Some(left - 1));
        }
        self.inner.put_node(hash, bytes)
    }
}
pub(super) fn fault_host(host: Chain, faults: &Faults) -> Chain<FaultStore, FaultStore> {
    assert!(host.onchain.is_none() && host.oracle_base.is_none() && host.name_base.is_none());
    let wrap = |inner: &MemoryStore| FaultStore {
        inner: inner.clone(),
        faults: faults.clone(),
    };
    Chain {
        name_claim_bid_timeout: host.name_claim_bid_timeout.clone(),
        contract_cache: host.contract_cache.clone(),
        auth_tx: host.auth_tx.clone(),

        accounts: Accounts::from_root(
            host.accounts.root_hash(),
            wrap(host.accounts.tree().store()),
        )
        .unwrap(),
        contracts: Contracts::from_root(
            host.contracts.root_hash(),
            wrap(host.contracts.tree().store()),
        )
        .unwrap(),
        oracles: Oracles::from_roots(
            host.oracles.root_hash(),
            host.oracles.cache_root_hash(),
            wrap(host.oracles.tree().store()),
            wrap(host.oracles.cache().store()),
        )
        .unwrap(),
        height: host.height,
        authentication: host.authentication,
        events: host.events,
        oracle_reads: host.oracle_reads,
        oracle_base: None,
        name_base: None,
        name_cache: host.name_cache,
        names: ae_state::names::Names::from_roots(
            host.names.root_hash(),
            host.names.cache_root_hash(),
            wrap(host.names.tree().store()),
            wrap(host.names.cache().store()),
        )
        .unwrap(),
        onchain: None,
        environment: host.environment,
        history: host.history,
    }
}
fn request(id: u64) -> Request {
    use ae_vm_fate::{encoding, types::Type};
    let key = small(1).to_vec();
    let ttl = Ttl {
        relative: true,
        value: 10.into(),
    };
    let question_type = Value::TypeRep(Type::Integer);
    let response_type = Value::TypeRep(Type::String);
    match id {
        0 => Request::Register {
            key,
            ttl,
            fee: 7.into(),
            query_format: encoding::encode(&question_type, Limits::default()).unwrap(),
            response_format: encoding::encode(&response_type, Limits::default()).unwrap(),
        },
        29 => Request::Query {
            key,
            sender: small(1),
            content: Value::Integer(42.into()),
            fee: 7.into(),
            query_ttl: ttl,
            response_ttl: 5.into(),
            question_type,
            response_type,
        },
        58 => Request::Respond {
            key,
            query: small(7).to_vec(),
            content: Value::String(b"answer".to_vec()),
            question_type,
            response_type,
        },
        87 => Request::Extend { key, ttl },
        _ => unreachable!(),
    }
}
#[test]
fn failed_oracle_writes_leave_accounts_objects_expiry_cache_and_events_retryable() {
    for id in [0, 29, 58, 87] {
        let row = selected(id);
        let base = context_tests::chain_base(&row);
        let request = request(id);
        let faults = Faults::default();
        let mut failures = 0;
        let mut succeeded = false;
        // Move the failure through every persistent node write, including
        // account debits/rewards, query objects and final expiry publication.
        for allowed in 0..256 {
            faults.writes_left.set(None);
            let mut host = fault_host(base.clone(), &faults);
            faults.writes_left.set(Some(allowed));
            let before = format!("{host:?}");
            match host.oracle_write(&request, 6, Limits::default()) {
                Err(HostFailure::Backend(_)) => {
                    failures += 1;
                    faults.writes_left.set(Some(allowed));
                    assert_eq!(format!("{host:?}"), before, "case {id}, write {allowed}");
                    faults.writes_left.set(None);
                    host.oracle_write(&request, 6, Limits::default()).unwrap();
                    remote_tests::assert_chain(&host, &terminal(&row)["state"]["chain"]);
                }
                Ok(_) => {
                    succeeded = true;
                    break;
                }
                other => panic!("case {id}, write {allowed}: {other:?}"),
            }
        }
        assert!(succeeded && failures > 1, "case {id}: {failures} failures");
    }
}
#[test]
fn oracle_overlay_limits_and_delegation_read_failures_are_operational() {
    for id in [0, 29, 58, 87] {
        let row = selected(id);
        let mut host = context_tests::chain_base(&row);
        let before = format!("{host:?}");
        for limits in [
            Limits {
                max_bytes: 1,
                ..Limits::default()
            },
            Limits {
                max_nodes: 0,
                ..Limits::default()
            },
        ] {
            assert!(
                matches!(
                    host.oracle_write(&request(id), 6, limits),
                    Err(HostFailure::ResourceLimit)
                ),
                "case {id}"
            );
            assert_eq!(format!("{host:?}"), before);
        }
        host.oracle_write(&request(id), 6, Limits::default())
            .unwrap();
        remote_tests::assert_chain(&host, &terminal(&row)["state"]["chain"]);
        let before = format!("{host:?}");
        assert!(matches!(
            host.oracle_write(
                &Request::Extend {
                    key: small(1).to_vec(),
                    ttl: Ttl {
                        relative: true,
                        value: 1.into()
                    }
                },
                6,
                Limits {
                    max_bytes: 1,
                    ..Limits::default()
                }
            ),
            Err(HostFailure::ResourceLimit)
        ));
        assert_eq!(format!("{host:?}"), before);
    }
    let faults = Faults::default();
    let mut host = fault_host(context_tests::chain_base(&selected(0)), &faults);
    faults.fail_reads.set(true);
    let before = format!("{host:?}");
    assert!(matches!(
        host.verify_delegation(&small(1), b"message", &[0; 64], VmVersion::Three),
        Err(HostFailure::Backend(_))
    ));
    assert_eq!(format!("{host:?}"), before);
    faults.fail_reads.set(false);
    assert!(
        !host
            .verify_delegation(&small(1), b"message", &[0; 64], VmVersion::Three)
            .unwrap()
    );
}
#[test]
fn protected_oracle_write_storage_failures_escape_catch_and_retry_to_original_result() {
    let order = otp_order::profile(&HOSTS["profile"]);
    let overrides = Overrides::default();
    let sources = remote_tests::sources();
    for id in 202..=209 {
        let row = selected(id);
        let mut context = context(&row);
        context.current_contract = small(1);
        context.reserved_gas = 18.into();
        let executor = Executor {
            context: &context,
            order: &order,
            overrides: &overrides,
            contracts: &sources,
        };
        let faults = Faults::default();
        let host = fault_host(context_tests::chain_base(&row), &faults);
        let (mut state, mut limits) =
            remote_tests::start(&executor, &row, &J::String("200000".into()), host);
        while state.session.current_contract == small(1) {
            let remote::Outcome::Continue {
                state: next,
                remaining_limits,
            } = executor.advance_remote_program(&state, limits).unwrap()
            else {
                panic!()
            };
            state = next;
            limits = remaining_limits;
        }
        assert!(!state.session.snapshots.is_empty());
        faults.writes_left.set(Some(0));
        let before = format!("{state:?}");
        assert!(
            matches!(
                executor.advance_remote_program(&state, limits),
                Err(Error::Backend(_))
            ),
            "case {id}"
        );
        assert_eq!(format!("{state:?}"), before);
        faults.writes_left.set(None);
        assert!(
            remote_tests::check(
                executor.run_remote_program(&state, limits, 100).unwrap(),
                terminal(&row)
            )
            .is_none()
        );
    }
}

#[test]
fn sponsored_oracle_query_debits_by_vm_and_always_refunds_the_contract() {
    use ae_execution::{Event, Origin, aevm_chain, fate_chain::TransferEvent, oracles};
    use ae_protocol::Protocol;
    use ae_state::{
        Trees,
        accounts::Account,
        oracles::{Oracle, Query},
    };
    use ae_types::{AccountPublicKey, Id, IdTag};
    use ae_vm_aevm::{
        execution::Budget,
        heap::Value as AevmValue,
        opcode::Version,
        primops::{OracleTtl, OracleWrite},
        word::Word,
    };
    use ae_vm_fate::types::Type;

    // Start at the host boundary after the payer and GA wrappers. The
    // authenticated caller is distinct from the contract issuing the query.
    let contract = AccountPublicKey(small(1));
    let oracle = small(2);
    let sponsor = AccountPublicKey(small(3));
    let caller = AccountPublicKey(small(9));
    let expected = Query::new(
        Id::new(IdTag::Oracle, oracle),
        contract,
        8.into(),
        b"question".to_vec(),
        7.into(),
        310.into(),
        5.into(),
    )
    .unwrap();
    for available in [6u64, 7] {
        // Original case 165 has the payer ID, but no funded account for it.
        let mut fate = context_tests::chain_base(&selected(165));
        assert_eq!(fate.height, 300);
        assert_eq!(fate.authentication.payer, Some(sponsor));
        fate.authentication.ga_authenticated.insert(caller);
        fate.authentication
            .ga_nonces
            .insert(caller, small(42).to_vec());
        fate.accounts
            .enter(&Account::new(sponsor, available.into()))
            .unwrap();
        // ABI 0 gives both VMs the same string payload and query identifier.
        fate.oracles
            .enter_oracle(&Oracle {
                public_key: oracle,
                query_format: vec![],
                response_format: vec![],
                query_fee: 7.into(),
                expires_by: 350.into(),
                abi_version: 0.into(),
            })
            .unwrap();
        let publish = |host: &Chain| {
            host.final_trees(&Default::default(), &Default::default(), Limits::default())
                .unwrap()
                .0
        };
        let initial = publish(&fate);
        let mut context = ae_execution::Context::transaction(fate.height, Protocol::Ceres);
        context.origin = Origin::Contract;
        context.payer = fate.authentication.payer;
        context.ga_authenticated = fate.authentication.ga_authenticated.clone();
        context.ga_nonces = fate.authentication.ga_nonces.clone();
        let chain = aevm_chain::State {
            account: contract,
            context: context.into(),
            trees: initial.clone(),
            onchain: None,
            vm_version: Version::Sophia4,
            network_id: fate.environment.network_id.clone().into(),
            event_context: Default::default(),
            events: Default::default(),
        };
        let mut budget = Budget::new(Default::default());
        let host = aevm_chain::Host::default();
        let (tx, _) = host
            .prepare_oracle_write(
                OracleWrite::Query {
                    oracle: Word(oracle),
                    value: &AevmValue::String(expected.query.clone()),
                    fee: &7.into(),
                    query_ttl: &OracleTtl {
                        absolute: false,
                        value: 10u64.into(),
                    },
                    response_ttl: &OracleTtl {
                        absolute: false,
                        value: 5u64.into(),
                    },
                },
                &chain,
                &mut budget,
            )
            .unwrap()
            .unwrap();
        let (_, aevm) = host
            .apply_oracle_write(&tx, None, &chain, &mut budget)
            .unwrap()
            .unwrap();
        assert_eq!(aevm.events.len(), 1);
        assert_eq!(
            aevm.events[0].event,
            Event::FeeDebit {
                account: contract,
                amount: 7.into()
            }
        );

        let check = |mut trees: Trees, contract_balance: u64, sponsor_balance: u64| {
            let account = |trees: &Trees, key| trees.accounts.lookup(key).unwrap().unwrap();
            assert_eq!(
                account(&trees, contract).balance(),
                &contract_balance.into()
            );
            assert_eq!(account(&trees, contract).nonce(), &8.into());
            assert_eq!(
                account(&trees, sponsor),
                Account::new(sponsor, sponsor_balance.into())
            );
            assert!(
                oracles::prune(&mut trees.accounts, &mut trees.oracles, 310)
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                trees.oracles.query(oracle, expected.id).unwrap().as_ref(),
                Some(&expected)
            );
            assert_eq!(
                oracles::prune(&mut trees.accounts, &mut trees.oracles, 311).unwrap(),
                [Event::OracleRefund {
                    account: contract,
                    amount: 7.into()
                }]
            );
            assert_eq!(
                account(&trees, contract).balance(),
                &(contract_balance + 7).into()
            );
            assert_eq!(account(&trees, contract).nonce(), &8.into());
            assert_eq!(
                account(&trees, sponsor),
                Account::new(sponsor, sponsor_balance.into())
            );
            assert_eq!(trees.oracles.root_hash(), initial.oracles.root_hash());
            assert_eq!(
                trees.oracles.cache_root_hash(),
                initial.oracles.cache_root_hash()
            );
            assert!(
                oracles::prune(&mut trees.accounts, &mut trees.oracles, 312)
                    .unwrap()
                    .is_empty()
            );
        };
        check(aevm.trees.clone(), 93, available);

        let result = fate.oracle_write(
            &Request::Query {
                key: oracle.to_vec(),
                sender: contract.0,
                content: Value::String(expected.query.clone()),
                fee: 7.into(),
                query_ttl: Ttl {
                    relative: true,
                    value: 10.into(),
                },
                response_ttl: 5.into(),
                question_type: Value::TypeRep(Type::String),
                response_type: Value::TypeRep(Type::String),
            },
            6,
            Limits::default(),
        );
        if available < 7 {
            assert!(matches!(
                result,
                Err(HostFailure::Primop {
                    operation: "oracle_query",
                    reason: "insufficient_funds",
                })
            ));
            assert!(fate.events.is_empty());
            let after = publish(&fate);
            assert_eq!(after.roots(), initial.roots());
            assert_eq!(
                after.oracles.cache_root_hash(),
                initial.oracles.cache_root_hash()
            );
        } else {
            result.unwrap();
            assert_eq!(
                fate.events,
                [
                    TransferEvent::OracleCall {
                        info: "Oracle.query",
                        transaction: tx
                    },
                    TransferEvent::OracleDelta {
                        info: "Chain.fee",
                        account: sponsor,
                        debit: true,
                        amount: 7.into()
                    },
                ]
            );
            let after = publish(&fate);
            assert_eq!(after.oracles.root_hash(), aevm.trees.oracles.root_hash());
            assert_eq!(
                after.oracles.cache_root_hash(),
                aevm.trees.oracles.cache_root_hash()
            );
            check(after, 100, 0);
        }
    }
}

fn assert_oracle_projection<S: NodeWriter + Clone, C: NodeWriter + Clone>(host: &Chain<S, C>) {
    let mut rebuilt = host.oracle_base.as_ref().unwrap().clone();
    for o in host.oracle_reads.oracles.values() {
        rebuilt.enter_oracle(o).unwrap();
    }
    for query in host.oracle_reads.queries.values() {
        rebuilt.enter_query(query).unwrap();
    }
    assert_eq!(rebuilt.root_hash(), host.oracles.root_hash());
    assert_eq!(rebuilt.cache_root_hash(), host.oracles.cache_root_hash());
}
fn read_oracle_fee(host: &mut Chain) {
    use ae_vm_fate::machine::program::remote::hosts::{OracleOperation, OracleRead};
    let fee = host
        .oracle_read(
            OracleRead {
                operation: OracleOperation::Fee,
                oracle: &small(1),
                query: None,
                question_type: None,
                response_type: None,
            },
            Limits::default(),
        )
        .unwrap();
    assert_eq!(fee, Value::Integer(7.into()));
}
#[test]
fn cached_and_cold_queries_normalize_legacy_oracles_and_replace_deadlines() {
    let row = selected(29);
    let mut results = Vec::new();
    for legacy in [false, true] {
        for cached in [false, true] {
            let mut input = row.clone();
            if legacy {
                // Legacy RLP also accepts a length-prefixed ABI byte (0x81, 0x03).
                assert_eq!(input["oracles"][0]["encoded"], "c914010777078203e803");
                input["oracles"][0]["encoded"] = J::String("ca14010777078203e88103".into());
            }
            let mut host = context_tests::chain_base(&input);
            assert!(host.oracle_reads.oracles.is_empty());
            if cached {
                read_oracle_fee(&mut host);
            }
            let before = host.accounts.clone();
            host.oracle_write(&request(29), 6, Limits::default())
                .unwrap();
            assert_oracle_projection(&host);
            remote_tests::assert_chain(&host, &terminal(&row)["state"]["chain"]);
            let query = host.oracle_reads.queries.values().next().unwrap().clone();
            assert_eq!(query.expires_by, 310.into());
            // Reuse the sender nonce while retaining the query in the overlay.
            let mut duplicate = host.clone();
            duplicate.accounts = before;
            let saved = format!("{duplicate:?}");
            let err = duplicate
                .oracle_write(&request(29), 6, Limits::default())
                .unwrap_err();
            assert!(matches!(
                err,
                HostFailure::Primop {
                    reason: "oracle_query_already_present",
                    ..
                }
            ));
            assert_eq!(saved, format!("{duplicate:?}"));
            let mut reply = request(58);
            let Request::Respond { query: id, .. } = &mut reply else {
                unreachable!()
            };
            *id = query.id.to_vec();
            host.oracle_write(&reply, 6, Limits::default()).unwrap();
            assert_oracle_projection(&host);
            assert_eq!(
                host.oracle_reads.queries[&(small(1), query.id)].expires_by,
                305.into()
            );
            for _ in 0..2 {
                host.oracle_write(&request(87), 6, Limits::default())
                    .unwrap();
                assert_oracle_projection(&host);
                read_oracle_fee(&mut host);
                host.oracle_write(&request(29), 6, Limits::default())
                    .unwrap();
                assert_oracle_projection(&host);
            }
            assert_eq!(host.oracle_reads.oracles[&small(1)].expires_by, 1020.into());
            assert_eq!(host.oracle_reads.queries.len(), 3);
            results.push((
                host.accounts.root_hash(),
                host.oracles.root_hash(),
                host.oracles.cache_root_hash(),
                host.events,
            ));
        }
    }
    assert!(results.iter().all(|rebuilt| rebuilt == &results[0]));
}
#[test]
fn subsequent_query_retries_every_write_without_replaying_the_entire_cache() {
    let row = selected(29);
    let mut host = context_tests::chain_base(&row);
    read_oracle_fee(&mut host);
    let faults = Faults::default();
    let mut first = fault_host(host, &faults);
    first
        .oracle_write(&request(29), 6, Limits::default())
        .unwrap();
    assert_oracle_projection(&first);
    let mut target = first.clone();
    target
        .oracle_write(&request(29), 6, Limits::default())
        .unwrap();
    assert_oracle_projection(&target);
    let mut success = false;
    for allowed in 0..256 {
        let mut attempt = first.clone();
        faults.writes_left.set(Some(allowed));
        let start = format!("{attempt:?}");
        let res = attempt.oracle_write(&request(29), 6, Limits::default());
        match res {
            Err(HostFailure::Backend(_)) => {
                faults.writes_left.set(Some(allowed));
                assert_eq!(start, format!("{attempt:?}"));
                faults.writes_left.set(None);
                attempt
                    .oracle_write(&request(29), 6, Limits::default())
                    .unwrap();
            }
            Ok(_) => {
                faults.writes_left.set(None);
                assert!(allowed > 1);
                // Replaying the previous projection first takes 21 writes.
                assert!(
                    allowed < 21,
                    "unexpected extra projection ({allowed} writes)"
                );
                success = true;
            }
            other => panic!("{other:?}"),
        }
        assert_oracle_projection(&attempt);
        assert_eq!(attempt.accounts.root_hash(), target.accounts.root_hash());
        assert_eq!(attempt.oracles.root_hash(), target.oracles.root_hash());
        assert_eq!(
            attempt.oracles.cache_root_hash(),
            target.oracles.cache_root_hash()
        );
        assert_eq!(attempt.events, target.events);
        if success {
            break;
        }
    }
    assert!(success);
}

#[test]
fn cached_queries_refresh_after_legacy_reads_and_in_place_cache_edits() {
    let mut input = selected(29);
    let mut legacy = input["oracles"][0].clone();
    legacy["key"] = J::String(hex::encode(small(2)));
    legacy["encoded"] = J::String("ca14010777078203e88103".into());
    input["oracles"].as_array_mut().unwrap().push(legacy);
    let mut host = context_tests::chain_base(&input);
    host.oracle_write(&request(29), 6, Limits::default())
        .unwrap();
    let snapshot = host.clone();
    let old = host.oracles.root_hash();
    let old_index = host.oracles.cache_root_hash();
    let other =
        ae_execution::fate_chain::oracle::lookup(&host.oracles, &mut host.oracle_reads, &small(2))
            .unwrap()
            .unwrap();
    assert_eq!(other.public_key, small(2));
    assert_eq!(host.oracles.root_hash(), old);
    assert_eq!(host.oracles.cache_root_hash(), old_index);
    host.oracle_write(&request(29), 6, Limits::default())
        .unwrap();
    assert_oracle_projection(&host);
    assert!(!snapshot.oracle_reads.oracles.contains_key(&small(2)));
    let mut untouched = snapshot;
    untouched
        .oracle_write(&request(29), 6, Limits::default())
        .unwrap();
    assert_oracle_projection(&untouched);
    assert_ne!(host.oracles.root_hash(), untouched.oracles.root_hash());
    assert_ne!(
        host.oracles.cache_root_hash(),
        untouched.oracles.cache_root_hash()
    );

    // The map sizes stay the same, but both the stored record and its
    // canonical deadline have changed.
    host.oracle_reads
        .queries
        .values_mut()
        .next()
        .unwrap()
        .expires_by = 312.into();
    let saved = format!("{host:?}");
    assert!(matches!(
        host.oracle_write(
            &request(29),
            6,
            Limits {
                max_nodes: 1,
                ..Limits::default()
            }
        ),
        Err(HostFailure::ResourceLimit)
    ));
    assert_eq!(saved, format!("{host:?}"));
    host.oracle_write(&request(29), 6, Limits::default())
        .unwrap();
    assert_oracle_projection(&host);
}

#[test]
fn cached_queries_check_both_expiry_indexes_when_restoring_snapshots() {
    use ae_state::oracles::Oracles;
    let mut host = context_tests::chain_base(&selected(29));
    host.oracle_write(&request(29), 6, Limits::default())
        .unwrap();
    for restore_base in [false, true] {
        let mut restored = host.clone();
        let tree = if restore_base {
            restored.oracle_base.as_mut().unwrap()
        } else {
            &mut restored.oracles
        };
        let mut changed = tree.clone();
        let mut extra = changed.oracle(small(1)).unwrap().unwrap();
        extra.expires_by = 2000.into();
        changed.enter_oracle(&extra).unwrap();
        assert_ne!(tree.cache_root_hash(), changed.cache_root_hash());
        *tree = Oracles::from_roots(
            tree.root_hash(),
            changed.cache_root_hash(),
            tree.tree().store().clone(),
            changed.cache().store().clone(),
        )
        .unwrap();
        // Publishing the restored snapshot directly must also detect the
        // changed index. Only pre-invocation deadlines survive a rebuild.
        let (published, _) = restored
            .final_trees(&Default::default(), &Default::default(), Limits::default())
            .unwrap();
        let mut expected = restored.oracle_base.clone().unwrap();
        for oracle in host.oracle_reads.oracles.values() {
            expected.enter_oracle(oracle).unwrap();
        }
        for query in host.oracle_reads.queries.values() {
            expected.enter_query(query).unwrap();
        }
        assert_eq!(published.oracles.root_hash(), expected.root_hash());
        assert_eq!(
            published.oracles.cache_root_hash(),
            expected.cache_root_hash()
        );
        restored
            .oracle_write(&request(29), 6, Limits::default())
            .unwrap();
        assert_oracle_projection(&restored);
    }
}

#[test]
fn published_oracles_reuse_clean_projections_and_retry_changed_records() {
    for id in [0, 29, 58, 87] {
        let faults = Faults::default();
        let mut host = fault_host(context_tests::chain_base(&selected(id)), &faults);
        let store = host.oracles.tree().store().clone();
        let calls = ae_state::calls::Calls::from_root(None, store.clone()).unwrap();
        let channels = ae_state::channels::Channels::from(ae_trie::Trie::new(store));
        for _ in 0..if id == 29 { 8 } else { 1 } {
            host.oracle_write(&request(id), 6, Limits::default())
                .unwrap();
            assert_oracle_projection(&host);
            faults.writes_left.set(Some(0));
            faults.reads_left.set(Some(0));
            assert!(matches!(
                host.final_trees(
                    &calls,
                    &channels,
                    Limits {
                        max_nodes: 0,
                        ..Limits::default()
                    }
                ),
                Err(HostFailure::ResourceLimit)
            ));
            let (published, left) = host
                .final_trees(&calls, &channels, Limits::default())
                .unwrap();
            faults.reads_left.set(None);
            faults.writes_left.set(None);
            assert_eq!(published.oracles.root_hash(), host.oracles.root_hash());
            assert_eq!(
                published.oracles.cache_root_hash(),
                host.oracles.cache_root_hash()
            );
            let mut dirty = host.clone();
            // Force a full projection of the same values for comparison.
            let records = &mut *dirty.oracle_reads;
            assert!(!records.oracles.is_empty());
            let (rebuilt, budget) = dirty
                .final_trees(&calls, &channels, Limits::default())
                .unwrap();
            assert_eq!(rebuilt.roots(), published.roots());
            assert_eq!(
                rebuilt.oracles.cache_root_hash(),
                published.oracles.cache_root_hash()
            );
            assert_eq!(left.max_nodes, budget.max_nodes);
            assert_eq!(left.max_bytes, budget.max_bytes);
        }
        // Record edits do not touch the working trie. A failed fallback
        // cannot publish a partially updated expiry index.
        let mut changed = host.clone();
        changed
            .oracle_reads
            .oracles
            .get_mut(&small(1))
            .unwrap()
            .expires_by = 2000.into();
        let before = format!("{changed:?}");
        faults.writes_left.set(Some(0));
        assert!(matches!(
            changed.final_trees(&calls, &channels, Limits::default()),
            Err(HostFailure::Backend(_))
        ));
        faults.writes_left.set(None);
        assert_eq!(before, format!("{changed:?}"));
        let (after, _) = changed
            .final_trees(&calls, &channels, Limits::default())
            .unwrap();
        assert_ne!(after.oracles.root_hash(), host.oracles.root_hash());
        assert_ne!(
            after.oracles.cache_root_hash(),
            host.oracles.cache_root_hash()
        );
        assert_eq!(
            after.oracles.oracle(small(1)).unwrap().unwrap().expires_by,
            2000.into()
        );
        assert_eq!(before, format!("{changed:?}"));
    }
}

#[test]
fn oracle_instructions_keep_query_records_distinct_until_publication() {
    use ae_vm_fate::encoding;
    use serde_json::json;
    let trace = super::load_fate_fixture("erlang_fate_oracle_publication.json");
    let order = otp_order::profile(&FIXTURE["profile"]);
    let overrides = Overrides::default();
    let sources = remote_tests::sources();
    let wire = |value: &Value| hex::encode(encoding::encode(value, Limits::default()).unwrap());
    for (protocol, vm) in [
        (4, 5),
        (5, 5),
        (5, 7),
        (6, 5),
        (6, 7),
        (6, 8),
        (7, 8),
        (8, 8),
    ] {
        let row = json!({"protocol":protocol,"vm":vm,"auth":false,"onchain":true,"height":300,
            "contracts":[],"initial":{"cells":"0","chain":{"accounts":trace["accounts"]}},"codes":[trace["code"]]});
        let mut context = context(&row);
        context.current_contract = small(1);
        let executor = Executor {
            context: &context,
            order: &order,
            overrides: &overrides,
            contracts: &sources,
        };
        let mut host = remote_tests::chain(&row);
        host.environment.gas_price = 7.into();
        host.environment.fee = 123.into();
        let (entry, initial_budget) = remote_tests::start(&executor, &row, &json!("200000"), host);
        let (mut state, mut limits) = (entry.clone(), initial_budget);
        let steps = rows(&trace[if protocol < 5 { "lima" } else { "iris_onward" }]);
        assert_eq!(steps.len(), 11);
        for (index, step) in steps.iter().enumerate() {
            let outcome = executor
                .advance_remote_program(&state, limits)
                .unwrap_or_else(|e| {
                    panic!(
                        "protocol {protocol} VM {vm} step {index} {:?}: {e:?}",
                        step["op"]
                    )
                });
            let (next, budget, status) = match outcome {
                remote::Outcome::Continue {
                    state,
                    remaining_limits,
                } => (state, remaining_limits, "next"),
                remote::Outcome::Returned {
                    state,
                    remaining_limits,
                } => (state, remaining_limits, "stop"),
                _ => panic!("unexpected result for protocol {protocol} VM {vm} step {index}"),
            };
            assert_eq!(step["status"], status);
            let m = &next.program.machine;
            assert_eq!(m.meter.gas, BigInt::from(step["gas"].as_u64().unwrap()));
            assert_eq!(
                m.meter.created_cells,
                BigInt::from(step["cells"].as_u64().unwrap())
            );
            assert_eq!(m.memory.keys().count(), rows(&step["vars"]).len());
            for pair in rows(&step["vars"]) {
                let var = Register::Variable(Value::Integer(pair[0].as_u64().unwrap().into()));
                assert_eq!(pair[1], wire(m.memory.get(&var).unwrap()));
            }
            if step["top"].is_null() {
                assert_eq!(m.accumulator.top, Value::Void)
            } else {
                assert_eq!(step["top"], wire(&m.accumulator.top))
            }
            let host = &next.session.host;
            assert_eq!(step["events"], host.events.len());
            let trees = host
                .final_trees(&Default::default(), &Default::default(), Limits::default())
                .unwrap()
                .0;
            assert_eq!(step["state"], hex::encode(trees.roots().hash().0));
            assert_eq!(
                step["expiry"],
                hex::encode(trees.oracles.cache_root_hash().unwrap().0)
            );
            state = next;
            limits = budget;
        }
        let remote::Outcome::Returned { state: whole, .. } = executor
            .run_remote_program(&entry, initial_budget, 20)
            .unwrap()
        else {
            panic!("whole program did not return")
        };
        assert_eq!(
            whole.program.machine.accumulator.top,
            state.program.machine.accumulator.top
        );
        assert_eq!(
            whole.program.machine.meter.gas,
            state.program.machine.meter.gas
        );
        assert_eq!(whole.session.host.events, state.session.host.events);
        // Run the same IS_ORACLE instruction in a new invocation. The query
        // now has a raw trie key and the oracle decoder sees its stored fields.
        let trees = state
            .session
            .host
            .final_trees(&Default::default(), &Default::default(), Limits::default())
            .unwrap()
            .0;
        let id = remote_tests::key(&trace["query_id"]);
        for case in rows(&trace["published"]) {
            let mut fresh = entry.clone();
            fresh.program.cursor.instruction = 5;
            let mut query = trees.oracles.query(small(1), id).unwrap().unwrap();
            query.query = bytes(&case["content"]);
            let host = &mut fresh.session.host;
            host.accounts = trees.accounts.clone();
            host.oracles = trees.oracles.clone();
            host.oracles.enter_query(&query).unwrap();
            match executor
                .advance_remote_program(&fresh, initial_budget)
                .unwrap()
            {
                remote::Outcome::Exception(Exception::Native(reason)) => {
                    assert_eq!(case["reason"], reason)
                }
                _ => panic!("expected native oracle decode failure"),
            }
        }
    }
}

#[test]
fn oracle_query_failure_restores_the_protected_callers_pending_records() {
    use ae_vm_fate::{diagnostic, encoding};
    use serde_json::json;

    let trace = super::load_fate_fixture("erlang_fate_oracle_call_rollback.json");
    let order = otp_order::profile(&FIXTURE["profile"]);
    let overrides = Overrides::default();
    let sources = remote_tests::sources();
    let wire = |value: &Value| hex::encode(encoding::encode(value, Limits::default()).unwrap());
    let indexed = |name: &str, index: &J| &trace[name][index.as_u64().unwrap() as usize];
    assert_eq!(rows(&trace["cases"]).len(), 32);
    for case in rows(&trace["cases"]) {
        let row = json!({"protocol":case["protocol"],"vm":case["vm"],"auth":false,"onchain":true,
            "height":300,"contracts":indexed("contracts",&case["contracts"]),
            "initial":{"cells":"0","chain":{"accounts":trace["accounts"]}},
            "codes":[indexed("code",&case["code"])]});
        let mut context = context(&row);
        context.current_contract = small(1);
        let executor = Executor {
            context: &context,
            order: &order,
            overrides: &overrides,
            contracts: &sources,
        };
        let mut host = remote_tests::chain(&row);
        host.environment.gas_price = 7.into();
        host.environment.fee = 123.into();
        let (entry, initial_budget) = remote_tests::start(&executor, &row, &json!("250000"), host);
        let (mut state, mut limits) = (entry.clone(), initial_budget);
        let label = format!(
            "protocol {} VM {} {}",
            case["protocol"], case["vm"], case["mode"]
        );
        let mut aborted = None;
        for (index, step_id) in rows(&case["steps"]).iter().enumerate() {
            let step = indexed("steps", step_id);
            let outcome = executor
                .advance_remote_program(&state, limits)
                .unwrap_or_else(|e| panic!("{label} step {index} {:?}: {e:?}", step["op"]));
            let (next, budget, status) = match outcome {
                remote::Outcome::Continue {
                    state,
                    remaining_limits,
                } => (state, remaining_limits, "next"),
                remote::Outcome::Returned {
                    state,
                    remaining_limits,
                } => (state, remaining_limits, "stop"),
                remote::Outcome::Abort {
                    state,
                    reason,
                    remaining_limits,
                } => {
                    let (msg, _) = diagnostic::reason(
                        &reason,
                        &order,
                        diagnostic::Profile::Release,
                        Limits::default(),
                    )
                    .unwrap()
                    .unwrap();
                    assert_eq!(msg, case["diagnostic"].as_str().unwrap().as_bytes());
                    aborted = Some(reason);
                    (state, remaining_limits, "abort")
                }
                other => panic!(
                    "{label} step {index} expected {}, got {other:?}",
                    step["status"]
                ),
            };
            assert_eq!(step["status"], status, "{label} step {index}");
            let m = &next.program.machine;
            assert_eq!(step["contract"], hex::encode(next.session.current_contract));
            assert_eq!(m.meter.gas, BigInt::from(step["gas"].as_u64().unwrap()));
            assert_eq!(
                m.meter.created_cells,
                BigInt::from(step["cells"].as_u64().unwrap())
            );
            let vars = rows(indexed("vars", &step["vars"]));
            // The native trace lists local variables. The child also has the
            // single argument that the parent pushed before CALL_PGR.
            let in_child = next.session.current_contract == small(2);
            assert_eq!(
                m.memory.keys().count(),
                vars.len() + usize::from(in_child),
                "{label} step {index}"
            );
            if in_child {
                let arg = Register::Argument(Value::Integer(0.into()));
                assert_eq!(m.memory.get(&arg), Some(&Value::Integer(42.into())));
            }
            for pair in vars {
                let var = Register::Variable(Value::Integer(pair[0].as_u64().unwrap().into()));
                assert_eq!(pair[1], wire(m.memory.get(&var).unwrap()));
            }
            if step["top"].is_null() {
                assert_eq!(m.accumulator.top, Value::Void)
            } else {
                assert_eq!(step["top"], wire(&m.accumulator.top))
            }
            let host = &next.session.host;
            let events: Vec<_> = host.events.iter().map(remote_tests::event_json).collect();
            assert_eq!(rows(indexed("events", &step["events"])), events.as_slice());
            let trees = host
                .final_trees(&Default::default(), &Default::default(), Limits::default())
                .unwrap()
                .0;
            assert_eq!(
                step["state"],
                hex::encode(trees.roots().hash().0),
                "{label} step {index}"
            );
            assert_eq!(
                step["expiry"],
                hex::encode(trees.oracles.cache_root_hash().unwrap().0)
            );
            state = next;
            limits = budget;
        }
        let whole = match executor
            .run_remote_program(&entry, initial_budget, 30)
            .unwrap()
        {
            remote::Outcome::Returned { state, .. } if aborted.is_none() => state,
            remote::Outcome::Abort { state, reason, .. } if Some(&reason) == aborted.as_ref() => {
                state
            }
            _ => panic!("{label} terminal mismatch"),
        };
        assert_eq!(
            whole.program.machine.accumulator.top,
            state.program.machine.accumulator.top
        );
        assert_eq!(
            whole.program.machine.meter.gas,
            state.program.machine.meter.gas
        );
        assert_eq!(whole.session.host.events, state.session.host.events);
        let project = |s: &Chain| {
            s.final_trees(&Default::default(), &Default::default(), Limits::default())
                .unwrap()
                .0
        };
        let trees = project(&whole.session.host);
        assert_eq!(trees.roots(), project(&state.session.host).roots());
        if aborted.is_none() {
            // The caller's query survives either result of the protected call.
            let child_succeeded = case["mode"] == "success";
            assert!(trees.oracles.oracle(small(1)).unwrap().is_some());
            assert_eq!(
                trees.oracles.oracle(small(2)).unwrap().is_some(),
                child_succeeded
            );
            assert_eq!(
                trees
                    .accounts
                    .lookup(ae_types::AccountPublicKey(small(2)))
                    .unwrap()
                    .unwrap()
                    .nonce(),
                &ae_types::Unsigned::from(if child_succeeded { 8u64 } else { 7 })
            );
        }
    }
}
