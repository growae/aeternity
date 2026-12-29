use super::*;
use remote_tests::small;

static HOSTS: LazyLock<J> = LazyLock::new(|| {
    let packed: J = super::load_fate_fixture("erlang_fate_names.json");
    assert_eq!(packed["format"], "interned-json-v1");
    let pool = rows(&packed["values"]);
    expand(&packed["root"], pool, pool.len())
});
pub(super) fn expand(value: &J, pool: &[J], ceiling: usize) -> J {
    match value {
        J::Object(fields) => {
            if let Some(index) = fields.get("$ref") {
                assert_eq!(fields.len(), 1);
                let index = index.as_u64().unwrap() as usize;
                assert!(index < ceiling, "fixture references must be acyclic");
                expand(&pool[index], pool, index)
            } else {
                J::Object(
                    fields
                        .iter()
                        .map(|(key, value)| (key.clone(), expand(value, pool, ceiling)))
                        .collect(),
                )
            }
        }
        J::Array(values) => J::Array(
            values
                .iter()
                .map(|value| expand(value, pool, ceiling))
                .collect(),
        ),
        value => value.clone(),
    }
}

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
fn names_reads_writes_delegations_and_rollback_match_original_instruction_and_whole_engine() {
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

#[test]
fn auction_overrides_match_original_fate_traces_under_both_observed_atom_profiles() {
    let packed: J = super::load_fate_fixture("erlang_auction_vm_override.json");
    let pool = rows(&packed["values"]);
    let data = expand(&packed["root"], pool, pool.len());
    let cases = rows(&data["fate"]["cases"]);
    assert_eq!(cases.len(), 128);
    assert_eq!(data["fate"]["base"], FIXTURE["base"]);
    for profile in [&data["fate"]["profile"], &data["repeat_profile"]] {
        let order = otp_order::profile(profile);
        let overrides = Overrides::default();
        let sources = remote_tests::sources();
        for row in cases {
            let mut context = context(row);
            context.current_contract = small(1);
            context.reserved_gas = 18.into();
            let executor = Executor {
                context: &context,
                order: &order,
                overrides: &overrides,
                contracts: &sources,
            };
            let mut host = context_tests::chain_base(row);
            host.name_claim_bid_timeout = row["override"]
                .as_str()
                .map(|s| ae_types::Unsigned::from_decimal(s).unwrap());
            for run in rows(&row["runs"]) {
                let (mut state, mut limits) =
                    context_tests::start_with_host(&executor, row, &run["gas"], host.clone());
                for (index, step) in rows(&run["steps"]).iter().enumerate() {
                    let expected = &data["fate"]["results"][step.as_u64().unwrap() as usize];
                    let out = executor.advance_remote_program(&state, limits).unwrap();
                    let checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        remote_tests::check(out, expected)
                    }))
                    .unwrap_or_else(|e| {
                        eprintln!(
                            "auction {} protocol {} vm {} override {} gas {} step {}",
                            row["name"],
                            row["protocol"],
                            row["vm"],
                            row["override"],
                            run["gas"],
                            index
                        );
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
}

use ae_state::names::hashing;
use ae_types::{IdTag, Unsigned};
use ae_vm_fate::machine::program::remote::{
    self, Host, HostFailure,
    names::{Pointee, RawPointer, Request, Ttl},
};
use ae_vm_fate::value::ObjectPayload;
use oracle_write_tests::{Faults, fault_host};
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
fn request(id: u64) -> Request {
    let name = b"abcdefghijklmn.chain";
    let hash = hashing::name_hash(name).0;
    let owner = small(1).to_vec();
    match id {
        24 => Request::Preclaim {
            owner,
            commitment: hashing::commitment_hash(name, &Unsigned::from(1))
                .unwrap()
                .0,
        },
        36 => Request::Claim {
            owner,
            name: name.to_vec(),
            salt: 1.into(),
            fee: BigInt::from_bytes_be(
                num_bigint::Sign::Plus,
                ae_protocol::names::claim_fee(
                    std::num::NonZeroUsize::new(14).unwrap(),
                    ae_protocol::Protocol::Ceres,
                )
                .as_bytes(),
            ),
        },
        48 => Request::Update {
            owner,
            hash,
            ttl: Some(Ttl {
                relative: true,
                value: Value::Integer(10.into()),
            }),
            client_ttl: Some(Value::Integer(300.into())),
            pointers: Some(
                [
                    ("oracle_pubkey", IdTag::Oracle, 3),
                    ("contract_pubkey", IdTag::Contract, 4),
                    ("channel", IdTag::Channel, 5),
                    ("account_pubkey", IdTag::Account, 2),
                ]
                .into_iter()
                .map(|(key, tag, id)| RawPointer {
                    key: key.as_bytes().to_vec(),
                    value: Pointee::Id(tag, ObjectPayload::Bytes(small(id).to_vec())),
                })
                .collect(),
            ),
        },
        60 => Request::Transfer {
            owner,
            hash,
            recipient: small(2).to_vec(),
        },
        72 => Request::Revoke { owner, hash },
        _ => unreachable!(),
    }
}
#[test]
fn name_write_failures_preserve_account_name_expiry_and_primitive_cache_checkpoints() {
    for id in [24, 36, 48, 60, 72] {
        let row = selected(id);
        let base = context_tests::chain_base(&row);
        let faults = Faults::default();
        let req = request(id);
        let mut failed = 0;
        let mut success = false;
        for allowed in 0..256 {
            faults.writes_left.set(None);
            let mut host = fault_host(base.clone(), &faults);
            faults.writes_left.set(Some(allowed));
            let before = format!("{host:?}");
            match host.name_write(&req, 6, VmVersion::Three, Limits::default()) {
                Err(HostFailure::Backend(_)) => {
                    failed += 1;
                    faults.writes_left.set(Some(allowed));
                    assert_eq!(format!("{host:?}"), before, "case {id} write {allowed}");
                    faults.writes_left.set(None);
                    host.name_write(&req, 6, VmVersion::Three, Limits::default())
                        .unwrap();
                    remote_tests::assert_chain(&host, &terminal(&row)["state"]["chain"]);
                }
                Ok(_) => {
                    success = true;
                    remote_tests::assert_chain(&host, &terminal(&row)["state"]["chain"]);
                    break;
                }
                other => panic!("case {id} write {allowed}: {other:?}"),
            }
        }
        assert!(success && failed > 1, "case {id}, failed={failed}");
    }
}
#[test]
fn name_host_read_failures_and_overlay_limits_are_retryable() {
    let faults = Faults::default();
    let mut host = fault_host(context_tests::chain_base(&selected(0)), &faults);
    let name = b"abcdefghijklmn.chain";
    faults.fail_reads.set(true);
    let before = format!("{host:?}");
    assert!(matches!(
        host.name_read(name, Some(b"account_pubkey"), Limits::default()),
        Err(HostFailure::Backend(_))
    ));
    assert_eq!(format!("{host:?}"), before);
    faults.fail_reads.set(false);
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
        let before = format!("{host:?}");
        assert!(matches!(
            host.name_read(name, None, limits),
            Err(HostFailure::ResourceLimit)
        ));
        assert_eq!(format!("{host:?}"), before);
    }
    host.name_read(name, Some(b"account_pubkey"), Limits::default())
        .unwrap();
    faults.fail_reads.set(true);
    assert!(
        host.name_read(name, Some(b"account_pubkey"), Limits::default())
            .unwrap()
            .is_some()
    );
    faults.fail_reads.set(false);
    for id in [24, 36, 48, 60, 72] {
        let mut host = context_tests::chain_base(&selected(id));
        let before = format!("{host:?}");
        assert!(
            matches!(
                host.name_write(
                    &request(id),
                    6,
                    VmVersion::Three,
                    Limits {
                        max_bytes: 1,
                        ..Limits::default()
                    }
                ),
                Err(HostFailure::ResourceLimit)
            ),
            "case {id}"
        );
        assert_eq!(format!("{host:?}"), before);
        host.name_write(&request(id), 6, VmVersion::Three, Limits::default())
            .unwrap();
        remote_tests::assert_chain(&host, &terminal(&selected(id))["state"]["chain"]);
        let before = format!("{host:?}");
        assert!(matches!(
            host.name_write(
                &request(48),
                6,
                VmVersion::Three,
                Limits {
                    max_nodes: 0,
                    ..Limits::default()
                }
            ),
            Err(HostFailure::ResourceLimit)
        ));
        assert_eq!(format!("{host:?}"), before);
    }
}
#[test]
fn protected_name_host_faults_escape_contract_catches_and_retry_original_outcomes() {
    let order = otp_order::profile(&HOSTS["profile"]);
    let overrides = Overrides::default();
    let sources = remote_tests::sources();
    let cases = rows(&HOSTS["cases"])
        .iter()
        .filter(|r| r["name"] == "protected_name" && r["protocol"] == 6 && r["vm"] == 8);
    for packed in cases {
        let row = unpack(packed);
        let mut context = context(&row);
        context.current_contract = small(1);
        context.reserved_gas = 18.into();
        let ex = Executor {
            context: &context,
            order: &order,
            overrides: &overrides,
            contracts: &sources,
        };
        let faults = Faults::default();
        let host = fault_host(context_tests::chain_base(&row), &faults);
        let (mut state, mut limits) =
            remote_tests::start(&ex, &row, &J::String("200000".into()), host);
        while state.session.current_contract == small(1) {
            let remote::Outcome::Continue {
                state: next,
                remaining_limits,
            } = ex.advance_remote_program(&state, limits).unwrap()
            else {
                panic!()
            };
            state = next;
            limits = remaining_limits;
        }
        let loaded = &state.session.code_cache[&small(2)].code;
        let op = loaded
            .functions
            .values()
            .next()
            .unwrap()
            .blocks
            .values()
            .next()
            .unwrap()[0]
            .opcode;
        let read = matches!(op, Opcode::AensResolve | Opcode::AensLookup);
        // These transfers keep the current owner. Even a protected revert
        // can emit a different event sequence without changing trie entries.
        let unchanged_transfer = matches!(op, Opcode::AensTransfer)
            && matches!(row["case_id"].as_u64(), Some(365 | 366));
        if unchanged_transfer {
            let chain = &terminal(&row)["state"]["chain"];
            assert_eq!(row["names"], chain["name_objects"]);
            assert_eq!(row["name_expiry"], chain["name_expiry_entries"]);
            faults.writes_left.set(Some(0));
        }
        if read || unchanged_transfer {
            faults.fail_reads.set(true)
        } else {
            faults.writes_left.set(Some(0))
        }
        let before = format!("{state:?}");
        assert!(
            matches!(
                ex.advance_remote_program(&state, limits),
                Err(Error::Backend(_))
            ),
            "case {}",
            row["case_id"]
        );
        assert_eq!(format!("{state:?}"), before);
        faults.fail_reads.set(false);
        if !unchanged_transfer {
            faults.writes_left.set(None);
        }
        let outcome = ex.run_remote_program(&state, limits, 100).unwrap();
        faults.writes_left.set(None);
        assert!(remote_tests::check(outcome, terminal(&row)).is_none());
    }
}

#[test]
fn projected_name_operations_publish_without_rewriting_cached_objects() {
    for id in [24, 36, 48, 60, 72] {
        let faults = Faults::default();
        let mut host = fault_host(context_tests::chain_base(&selected(id)), &faults);
        host.name_write(&request(id), 6, VmVersion::Three, Limits::default())
            .unwrap();
        remote_tests::assert_chain(&host, &terminal(&selected(id))["state"]["chain"]);
        let store = host.names.tree().store().clone();
        let calls = ae_state::calls::Calls::from_root(None, store.clone()).unwrap();
        let channels = ae_state::channels::Channels::from(ae_trie::Trie::new(store));
        faults.writes_left.set(Some(0));
        faults.reads_left.set(Some(0));
        if id == 48 {
            // Reading a cached record must preserve the projected indexes.
            assert!(
                host.name_read(b"abcdefghijklmn.chain", None, Limits::default())
                    .unwrap()
                    .is_some()
            );
        }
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
        assert_eq!(published.names.root_hash(), host.names.root_hash());
        assert_eq!(
            published.names.cache_root_hash(),
            host.names.cache_root_hash()
        );
        faults.writes_left.set(None);
        faults.reads_left.set(None);

        // Rebuilding the same records must charge exactly the same budget.
        let mut cold = host.clone();
        let mut records = std::mem::take(&mut cold.name_cache);
        cold.name_cache.names.append(&mut records.names);
        cold.name_cache.commitments.append(&mut records.commitments);
        cold.name_cache.auctions.append(&mut records.auctions);
        let (rebuilt, budget) = cold
            .final_trees(&calls, &channels, Limits::default())
            .unwrap();
        assert_eq!(rebuilt.roots(), published.roots());
        assert_eq!(
            rebuilt.names.cache_root_hash(),
            published.names.cache_root_hash()
        );
        assert_eq!(
            (left.max_nodes, left.max_bytes),
            (budget.max_nodes, budget.max_bytes)
        );
    }
}

#[test]
fn repeated_preclaims_only_write_the_new_commitment_and_retry_every_step() {
    let faults = Faults::default();
    let mut host = fault_host(context_tests::chain_base(&selected(24)), &faults);
    let request = |n| Request::Preclaim {
        owner: small(1).to_vec(),
        commitment: small(n),
    };
    let mut expected = host.names.clone();
    for n in 80..88 {
        host.name_write(&request(n), 6, VmVersion::Three, Limits::default())
            .unwrap();
        let c = host.name_cache.commitments.get(&small(n)).unwrap();
        expected.insert_commitment(c).unwrap();
        assert_eq!(expected.root_hash(), host.names.root_hash());
        assert_eq!(expected.cache_root_hash(), host.names.cache_root_hash());
    }
    let mut reference = host.clone();
    reference
        .name_write(&request(88), 6, VmVersion::Three, Limits::default())
        .unwrap();
    faults.writes_left.set(Some(256));
    expected
        .insert_commitment(&reference.name_cache.commitments[&small(88)])
        .unwrap();
    let required = 256 - faults.writes_left.take().unwrap();
    assert!(required > 0);
    for allowed in 0..=required {
        let mut trial = host.clone();
        let initial = format!("{trial:?}");
        faults.writes_left.set(Some(allowed));
        let run = trial.name_write(&request(88), 6, VmVersion::Three, Limits::default());
        let remaining = faults.writes_left.take().unwrap();
        assert_eq!(remaining, 0);
        if allowed < required {
            assert!(matches!(run, Err(HostFailure::Backend(_))));
            assert_eq!(format!("{trial:?}"), initial);
            trial
                .name_write(&request(88), 6, VmVersion::Three, Limits::default())
                .unwrap();
        } else {
            run.unwrap();
        }
        assert_eq!(trial.names.root_hash(), expected.root_hash());
        assert_eq!(trial.names.cache_root_hash(), expected.cache_root_hash());
        assert_eq!(trial.events, reference.events);
        let before = format!("{trial:?}");
        assert!(
            trial
                .name_write(&request(88), 6, VmVersion::Three, Limits::default())
                .is_err()
        );
        assert_eq!(format!("{trial:?}"), before);
    }
}

#[test]
fn restored_name_indexes_and_in_place_edits_force_fresh_projection() {
    use ae_state::names::Names;
    let mut host = context_tests::chain_base(&selected(48));
    let hash = hashing::name_hash(b"abcdefghijklmn.chain").0;
    host.name_write(&request(48), 6, VmVersion::Three, Limits::default())
        .unwrap();
    for base in [false, true] {
        let mut restored = host.clone();
        let tree = if base {
            restored.name_base.as_mut().unwrap()
        } else {
            &mut restored.names
        };
        let mut changed = tree.clone();
        let mut extra = changed.name(hash).unwrap().unwrap();
        extra.expires_by = 20111.into();
        changed.enter_name(&extra).unwrap();
        assert_ne!(changed.cache_root_hash(), tree.cache_root_hash());
        *tree = Names::from_roots(
            tree.root_hash(),
            changed.cache_root_hash(),
            tree.tree().store().clone(),
            changed.cache().store().clone(),
        )
        .unwrap();
        let mut expected = restored.name_base.clone().unwrap();
        expected.enter_name(&host.name_cache.names[&hash]).unwrap();
        let (published, _) = restored
            .final_trees(&Default::default(), &Default::default(), Limits::default())
            .unwrap();
        assert_eq!(published.names.root_hash(), expected.root_hash());
        assert_eq!(
            published.names.cache_root_hash(),
            expected.cache_root_hash()
        );
        restored
            .name_write(&request(24), 6, VmVersion::Three, Limits::default())
            .unwrap();
        expected
            .insert_commitment(restored.name_cache.commitments.values().next().unwrap())
            .unwrap();
        assert_eq!(restored.names.cache_root_hash(), expected.cache_root_hash());
        assert_eq!(restored.names.root_hash(), expected.root_hash());
    }
    host.name_cache.names.get_mut(&hash).unwrap().expires_by = 21111.into();
    let (changed, _) = host
        .final_trees(&Default::default(), &Default::default(), Limits::default())
        .unwrap();
    assert_ne!(changed.names.root_hash(), host.names.root_hash());
    assert_ne!(
        changed.names.cache_root_hash(),
        host.names.cache_root_hash()
    );
    assert_eq!(
        changed.names.name(hash).unwrap().unwrap().expires_by,
        21111.into()
    );
    // A second update supersedes the first one in the invocation.
    let mut next = request(48);
    let Request::Update { ttl: Some(ttl), .. } = &mut next else {
        unreachable!()
    };
    ttl.value = Value::Integer(20.into());
    host.name_write(&next, 6, VmVersion::Three, Limits::default())
        .unwrap();
    let mut expected = host.name_base.clone().unwrap();
    expected.enter_name(&host.name_cache.names[&hash]).unwrap();
    assert_eq!(host.names.cache_root_hash(), expected.cache_root_hash());
    assert_eq!(host.names.root_hash(), expected.root_hash());
}
