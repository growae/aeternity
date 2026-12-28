use ae_codec::{
    idna::{BadLabel, Error as AsciiError},
    name_pointer::Pointer,
    object::{self, ObjectTag},
};
use ae_execution::{
    Context, Error, Event, Origin,
    names::{self, Failure},
};
use ae_state::{
    StateRoots,
    accounts::{Account, Accounts},
    names::{Auction, Commitment, Error as NameError, Name, Names},
};
use ae_trie::{NodeReader, Trie, Value};
use ae_tx::{CanonicalTransaction, NameTransaction};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use serde_json::{Value as Json, json};

fn bytes(v: &Json) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
fn key(v: &Json) -> AccountPublicKey {
    AccountPublicKey::try_from(bytes(v).as_slice()).unwrap()
}
fn number(v: &Json) -> Unsigned {
    Unsigned::from_decimal(v.as_str().unwrap()).unwrap()
}
fn entries<S: NodeReader>(tree: &Trie<S>) -> Json {
    json!(
        tree.iter()
            .map(|r| {
                let (k, v) = r.unwrap();
                let k = k
                    .as_slice()
                    .chunks_exact(2)
                    .map(|p| p[0] << 4 | p[1])
                    .collect::<Vec<_>>();
                let Value::Bytes(v) = v else {
                    panic!("state value")
                };
                json!({"key":hex::encode(k),"encoded":hex::encode(v)})
            })
            .collect::<Vec<_>>()
    )
}
fn root(h: Option<Hash256>) -> Json {
    h.map_or(Json::Null, |h| json!(hex::encode(h.0)))
}
fn snapshot<S: NodeReader, N: NodeReader, C: NodeReader>(
    accounts: &Accounts<S>,
    names: &Names<N, C>,
) -> Json {
    json!({"root":hex::encode(StateRoots{accounts:accounts.root_hash(),names:names.root_hash(),..Default::default()}.hash().0),
        "accounts":entries(accounts.tree()),"names":entries(names.tree()),"cache":entries(names.cache()),"cache_root":root(names.cache_root_hash())})
}
fn initial(row: &Json) -> (Accounts, Names) {
    let (mut accounts, mut names) = (Accounts::default(), Names::default());
    for a in row["accounts"].as_array().unwrap() {
        accounts
            .enter(&Account::deserialize(key(&a["key"]), &bytes(&a["encoded"])).unwrap())
            .unwrap();
    }
    for n in row["names"].as_array().unwrap() {
        let k = bytes(&n["key"]);
        let raw = bytes(&n["encoded"]);
        match object::decode_envelope(&raw).unwrap().tag {
            ObjectTag::Name => names
                .enter_name(&Name::deserialize(k.try_into().unwrap(), &raw).unwrap())
                .unwrap(),
            ObjectTag::NameCommitment => names
                .insert_commitment(&Commitment::deserialize(k.try_into().unwrap(), &raw).unwrap())
                .unwrap(),
            ObjectTag::NameAuction => names
                .enter_auction(&Auction::deserialize(k.try_into().unwrap(), &raw).unwrap())
                .unwrap(),
            _ => panic!("unexpected naming object"),
        }
    }
    assert_eq!(snapshot(&accounts, &names), *row);
    (accounts, names)
}
fn reason(e: &Error) -> &str {
    match e {
        Error::TooLowFee => "too_low_fee",
        Error::TtlExpired => "ttl_expired",
        Error::InvalidAtProtocol => "invalid_at_protocol",
        Error::BadTransaction => "bad_transaction",
        Error::AccountNotFound => "account_not_found",
        Error::NotBasicAccount => "not_a_basic_account",
        Error::NotGeneralizedAccount => "not_a_generalized_account",
        Error::GeneralizedAccountsUnavailable => "generalize_accounts_not_available_at_protocol",
        Error::GaNonceMustBeZero => "nonce_in_ga_tx_should_be_zero",
        Error::BadGaEnvironment => "bad_ga_tx_env",
        Error::NonceAlreadyUsed => "tx_nonce_already_used_for_account",
        Error::NonceTooHigh => "tx_nonce_too_high_for_account",
        Error::InsufficientFunds => "insufficient_funds",
        Error::Name(NameError::NameNotFound) => "name_does_not_exist",
        Error::Name(NameError::NameRevoked) => "name_revoked",
        Error::Name(NameError::PointerNotFound) => "pointer_id_not_found",
        Error::Name(NameError::IllegalSalt) => "illegal_salt_value",
        Error::ReferenceException { reason, .. } => reason,
        Error::Naming(f) => match f {
            Failure::CommitmentAlreadyPresent => "commitment_already_present",
            Failure::CommitmentNotOwned => "commitment_not_owned",
            Failure::CommitmentDeltaTooSmall => "commitment_delta_too_small",
            Failure::NameNotPreclaimed => "name_not_preclaimed",
            Failure::NameAlreadyTaken => "name_already_taken",
            Failure::NameAlreadyInAuction => "name_already_in_auction",
            Failure::NameNotInAuction => "name_not_in_auction",
            Failure::InvalidNameFee => "invalid_name_fee",
            Failure::IllegalNameFee => "illegal_name_fee",
            Failure::NameFeeIncrementTooLow => "name_fee_increment_too_low",
            Failure::InvalidRegistrar => "invalid_registrar",
            Failure::NameNotOwned => "name_not_owned",
            Failure::TtlTooHigh => "ttl_too_high",
            Failure::TtlTooLow => "ttl_too_low",
            Failure::InvalidPointers => "invalid_pointers",
            Failure::Encoding(e) => match e {
                AsciiError::NoRegistrar => "no_registrar",
                AsciiError::RegistrarUnknown => "registrar_unknown",
                AsciiError::MultipleNamespaces => "multiple_namespaces",
                AsciiError::NoLabelInRegistrar => "no_label_in_registrar",
                AsciiError::InvalidCodepoint(_) => "invalid_codepoint",
                AsciiError::BadLabel(b) => match b {
                    BadLabel::Nfc => "nfc",
                    BadLabel::Hyphen => "hyphen",
                    BadLabel::InitialCombiner => "initial_combiner",
                    BadLabel::Context => "context",
                    BadLabel::ContextJ => "contextj",
                    BadLabel::ContextO => "contexto",
                    BadLabel::Bidi => "bidi",
                    BadLabel::Alabel => "alabel",
                    BadLabel::TooLong => "too_long",
                },
                _ => panic!("unexpected encoding error"),
            },
        },
        _ => panic!("unexpected error: {e:?}"),
    }
}
fn context(row: &Json) -> Context {
    let mut c = Context::transaction(
        row["height"].as_u64().unwrap(),
        (row["protocol"].as_u64().unwrap() as u32)
            .try_into()
            .unwrap(),
    );
    c.origin = match row["context"].as_str().unwrap() {
        "aetx_contract" => Origin::Contract,
        "aetx_ga" => Origin::Generalized,
        _ => Origin::Transaction,
    };
    c.dry_run = row["dry_run"].as_bool().unwrap();
    if !row["payer"].is_null() {
        c.payer = Some(key(&row["payer"]));
    }
    let mut sender = AccountPublicKey::ZERO;
    sender.0[31] = 1;
    if row["authenticated"].as_bool().unwrap() {
        c.ga_authenticated.insert(sender);
    }
    if row["ga_nonce"].as_bool().unwrap() {
        c.ga_nonces.insert(sender, vec![42; 32]);
    }
    c
}
fn event(e: &Json) -> Event {
    let account = key(&e["account"]);
    let raw = e["amount"].as_str().unwrap();
    let amount = Unsigned::from_decimal(raw.strip_prefix('-').unwrap_or(raw)).unwrap();
    match e["info"].as_str().unwrap() {
        "Chain.fee" => Event::FeeDebit { account, amount },
        "Name.lock" => Event::NameDebit { account, amount },
        "Name.refund" => Event::NameRefund { account, amount },
        "Chain.lock" => {
            assert_eq!(account, AccountPublicKey::ZERO);
            Event::NameFeeLocked { amount }
        }
        _ => panic!("unexpected event"),
    }
}

fn bidder(n: u8) -> AccountPublicKey {
    let mut key = AccountPublicKey::ZERO;
    key.0[31] = n;
    key
}

fn auction_accounts() -> Accounts {
    let mut accounts = Accounts::default();
    for actor in [1, 2] {
        let balance = Unsigned::from_decimal("1000000000000000000000000000000").unwrap();
        accounts
            .enter(&Account::new(bidder(actor), balance))
            .unwrap();
    }
    accounts
}

#[test]
fn fortuna_preclaims_cross_lima_and_a_legacy_name_expires_at_auction_settlement() {
    use ae_state::names::hashing;

    let rows: Vec<Json> =
        serde_json::from_str(include_str!("fixtures/erlang_lima_name_boundary.json")).unwrap();
    let network = ae_protocol::NetworkProfile::mainnet();
    let mut accounts = auction_accounts();
    let mut names = Names::default();
    let roots = |accounts: &Accounts, names: &Names| {
        (
            accounts.root_hash(),
            names.root_hash(),
            names.cache_root_hash(),
        )
    };
    let short = hashing::name_hash(b"twelveletter.chain").0;
    let long = hashing::name_hash(b"thirteenbytes.chain").0;
    let old = hashing::name_hash(b"thirteenbytes.test").0;
    let auction = hashing::auction_hash(short);
    let mut last = 160_848;
    let mut errors = Vec::new();
    let mut settlements = 0;
    assert_eq!(rows.len(), 35);
    for row in &rows {
        let height = row["height"].as_u64().unwrap();
        let protocol = network.protocol_at(height).unwrap();
        assert_eq!(row["protocol"], protocol as u32);
        // Every intervening key must leave both the state and the expiry index intact.
        let tx = row.get("transaction");
        let before = roots(&accounts, &names);
        let prune_through = if tx.is_some() { height } else { height - 1 };
        for h in last + 1..=prune_through {
            let p = network.protocol_at(h).unwrap();
            assert!(
                names::prune(&mut accounts, &mut names, h, p)
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(roots(&accounts, &names), before, "unexpected prune at {h}");
        }
        last = height;
        let events = if let Some(raw) = tx {
            let tx = NameTransaction::decode(&bytes(raw)).unwrap();
            assert_eq!(tx.encode(), bytes(raw));
            let context = Context::transaction(height, protocol);
            match names::process(&tx, &mut accounts, &mut names, &context) {
                Ok(receipt) => {
                    assert!(row["error"].is_null());
                    receipt.events
                }
                Err(e) => {
                    assert_eq!(row["error"], reason(&e));
                    errors.push((height, row["error"].as_str().unwrap()));
                    Vec::new()
                }
            }
        } else {
            names::prune(&mut accounts, &mut names, height, protocol).unwrap()
        };
        let state = snapshot(&accounts, &names);
        assert_eq!(state["root"], row["root"], "height {height}");
        assert_eq!(state["cache_root"], row["cache_root"], "height {height}");
        let expected: Vec<_> = row["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(event)
            .collect();
        assert_eq!(events, expected, "height {height}");
        match height {
            161_151 => {
                // Both redeemed .chain commitments were 300 blocks old at activation.
                assert_eq!(
                    names.auction(auction).unwrap().unwrap().expires_by,
                    161_630.into()
                );
                assert_eq!(
                    names.name(long).unwrap().unwrap().expires_by,
                    211_150.into()
                );
            }
            161_631 => {
                // The first bid was one unit above the floor, so the 5% raise rounds up.
                let bid = names.auction(auction).unwrap().unwrap();
                assert_eq!(bid.bid, 3_008_985_000_000_000_002u64.into());
                assert_eq!(bid.expires_by, 162_110.into());
            }
            162_111 => {
                assert!(names.auction(auction).unwrap().is_none());
                let won = names.name(short).unwrap().unwrap();
                assert_eq!(won.owner.value, bidder(2).0);
                assert_eq!(won.expires_by, 212_110.into());
                let legacy = names.name(old).unwrap().unwrap();
                assert_eq!(legacy.status, b"revoked");
                assert_eq!(legacy.expires_by, 164_126.into());
                settlements += 1;
            }
            _ => {}
        }
    }
    assert_eq!(
        errors,
        [
            (161_149, "invalid_at_protocol"),
            (161_149, "invalid_registrar"),
            (161_150, "invalid_registrar"),
            (161_150, "name_not_preclaimed"),
            (161_150, "bad_transaction"),
            (161_150, "invalid_name_fee"),
            (161_150, "invalid_name_fee"),
            (161_630, "name_fee_increment_too_low"),
        ]
    );
    assert_eq!(settlements, 1);
    assert_eq!(last, 214_127);
    assert!(names.root_hash().is_none());
    assert!(names.cache_root_hash().is_none());
}

#[test]
fn auction_settlement_and_overbids_across_iris_and_ceres_match_erlang() {
    use ae_state::names::hashing;

    let corpus: Json =
        serde_json::from_str(include_str!("fixtures/erlang_auction_transitions.json")).unwrap();
    let network = ae_protocol::NetworkProfile::mainnet();
    let cases = corpus.as_array().unwrap();
    // Settlement uses the protocol at the next block, even for a Lima bid.
    // The Iris auction keeps its old deadline through an early Ceres bid.
    let expected = [
        (441_443u64, 491_442u64, 5),
        (441_444, 621_443, 5),
        (942_441, 1_122_440, 10),
    ];
    assert_eq!(cases.len(), expected.len());
    for (case, (settlement, expiry, count)) in cases.iter().zip(expected) {
        let mut accounts = auction_accounts();
        let mut names = Names::default();
        let hash = hashing::name_hash(case["name"].as_str().unwrap().as_bytes()).0;
        let auction = hashing::auction_hash(hash);
        let steps = case["steps"].as_array().unwrap();
        assert_eq!(steps.len(), count);
        assert_eq!(steps.last().unwrap()["height"], settlement);
        for step in steps {
            let height = step["height"].as_u64().unwrap();
            let protocol = network.protocol_at(height).unwrap();
            assert_eq!(step["protocol"], protocol as u32);
            let events = match step.get("transaction") {
                Some(raw) => {
                    let tx = NameTransaction::decode(&bytes(raw)).unwrap();
                    assert_eq!(tx.encode(), bytes(raw));
                    let ctx = Context::transaction(height, protocol);
                    names::process(&tx, &mut accounts, &mut names, &ctx)
                        .unwrap()
                        .events
                }
                None => names::prune(&mut accounts, &mut names, height, protocol).unwrap(),
            };
            assert_eq!(
                snapshot(&accounts, &names),
                step["state"],
                "height {height}"
            );
            assert_eq!(
                events,
                step["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(event)
                    .collect::<Vec<_>>(),
                "height {height}"
            );
            if let Some(deadline) = step["auction_expires"].as_u64() {
                let bid = names.auction(auction).unwrap().unwrap();
                assert_eq!(bid.expires_by, deadline.into());
                assert_eq!(bid.bid, number(&step["bid"]));
            }
        }
        assert!(names.auction(auction).unwrap().is_none());
        assert_eq!(names.name(hash).unwrap().unwrap().expires_by, expiry.into());
    }
}

#[test]
fn configured_auction_overrides_match_native_policy_transactions_events_and_roots() {
    let corpus: Json =
        serde_json::from_str(include_str!("fixtures/erlang_auction_override.json")).unwrap();
    assert_eq!(corpus["policies"].as_array().unwrap().len(), 2240);
    for row in corpus["policies"].as_array().unwrap() {
        let override_value = row["override"]
            .as_str()
            .map(|s| Unsigned::from_decimal(s).unwrap());
        let p = (row["protocol"].as_u64().unwrap() as u32)
            .try_into()
            .unwrap();
        let size = row["size"].as_u64().unwrap() as usize;
        assert_eq!(
            ae_protocol::names::bid_timeout_value(size, p, override_value.as_ref()),
            number(&row["timeout"])
        );
        assert_eq!(
            ae_protocol::names::bid_extension_value(size, p, override_value.as_ref()),
            number(&row["extension"])
        );
    }
    let rows = corpus["transactions"].as_array().unwrap();
    assert_eq!(rows.len(), 336);
    let network = ae_protocol::NetworkProfile::mainnet();
    let mut successes = 0;
    for row in rows {
        let mut ctx = context(row);
        let configured = row["override"]
            .as_str()
            .map(|s| Unsigned::from_decimal(s).unwrap());
        ctx.name_claim_bid_timeout = configured.clone();
        let tx = NameTransaction::decode(&bytes(&row["transaction"])).unwrap();
        let (mut accounts, mut names) = initial(&row["initial"]);
        let direct = names::process(&tx, &mut accounts, &mut names, &ctx);
        match direct {
            Ok(r) => {
                successes += 1;
                assert_eq!(snapshot(&accounts, &names), row["final"], "{row}");
                assert_eq!(
                    r.events,
                    row["events"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(event)
                        .collect::<Vec<_>>()
                );
            }
            Err(e) => {
                assert_eq!(Some(reason(&e)), row["error"].as_str(), "{row}");
                assert_eq!(snapshot(&accounts, &names), row["initial"]);
            }
        }
        let (accounts, names) = initial(&row["initial"]);
        let mut trees = ae_state::Trees {
            accounts,
            names,
            contracts: Default::default(),
            calls: Default::default(),
            channels: Default::default(),
            oracles: Default::default(),
        };
        let mut cfg = ae_execution::transactions::Config::primitives(&network);
        cfg.name_claim_bid_timeout = configured.as_ref();
        // The execution owner is authoritative, even when a supplied context
        // carries another value. It propagates through the wrapper boundary.
        ctx.name_claim_bid_timeout = Some(999.into());
        let transaction = ae_tx::Transaction::new(ae_tx::TransactionLeaf::Name(tx));
        match ae_execution::transactions::process(&transaction, &mut trees, &ctx, &cfg) {
            Ok(r) => {
                assert_eq!(
                    snapshot(&trees.accounts, &trees.names),
                    row["final"],
                    "{row}"
                );
                assert_eq!(r.context.name_claim_bid_timeout, configured);
                assert_eq!(
                    r.events,
                    row["events"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|e| ae_execution::transactions::Event::Primitive(event(e)))
                        .collect::<Vec<_>>()
                );
            }
            Err(ae_execution::transactions::Error::Primitive(e)) => {
                assert_eq!(Some(reason(&e)), row["error"].as_str(), "{row}");
                assert_eq!(snapshot(&trees.accounts, &trees.names), row["initial"]);
            }
            Err(e) => panic!("unexpected {e:?}: {row}"),
        }
    }
    assert_eq!(successes, 300);
}
#[test]
fn all_five_naming_callbacks_match_original_erlang_bytes_rules_events_and_roots() {
    let corpus: Json =
        serde_json::from_str(include_str!("fixtures/erlang_naming_transactions.json")).unwrap();
    let extra: Json =
        serde_json::from_str(include_str!("fixtures/erlang_zero_fee_names.json")).unwrap();
    assert_eq!(extra.as_array().unwrap().len(), 240);
    let mut successes = 0;
    let mut invalid = 0;
    for row in corpus
        .as_array()
        .unwrap()
        .iter()
        .chain(extra.as_array().unwrap())
    {
        let label = row["label"].as_str().unwrap();
        let decoded = NameTransaction::decode(&bytes(&row["transaction"]));
        if !row["decoded"].as_bool().unwrap() {
            assert!(decoded.is_err(), "{label}");
            invalid += 1;
            continue;
        }
        let tx = decoded.unwrap_or_else(|e| panic!("{label}: {e:?}"));
        let ctx = context(row);
        assert_eq!(tx.encode(), bytes(&row["canonical"]), "{label}");
        assert_eq!(
            tx.valid_at_protocol(ctx.protocol),
            row["valid_at_protocol"].as_bool().unwrap(),
            "{label}"
        );
        let (mut accounts, mut names) = initial(&row["initial"]);
        match names::process(&tx, &mut accounts, &mut names, &ctx) {
            Ok(receipt) => {
                assert!(
                    row.get("final").is_some(),
                    "{label}: expected error {}",
                    row["error"]
                );
                assert_eq!(snapshot(&accounts, &names), row["final"], "{label}");
                assert_eq!(receipt.gas, number(&row["gas"]), "{label}");
                assert_eq!(
                    receipt.events,
                    row["events"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(event)
                        .collect::<Vec<_>>(),
                    "{label}"
                );
                successes += 1;
            }
            Err(e) => {
                assert_eq!(Some(reason(&e)), row["error"].as_str(), "{label}: {e:?}");
                if let Some(mapped) = ae_execution::transactions::reasons::primitive(&e) {
                    if !mapped.tuple {
                        assert_eq!(Some(mapped.tag), row["error"].as_str(), "{label}");
                    }
                } else {
                    assert!(matches!(
                        e,
                        Error::ReferenceException { .. } | Error::Name(NameError::IllegalSalt)
                    ));
                }
                let class = match e {
                    Error::ReferenceException { class, .. } => Some(class),
                    _ => None,
                };
                assert_eq!(class, row["exception"].as_str(), "{label}");
                assert_eq!(snapshot(&accounts, &names), row["initial"], "{label}");
            }
        }
    }
    assert_eq!(corpus.as_array().unwrap().len(), 1864);
    assert_eq!((successes, invalid), (922, 144));
}

#[test]
fn optional_update_fields_and_fixed_ttls_match_original_primops() {
    let corpus: Json =
        serde_json::from_str(include_str!("fixtures/erlang_naming_updates.json")).unwrap();
    let mut successes = 0;
    for row in corpus.as_array().unwrap() {
        let label = row["label"].as_str().unwrap();
        let (accounts, mut names) = initial(&row["initial"]);
        let ctx = Context::transaction(
            row["height"].as_u64().unwrap(),
            (row["protocol"].as_u64().unwrap() as u32)
                .try_into()
                .unwrap(),
        );
        let update = names::Update {
            ttl: if row["ttl"].is_null() {
                None
            } else {
                let value = number(&row["ttl"]["value"]);
                Some(match row["ttl"]["kind"].as_str().unwrap() {
                    "relative_ttl" => names::Expiration::Relative(value),
                    "fixed_ttl" => names::Expiration::Fixed(value),
                    _ => panic!("unexpected TTL kind"),
                })
            },
            client_ttl: (!row["client_ttl"].is_null()).then(|| number(&row["client_ttl"])),
            pointers: row["pointers"].as_array().map(|ps| {
                ps.iter()
                    .map(|p| {
                        Pointer::decode(
                            object::Value::Tuple(vec![
                                object::Value::Binary(bytes(&p["key"])),
                                object::Value::Binary(bytes(&p["value"])),
                            ]),
                            2,
                        )
                        .unwrap()
                    })
                    .collect()
            }),
        };
        let mut owner = AccountPublicKey::ZERO;
        owner.0[31] = 1;
        let mut hash = [0; 32];
        hash[31] = 10;
        match names::update_name(&mut names, owner, hash, &update, &ctx) {
            Ok(()) => {
                assert_eq!(snapshot(&accounts, &names), row["final"], "{label}");
                successes += 1;
            }
            Err(e) => {
                assert_eq!(Some(reason(&e)), row["error"].as_str(), "{label}: {e:?}");
                if let Some(mapped) = ae_execution::transactions::reasons::primitive(&e) {
                    if !mapped.tuple {
                        assert_eq!(Some(mapped.tag), row["error"].as_str(), "{label}");
                    }
                } else {
                    assert!(matches!(
                        e,
                        Error::ReferenceException { .. } | Error::Name(NameError::IllegalSalt)
                    ));
                }
                assert_eq!(snapshot(&accounts, &names), row["initial"], "{label}");
            }
        }
    }
    assert_eq!(corpus.as_array().unwrap().len(), 864);
    assert_eq!(successes, 301);
}

#[test]
fn backend_failures_roll_back_every_naming_transaction_and_auction_refund() {
    use ae_trie::{MemoryStore, NodeWriter};
    use std::{
        cell::Cell,
        collections::{BTreeMap, BTreeSet},
        rc::Rc,
    };
    struct FaultStore {
        inner: MemoryStore,
        remaining: Rc<Cell<usize>>,
        failed: Rc<Cell<Option<&'static str>>>,
        label: &'static str,
    }
    impl NodeReader for FaultStore {
        fn node(&self, h: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
            self.inner.node(h)
        }
    }
    impl NodeWriter for FaultStore {
        fn put_node(&mut self, h: Hash256, b: Vec<u8>) -> Result<(), ae_trie::Error> {
            if self.remaining.get() == 0 {
                self.failed.set(Some(self.label));
                return Err(ae_trie::Error::Backend("injected write failure".into()));
            }
            self.remaining.set(self.remaining.get() - 1);
            self.inner.put_node(h, b)
        }
    }
    let corpus: Json =
        serde_json::from_str(include_str!("fixtures/erlang_naming_transactions.json")).unwrap();
    let mut chosen = BTreeMap::new();
    for row in corpus.as_array().unwrap() {
        if row["protocol"] != 6 || row.get("final").is_none() {
            continue;
        }
        let tx = NameTransaction::decode(&bytes(&row["transaction"])).unwrap();
        let label = match tx.operation() {
            ae_tx::NameOperation::Preclaim { .. } => "preclaim",
            ae_tx::NameOperation::Update { .. } => "update",
            ae_tx::NameOperation::Transfer { .. } => "transfer",
            ae_tx::NameOperation::Revoke { .. } => "revoke",
            ae_tx::NameOperation::Claim { .. } => {
                if row["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|e| e["info"] == "Name.refund")
                {
                    "refund"
                } else if row["final"]["names"].as_array().unwrap().iter().any(|n| {
                    object::decode_envelope(&bytes(&n["encoded"])).unwrap().tag
                        == ObjectTag::NameAuction
                }) {
                    "auction"
                } else {
                    "claim"
                }
            }
        };
        chosen.entry(label).or_insert(row);
    }
    assert_eq!(chosen.len(), 7);
    let mut failed_backends = BTreeSet::new();
    for (label, row) in chosen {
        let (base_accounts, base_names) = initial(&row["initial"]);
        let tx = NameTransaction::decode(&bytes(&row["transaction"])).unwrap();
        let ctx = context(row);
        let (mut failures, mut successes) = (0, 0);
        for budget in 0..64 {
            let remaining = Rc::new(Cell::new(budget));
            let failed = Rc::new(Cell::new(None));
            let store = |inner, label| FaultStore {
                inner,
                label,
                remaining: remaining.clone(),
                failed: failed.clone(),
            };
            let mut accounts = Accounts::from_root(
                base_accounts.root_hash(),
                store(base_accounts.tree().store().clone(), "accounts"),
            )
            .unwrap();
            let mut names = Names::from_roots(
                base_names.root_hash(),
                base_names.cache_root_hash(),
                store(base_names.tree().store().clone(), "names"),
                store(base_names.cache().store().clone(), "expiry"),
            )
            .unwrap();
            if names::process(&tx, &mut accounts, &mut names, &ctx).is_err() {
                failures += 1;
                failed_backends.insert(failed.get().expect("backend failure"));
                assert_eq!(
                    snapshot(&accounts, &names),
                    row["initial"],
                    "{label}, budget {budget}"
                );
            } else {
                successes += 1;
                assert_eq!(
                    snapshot(&accounts, &names),
                    row["final"],
                    "{label}, budget {budget}"
                );
            }
        }
        assert!(failures > 0 && successes > 0, "{label}");
    }
    assert_eq!(
        failed_backends,
        BTreeSet::from(["accounts", "names", "expiry"])
    );
}
