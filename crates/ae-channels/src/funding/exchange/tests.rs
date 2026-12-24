use super::*;
use crate::{
    admission::Admission,
    funding,
    listener::{Intake, manager::Manager},
    noise::session::Budget,
    opening::{self, Negotiation, Preference, Setup, Terms},
    routing::{Initiator, Router},
};
use ae_crypto::Ed25519SecretKey;
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::accounts::Account;
use ae_tx::CanonicalTransaction;
use ae_types::{Id, IdTag};
use serde_json::Value;
use std::{sync::LazyLock, time::Duration};
use tokio::time::timeout;

static NATIVE: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_funding.json"
    ))
    .unwrap()
});
fn key(n: u8) -> [u8; 32] {
    let mut b = [0; 32];
    b[31] = n;
    b
}
fn secret(n: u8) -> Ed25519SecretKey {
    Ed25519SecretKey::from_seed(&key(n))
}
fn setup(same: bool) -> Setup {
    Setup {
        chain_hash: key(7),
        minimum_depth: Preference::default(),
        terms: Terms {
            initiator: secret(1).public_key().0,
            responder: secret(if same { 1 } else { 2 }).public_key().0,
            initiator_amount: 100.into(),
            responder_amount: 50.into(),
            push_amount: 7.into(),
            channel_reserve: 7.into(),
            lock_period: 10.into(),
        },
    }
}
fn trees(kind: &str) -> Trees {
    let mut t = Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    for n in 1..=3 {
        if n == 1 && kind == "missing" {
            continue;
        }
        let mut account = Account::new(secret(n).public_key(), 100.into());
        if n == 1 && kind == "ga" {
            account
                .attach_authorization(Id::new(IdTag::Contract, key(101)), key(10))
                .unwrap();
        }
        t.accounts.enter(&account).unwrap();
    }
    t
}
fn pin_policy() -> PinPolicy {
    PinPolicy {
        current_height: 50.into(),
        not_newer_than: 0.into(),
        not_older_than: 10.into(),
    }
}
fn block(kind: &str) -> Option<Block> {
    if kind == "unknown" {
        None
    } else {
        Some(Block {
            height: match kind {
                "old" => 39,
                "new" => 51,
                _ => 48,
            }
            .into(),
            in_main_chain: kind != "fork",
        })
    }
}
fn status<T>(result: Result<T, Error<ae_trie::MemoryStore, ae_trie::MemoryStore>>) -> &'static str {
    match result {
        Ok(_) => "ok",
        Err(Error::Authentication(CreateError::NotCreateTransaction)) => "not_create_tx",
        Err(Error::Authentication(CreateError::Authentication(_))) => "bad_signature",
        Err(Error::Protocol(Failure::State(channels::state::Error::Rejected(s)))) => s,
        Err(Error::Protocol(Failure::Channel(_))) => "invalid_funding",
        Err(Error::Protocol(Failure::UnknownBlockHash)) => "unknown_block_hash",
        Err(Error::Protocol(Failure::BlockHashTooNew)) => "block_hash_too_new",
        Err(Error::Protocol(Failure::BlockHashTooOld)) => "block_hash_too_old",
        Err(Error::Protocol(Failure::BlockHashInFork)) => "block_hash_in_fork",
        Err(e) => panic!("unexpected: {e:?}"),
    }
}

#[test]
fn original_funding_authentication_pins_and_channel_ids_match() {
    assert_eq!(hex::encode(secret(1).public_key().0), NATIVE["initiator"]);
    assert_eq!(hex::encode(secret(2).public_key().0), NATIVE["responder"]);
    assert_eq!(hex::encode(secret(3).public_key().0), NATIVE["third"]);
    let rows = NATIVE["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 903);
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    for (i, row) in rows.iter().enumerate() {
        let t = trees(row["account"].as_str().unwrap());
        let context = ae_execution::Context::transaction(
            50,
            Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap(),
        );
        let verify = Verification {
            trees: &t,
            current: &context,
            config: &config,
        };
        let negotiation =
            Negotiation::new(setup(row["same"].as_bool().unwrap()), Role::Initiator).unwrap();
        let state = negotiation.ledger();
        assert_eq!(hex::encode(state.hash().0), row["state_hash"]);
        let bytes = hex::decode(row["signed"].as_str().unwrap()).unwrap();
        let signed = Decode::default().signed(&bytes).unwrap();
        assert_eq!(
            status(verify.authenticate(&signed, CreateSigners::Initiator)),
            row["initiator_check"],
            "case {i}"
        );
        assert_eq!(
            status(verify.authenticate(&signed, CreateSigners::Both)),
            row["both_check"],
            "case {i}"
        );
        let initial = state
            .check_initial(&signed)
            .map_err(|e| Error::Protocol(Failure::State(e)));
        assert_eq!(status(initial), row["initial"], "case {i}");
        let block_kind = row["block"].as_str().unwrap();
        let hash = key(if block_kind == "unset" { 0 } else { 48 });
        let created = codec::Created {
            channel_id: &key(9),
            block_hash: &hash,
            tx: &bytes,
            updates: vec![],
        };
        assert_eq!(
            status(check_created(
                state,
                &key(9),
                &created,
                &verify,
                &pin_policy(),
                |_| block(block_kind),
                Decode::default()
            )),
            row["created"],
            "case {i}"
        );
        let ack = codec::Signed {
            channel_id: &key(9),
            block_hash: &hash,
            tx: &bytes,
        };
        assert_eq!(
            status(check_signed(&key(9), &ack, &verify, Decode::default())),
            row["ack"],
            "case {i}"
        );
        let channel = match channels::channel_key(&signed) {
            Ok(key) => hex::encode(key),
            Err(channels::Error::Native(channels::NativeFailure::ChannelKey(s))) => s.into(),
            Err(e) => panic!("{i}: {e:?}"),
        };
        assert_eq!(channel, row["channel"], "case {i}");
    }
}

#[test]
fn pin_bounds_keep_signed_arithmetic_and_native_error_precedence() {
    let policy = pin_policy();
    assert!(
        policy
            .check(&[0; 32], |_| panic!("sentinel bypasses lookup"))
            .is_ok()
    );
    assert!(matches!(
        policy.check(&key(1), |_| Some(Block {
            height: 39.into(),
            in_main_chain: false
        })),
        Err(Failure::BlockHashTooOld)
    ));
    let policy = PinPolicy {
        current_height: 0.into(),
        not_newer_than: 1.into(),
        not_older_than: 10.into(),
    };
    assert!(matches!(
        policy.check(&key(1), |_| Some(Block {
            height: 0.into(),
            in_main_chain: true
        })),
        Err(Failure::BlockHashTooNew)
    ));
}

#[test]
fn malformed_or_oversized_peer_input_cannot_reach_authentication_or_pin_lookup() {
    let t = trees("basic");
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let context = ae_execution::Context::transaction(50, Protocol::Ceres);
    let verify = Verification {
        trees: &t,
        current: &context,
        config: &config,
    };
    let negotiation = Negotiation::new(setup(false), Role::Responder).unwrap();
    let mut created = codec::Created {
        channel_id: &key(8),
        block_hash: &key(48),
        tx: b"bad",
        updates: vec![],
    };
    assert!(matches!(
        check_created(
            negotiation.ledger(),
            &key(9),
            &created,
            &verify,
            &pin_policy(),
            |_| panic!("lookup"),
            Decode::default()
        ),
        Err(Error::Protocol(Failure::TemporaryId))
    ));
    let correct_id = key(9);
    created.channel_id = &correct_id;
    created.updates = vec![b"bad"];
    let decode = Decode {
        updates: 0,
        ..Decode::default()
    };
    assert!(matches!(
        check_created(
            negotiation.ledger(),
            &key(9),
            &created,
            &verify,
            &pin_policy(),
            |_| panic!("lookup"),
            decode
        ),
        Err(Error::Protocol(Failure::Capacity))
    ));
    assert!(matches!(
        check_created(
            negotiation.ledger(),
            &key(9),
            &created,
            &verify,
            &pin_policy(),
            |_| panic!("lookup"),
            Decode::default()
        ),
        Err(Error::Protocol(Failure::Update(_)))
    ));
    let row = NATIVE["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| {
            r["protocol"] == 6
                && r["same"] == false
                && r["kind"] == "normal"
                && r["mode"] == "initiator"
        })
        .unwrap();
    let signed = Decode::default()
        .signed(&hex::decode(row["signed"].as_str().unwrap()).unwrap())
        .unwrap();
    let mut limited = transactions::Config::primitives(&network);
    limited.signature_limits.max_encoded_bytes = 0;
    let limited = Verification {
        trees: &t,
        current: &context,
        config: &limited,
    };
    assert!(
        matches!(limited.authenticate(&signed, CreateSigners::Initiator), Err(Error::Authentication(CreateError::Authentication(e))) if matches!(*e, transactions::Error::Signature(transactions::SignatureError::ResourceLimit)))
    );
}

fn signed_by(transaction: &ae_tx::Transaction, signers: &[u8]) -> Signed {
    let mut payload = NetworkProfile::mainnet().signing_prefix(false);
    payload.extend(transaction.encode());
    SignedTransaction::new(
        transaction.clone(),
        signers.iter().map(|n| secret(*n).sign(&payload)).collect(),
    )
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

#[tokio::test]
async fn real_funding_exchange_orders_signatures_and_backend_acknowledgements() {
    let admission = Admission::new(4, 4);
    let router = Router::new(Default::default()).unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(4).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let responder = opening::Responder::listen(
        "127.0.0.1:0".parse().unwrap(),
        Initiator::Exact(secret(1).public_key().0),
        setup(false),
        &admission,
        &manager.handle(),
        &router,
        Default::default(),
    )
    .unwrap();
    let address = responder.local_addr();
    let (initiator, responder) = tokio::join!(
        opening::connect(
            address,
            key(9),
            setup(false),
            &admission,
            budget,
            Default::default(),
            deadline()
        ),
        responder.wait(|_| async { panic!("exact account") }, deadline())
    );
    let initiator = initiator.unwrap();
    let responder = responder.unwrap();
    let context = funding::Context {
        current_height: 50.into(),
        current_protocol: Protocol::Ceres,
        pinned_height: 48.into(),
        pinned_protocol: Protocol::Ceres,
        block_hash: key(48),
        minimum_miner_gas_price: 1_000_000.into(),
    };
    let request = initiator
        .create_request(
            &funding::Options::default(),
            &context,
            |_| Ok(funding::NextNonce::Basic(8.into())),
            funding::Limits::default(),
        )
        .unwrap();
    let transaction = request.transaction().transaction().clone();
    let mut opening = Some(initiator);
    let sender = opening.as_ref().unwrap().sender();
    assert!(matches!(
        Exchange::responder_retained(&mut opening),
        Err(Failure::WrongRole)
    ));
    assert!(opening.is_some() && sender.is_running());
    let mut initiator = Exchange::initiator_retained(&mut opening, request).unwrap();
    assert!(opening.is_none());
    assert!(matches!(
        Exchange::responder_retained(&mut opening),
        Err(Failure::WrongPhase)
    ));
    let mut opening = Some(responder);
    let mut responder = Exchange::responder_retained(&mut opening).unwrap();
    assert!(opening.is_none());
    let t = trees("basic");
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let current = ae_execution::Context::transaction(50, Protocol::Ceres);
    let verify = Verification {
        trees: &t,
        current: &current,
        config: &config,
    };
    initiator = initiator.with_transaction_limit(1);
    assert!(matches!(
        initiator.submit_signature(
            SignTag::Create,
            signed_by(&transaction, &[1]),
            &verify,
            deadline()
        ),
        Err(Error::Protocol(Failure::Capacity))
    ));
    assert_eq!(initiator.phase(), Phase::AwaitingSignature(SignTag::Create));
    initiator = initiator.with_transaction_limit(1 << 20);
    // Cancelling a suspended node read must keep the request and session; no
    // funding frame is posted until authentication has actually succeeded.
    assert!(
        timeout(
            Duration::from_millis(10),
            initiator.submit_signature_with(
                SignTag::Create,
                signed_by(&transaction, &[1]),
                |_, _| std::future::pending::<Result<(), ()>>(),
                deadline(),
            )
        )
        .await
        .is_err()
    );
    assert_eq!(initiator.phase(), Phase::AwaitingSignature(SignTag::Create));
    assert!(
        timeout(Duration::from_millis(10), responder.receive())
            .await
            .is_err()
    );
    assert!(matches!(
        initiator
            .submit_signature_with(
                SignTag::Create,
                signed_by(&transaction, &[1]),
                |_, _| async { Err("read failed") },
                deadline(),
            )
            .await,
        Err(AsyncError::Authentication("read failed"))
    ));
    assert_eq!(initiator.phase(), Phase::AwaitingSignature(SignTag::Create));
    assert!(
        initiator
            .submit_signature(
                SignTag::Create,
                signed_by(&transaction, &[]),
                &verify,
                deadline()
            )
            .is_err()
    );
    assert_eq!(initiator.sign_request().unwrap().0, SignTag::Create);
    let prepared = initiator
        .prepare_signature_with(
            SignTag::Create,
            signed_by(&transaction, &[1]),
            |signed, who| {
                let verify = &verify;
                async move { verify.authenticate(&signed, who).map_err(|_| ()) }
            },
        )
        .await
        .unwrap();
    assert_eq!(prepared.signed(), &signed_by(&transaction, &[1]));
    assert!(matches!(
        prepared.message(),
        Some(codec::Message::FundingCreated(_))
    ));
    drop(prepared);
    assert_eq!(initiator.phase(), Phase::AwaitingSignature(SignTag::Create));
    assert!(
        timeout(Duration::from_millis(10), responder.receive())
            .await
            .is_err()
    );
    assert!(
        initiator
            .submit_signature(
                SignTag::FundingCreated,
                signed_by(&transaction, &[1]),
                &verify,
                deadline()
            )
            .is_err()
    );
    initiator
        .submit_signature(
            SignTag::Create,
            signed_by(&transaction, &[1]),
            &verify,
            deadline(),
        )
        .unwrap();
    assert_eq!(initiator.phase(), Phase::HalfSigned);
    let received = timeout(Duration::from_secs(5), responder.receive())
        .await
        .unwrap()
        .unwrap();
    let codec::Message::FundingCreated(created) = received.message().unwrap() else {
        panic!("funding created")
    };
    assert!(
        timeout(
            Duration::from_millis(10),
            responder.receive_created_with(
                &created,
                |_| std::future::pending::<Result<(), ()>>(),
                Decode::default()
            )
        )
        .await
        .is_err()
    );
    assert_eq!(responder.phase(), Phase::AwaitingCreated);
    assert!(responder.pending().is_none() && responder.channel().is_none());
    let malformed = codec::Created {
        updates: vec![&[0xff]],
        ..created.clone()
    };
    assert!(matches!(
        responder
            .receive_created_with(
                &malformed,
                |_| async { Err("unexpected validation") },
                Decode::default()
            )
            .await,
        Err(AsyncError::Protocol(Failure::Update(_)))
    ));
    assert!(matches!(
        responder
            .receive_created_with(
                &created,
                |_| async { Err("pin read failed") },
                Decode::default()
            )
            .await,
        Err(AsyncError::Validation("pin read failed"))
    ));
    assert_eq!(responder.phase(), Phase::AwaitingCreated);
    responder
        .receive_created(
            &created,
            &verify,
            &pin_policy(),
            |_| block("valid"),
            Decode::default(),
        )
        .unwrap();
    assert_eq!(responder.channel(), initiator.channel());
    assert!(
        responder
            .submit_signature(
                SignTag::FundingCreated,
                signed_by(&transaction, &[1]),
                &verify,
                deadline()
            )
            .is_err()
    );
    assert_eq!(
        responder.phase(),
        Phase::AwaitingSignature(SignTag::FundingCreated)
    );
    responder
        .submit_signature(
            SignTag::FundingCreated,
            signed_by(&transaction, &[1, 2]),
            &verify,
            deadline(),
        )
        .unwrap();
    assert_eq!(responder.phase(), Phase::AwaitingWatch);
    assert!(responder.broadcast_accepted().is_err());
    assert!(initiator.watch_installed(deadline()).is_err());
    assert!(
        timeout(Duration::from_millis(25), initiator.receive())
            .await
            .is_err()
    );
    assert_eq!(admission.admitted().unwrap(), 2);
    assert_eq!(manager.snapshot().unwrap().owned_leases, 1);
    responder.watch_installed(deadline()).unwrap();
    assert_eq!(responder.phase(), Phase::AwaitingLocked);
    let received = timeout(Duration::from_secs(5), initiator.receive())
        .await
        .unwrap()
        .unwrap();
    let codec::Message::FundingSigned(ack) = received.message().unwrap() else {
        panic!("funding signed")
    };
    let reported_hash = key(99);
    let ack = codec::Signed {
        block_hash: &reported_hash,
        ..ack
    };
    initiator
        .receive_signed(&ack, &verify, Decode::default())
        .unwrap();
    assert_eq!(initiator.phase(), Phase::AwaitingBroadcast);
    assert!(initiator.watch_installed(deadline()).is_err());
    initiator.broadcast_accepted().unwrap();
    initiator.watch_installed(deadline()).unwrap();
    assert_eq!(initiator.phase(), Phase::AwaitingLocked);
    assert_eq!(initiator.pending().unwrap().block_hash(), &key(48));
    assert_eq!(
        initiator.pending().unwrap().signed(),
        responder.pending().unwrap().signed()
    );
    assert!(
        initiator
            .opening()
            .negotiation()
            .ledger()
            .latest_signed()
            .is_err()
    );
    assert!(
        responder
            .opening()
            .negotiation()
            .ledger()
            .latest_signed()
            .is_err()
    );
    let channel = initiator.channel().unwrap();
    let hash = initiator.pending().unwrap().signed().hash();
    assert!(matches!(
        initiator.check_locked(&key(9), &channel),
        Err(Failure::WrongPhase)
    ));
    assert!(
        !initiator
            .minimum_depth(channel, Hash256([0; 32]), deadline())
            .unwrap()
    );
    assert_eq!(initiator.phase(), Phase::AwaitingLocked);
    assert!(initiator.minimum_depth(channel, hash, deadline()).unwrap());
    assert_eq!(initiator.phase(), Phase::Signed);
    assert!(!initiator.minimum_depth(channel, hash, deadline()).unwrap());
    let native: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_funding_runtime.json"
    ))
    .unwrap();
    for row in native["locked"].as_array().unwrap() {
        let temporary = key(row["temporary"].as_u64().unwrap() as u8);
        let expected_channel = if row["channel"] == 8 {
            channel
        } else {
            key(10)
        };
        let result = match initiator.check_locked(&temporary, &expected_channel) {
            Ok(()) => "ok",
            Err(Failure::TemporaryId) => "temporary_channel_id_mismatch",
            Err(Failure::ChannelId) => "channel_id_mismatch",
            Err(error) => panic!("{error:?}"),
        };
        assert_eq!(result, row["result"].as_str().unwrap());
    }
    let early = responder.receive().await.unwrap();
    let codec::Message::FundingLocked {
        temporary_channel_id,
        channel_id,
    } = early.message().unwrap()
    else {
        panic!("funding lock");
    };
    assert!(matches!(
        responder.check_locked(temporary_channel_id, channel_id),
        Err(Failure::WrongPhase)
    ));
    assert!(responder.minimum_depth(channel, hash, deadline()).unwrap());
    let pinned = ae_execution::Context::transaction(48, Protocol::Ceres);
    let execution = channels::state::Execution {
        onchain: &t,
        context: &pinned,
        reserve: &7.into(),
        config: &config,
    };
    let before = responder.opening().negotiation().ledger_snapshot();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(10),
            responder.receive_locked_with(temporary_channel_id, channel_id, |_| {
                std::future::pending::<Result<channels::state::State, &str>>()
            })
        )
        .await
        .is_err()
    );
    assert!(matches!(
        responder
            .receive_locked_with(temporary_channel_id, channel_id, |_| async {
                Err("pinned state unavailable")
            })
            .await,
        Err(AsyncError::Execution("pinned state unavailable"))
    ));
    assert_eq!(responder.phase(), Phase::Signed);
    assert!(std::sync::Arc::ptr_eq(
        &before,
        &responder.opening().negotiation().ledger_snapshot()
    ));
    responder
        .receive_locked(temporary_channel_id, channel_id, &execution)
        .unwrap();
    let locked = initiator.receive().await.unwrap();
    let codec::Message::FundingLocked {
        temporary_channel_id,
        channel_id,
    } = locked.message().unwrap()
    else {
        panic!("funding lock");
    };
    initiator
        .receive_locked(temporary_channel_id, channel_id, &execution)
        .unwrap();
    for exchange in [&initiator, &responder] {
        assert_eq!(exchange.phase(), Phase::Open);
        let (round, signed) = exchange
            .opening()
            .negotiation()
            .ledger()
            .latest_signed()
            .unwrap();
        assert_eq!(round, 1.into());
        assert_eq!(signed.hash(), hash);
    }
    assert_eq!(
        initiator.opening().negotiation().ledger().hash(),
        responder.opening().negotiation().ledger().hash()
    );
    initiator.shutdown().await;
    responder.shutdown().await;
    manager.shutdown().await;
    assert_eq!(admission.admitted().unwrap(), 0);
}

#[test]
fn funding_decode_preserves_operational_limits_at_each_step() {
    let bytes = hex::decode(NATIVE["cases"][0]["signed"].as_str().unwrap()).unwrap();
    let temporary = key(9);
    let message = codec::Created {
        channel_id: &temporary,
        block_hash: &temporary,
        tx: &bytes,
        updates: vec![],
    };
    let mut decode = Decode::default();
    decode.transaction.max_total_bytes = 0;
    assert!(matches!(
        decode_created(&temporary, &message, decode),
        Err(Failure::Transaction(ae_tx::Error::ResourceLimit))
    ));
    let mut decode = Decode::default();
    decode.transaction.rlp.max_items = 0;
    assert!(matches!(decode_created(&temporary,&message,decode),
        Err(Failure::Transaction(e)) if e.is_operational()));
    let updated = codec::Created {
        updates: vec![&bytes],
        ..message
    };
    assert!(matches!(decode_created(&temporary,&updated,decode),
        Err(Failure::Update(e)) if e.is_operational()));
}
