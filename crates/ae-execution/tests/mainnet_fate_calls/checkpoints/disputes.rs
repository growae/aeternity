use super::*;
use crate::historical_state::{open, roots};
use ae_tx::TransactionKind as Kind;
use ae_types::Hash256;

static CASES: LazyLock<Vec<J>> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../fixtures/roma_fortuna.json")).unwrap()
});

fn check_subject(state: &Trees, step: &J, expected: &J) {
    if let Some(id) = step.get("channel") {
        let channel = state.channels.lookup(key(id)).unwrap();
        if expected.is_null() {
            assert!(channel.is_none());
            return;
        }
        let value = channel.unwrap();
        assert_eq!(value.serialize().unwrap(), bytes(&expected["bytes"]));
        assert_eq!(value.round, number(&expected["round"]));
        assert_eq!(value.solo_round, number(&expected["solo"]));
        assert_eq!(value.locked_until, number(&expected["locked"]));
    } else {
        let account = state
            .accounts
            .lookup(AccountPublicKey(key(&step["account"])))
            .unwrap()
            .unwrap();
        assert_eq!(account.serialize().unwrap(), bytes(&expected["bytes"]));
        assert_eq!(
            account.authorization().is_some(),
            expected["type"] == "generalized"
        );
    }
}

// A missing trie must stop the entire batch even if the missing read is
// inside authentication or follows transactions accepted in candidate mode.
fn check_missing(
    state: &Trees,
    signed: &[SignedTransaction<Transaction>],
    index: usize,
    ctx: &Context,
    cfg: &transactions::Config<'_>,
) {
    let before = roots(state);
    let mut incomplete = state.clone();
    let empty = Trees::<ae_trie::MemoryStore, ae_trie::MemoryStore>::from_roots_lazy(
        &before.0,
        before.1,
        before.2,
        ae_trie::MemoryStore::default(),
    );
    match signed[index].transaction().view().kind() {
        Kind::GaMeta | Kind::GaAttach => incomplete.contracts = empty.contracts,
        _ => incomplete.channels = empty.channels,
    }
    for mode in [batch::Mode::Strict, batch::Mode::SkipInvalid] {
        let options = batch::Options {
            mode,
            ..Default::default()
        };
        let err = batch::apply(signed, &mut incomplete, ctx, cfg, &options).unwrap_err();
        assert_eq!(err.index, index);
        assert!(err.failure.is_operational());
        assert_eq!(roots(&incomplete), before);
    }
}

fn replay(case: &J) -> Kind {
    let step = &case["step"];
    let mut row = case["context"].clone();
    let decode = |v: &J| Header::decode(&bytes(v), HeaderMode::ProofOfWork).unwrap();
    let opening = decode(&case["opening_key"]);
    let key_hash = opening.hash().unwrap().0;
    let Header::Key(k) = &opening else {
        panic!("expected key block")
    };
    assert_eq!(key_hash, key(&row["key_hash"]));
    assert_eq!(k.beneficiary, key(&row["beneficiary"]));
    assert_eq!(k.common.height, row["height"].as_u64().unwrap());
    assert_eq!(
        u64::from(k.common.version),
        row["protocol"].as_u64().unwrap()
    );
    let previous = case.get("parent").map(decode);
    let parent = previous.as_ref().unwrap_or(&opening);
    if matches!(parent, Header::Micro(_)) {
        assert_eq!(parent.common().previous_key_hash, key_hash);
    }
    let Header::Micro(m) = decode(&step["header"]) else {
        panic!("expected microblock")
    };
    assert_eq!(m.common.previous_hash, parent.hash().unwrap().0);
    assert_eq!(m.common.previous_key_hash, key_hash);
    assert_eq!(m.common.height, k.common.height);
    assert_eq!(m.common.version, k.common.version);
    row["time"] = json!(m.time);
    let signed = decode_body(step, &m);
    let index = step["index"].as_u64().unwrap() as usize;
    if signed[index].transaction().view().kind() == Kind::GaMeta {
        let tx = signed[index].transaction();
        assert_eq!(tx.layers().len(), 1);
        assert_eq!(tx.leaf().kind(), Kind::Spend);
        // A failed inner spend still pays for authentication. Only a
        // successful transfer contributes the additional spend fee.
        let outer = signed.iter().fold(Unsigned::from(0_u64), |sum, s| {
            sum.add(s.transaction().view().fee())
        });
        let total = if step["call"]["return_type"] == "ok" {
            outer.add(tx.leaf().fee())
        } else {
            outer
        };
        assert_eq!(number(&step["fees"]), total);
    }
    let fees = case["prior_fees"].as_u64().unwrap();
    let mut state = open(case, parent.common().state_hash);
    check_subject(&state, step, &step["before"]);
    with_config(&row, &DATA["profiles"][0], |ctx, cfg| {
        check_missing(&state, &signed, index, ctx, &cfg);
        execute_step(&mut state, ctx, &cfg, &signed, step, fees, roots);
    });
    let (committed, names, oracles) = roots(&state);
    assert_eq!(committed.hash().0, m.common.state_hash);
    let cache = |v: &J| (!v.is_null()).then(|| Hash256(key(v)));
    assert_eq!(names, cache(&step["expiry"][0]));
    assert_eq!(oracles, cache(&step["expiry"][1]));
    check_subject(&state, step, &step["after"]);
    signed[index].transaction().view().kind()
}

#[test]
fn roma_channel_disputes_include_a_failed_call_that_advances_the_solo_round() {
    use Kind::*;
    let channels = CASES.iter().filter(|c| c["context"]["protocol"] == 1);
    let kinds = channels
        .map(|case| {
            let kind = replay(case);
            let step = &case["step"];
            match kind {
                ChannelForceProgress => {
                    assert_eq!(step["call"]["return_type"], "error");
                    assert_eq!(step["after"]["solo"], 201);
                }
                ChannelSettle => assert!(step["after"].is_null()),
                ChannelSlash => {
                    assert!(number(&step["after"]["round"]) > number(&step["before"]["round"]))
                }
                _ => {}
            }
            kind
        })
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        [
            ChannelSnapshotSolo,
            ChannelCloseSolo,
            ChannelCloseSolo,
            ChannelSlash,
            ChannelSettle,
            ChannelForceProgress,
            ChannelCloseSolo,
            ChannelSettle
        ]
    );
}

#[test]
fn fortuna_attach_and_authorized_spends_include_two_inner_failures() {
    let mut counts = (0, 0, 0);
    for case in CASES.iter().filter(|c| c["context"]["protocol"] == 3) {
        let step = &case["step"];
        match replay(case) {
            Kind::GaAttach => {
                assert_eq!(step["before"]["type"], "basic");
                assert_eq!(step["call"]["gas_used"], 193);
                counts.0 += 1;
            }
            Kind::GaMeta => {
                assert_eq!(step["call"]["gas_used"], 169);
                if step["call"]["return_type"] == "error" {
                    counts.2 += 1;
                } else {
                    assert_eq!(step["call"]["return_type"], "ok");
                    counts.1 += 1;
                }
            }
            k => panic!("unexpected transaction {k:?}"),
        }
        assert_eq!(step["after"]["type"], "generalized");
    }
    assert_eq!(counts, (2, 3, 2));
}
