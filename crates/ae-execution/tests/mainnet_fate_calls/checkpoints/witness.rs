use super::*;
use crate::historical_state::{open, roots};
use ae_state::oracles::Oracles;
use ae_tx::TransactionKind as Kind;
use ae_types::Hash256;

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
        Kind::ContractCreate | Kind::ContractCall | Kind::GaMeta | Kind::GaAttach => {
            incomplete.contracts = empty.contracts
        }
        Kind::OracleResponse => incomplete.oracles = empty.oracles,
        Kind::NamePreclaim | Kind::NameClaim | Kind::NameTransfer | Kind::NameRevoke => {
            incomplete.names = empty.names
        }
        // The first channel opens against an empty tree. In that case
        // it is the funding account read that can be unavailable.
        Kind::ChannelCreate if before.0.channels.is_none() => incomplete.accounts = empty.accounts,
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

pub(super) fn replay(case: &J, check_subject: fn(&Trees, &J, &J)) -> Kind {
    replay_checked(case, check_subject, |_, _, _, _, _| {})
}

pub(super) fn replay_checked(
    case: &J,
    check_subject: fn(&Trees, &J, &J),
    inspect: impl FnOnce(
        &Trees,
        &Context,
        &transactions::Config<'_>,
        &[SignedTransaction<Transaction>],
        &J,
    ),
) -> Kind {
    replay_in(case, &DATA["profiles"][0], None, check_subject, inspect).0
}

pub(super) fn replay_in(
    case: &J,
    profile: &J,
    carried: Option<Oracles>,
    check_subject: fn(&Trees, &J, &J),
    inspect: impl FnOnce(
        &Trees,
        &Context,
        &transactions::Config<'_>,
        &[SignedTransaction<Transaction>],
        &J,
    ),
) -> (Kind, Oracles) {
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
    if let Some(oracles) = carried {
        assert_eq!(oracles.root_hash(), state.oracles.root_hash());
        assert_eq!(oracles.cache_root_hash(), state.oracles.cache_root_hash());
        state.oracles = oracles;
    }
    check_subject(&state, step, &step["before"]);
    with_config(&row, profile, |ctx, cfg| {
        check_missing(&state, &signed, index, ctx, &cfg);
        inspect(&state, ctx, &cfg, &signed, step);
        execute_step(&mut state, ctx, &cfg, &signed, step, fees, roots);
    });
    let (committed, names, oracles) = roots(&state);
    assert_eq!(committed.hash().0, m.common.state_hash);
    let cache = |v: &J| (!v.is_null()).then(|| Hash256(key(v)));
    if let Some(contracts) = step.get("contracts") {
        assert_eq!(committed.contracts, cache(contracts));
    }
    assert_eq!(names, cache(&step["expiry"][0]));
    assert_eq!(oracles, cache(&step["expiry"][1]));
    check_subject(&state, step, &step["after"]);
    (signed[index].transaction().view().kind(), state.oracles)
}
