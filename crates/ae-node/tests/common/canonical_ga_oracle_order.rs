// Recombine two adjacent height-385 envelopes on a detached, reopened Ceres state.
// The original blocks each contained one transaction. Neither reads the timestamp.
use super::*;
use ae_execution::transactions::batch;

// Pre-Arcus GA gas counts the full meta and the inner bytes. Each query
// lives for four blocks (one unit of state gas), each auth uses 2,326.
const SPONSORED: u64 = 3_000 + 20 * (214 - 160) + 75_000 + 2_326 + 20 * 160 + 15_000 + 20 * 90 + 1;
const DIRECT: u64 = 75_000 + 2_326 + 20 * 158 + 15_000 + 20 * 88 + 1;
const TOTAL: u64 = SPONSORED + DIRECT;

pub(super) fn check(
    db: &ae_storage::Database,
    execution: &transactions::owned::Owned,
    fixture: &J,
) {
    let view = db.view().unwrap();
    let status = view.status();
    let cursor = db.events().cursor();
    let data = &fixture["ga_oracles"];
    let rows = data["blocks"].as_array().unwrap();
    let stages = data["stages"].as_array().unwrap();
    let named = |label: &str| stages.iter().find(|s| s["label"] == label).unwrap();
    let [before, sponsored, direct] =
        ["ga_extend", "sponsored_unanswered", "direct_unanswered"].map(named);
    let [from, first, both] =
        [before, sponsored, direct].map(|s| view.require_record(hash(&s["hash"])).unwrap().roots);
    let [a, b] = [16, 17].map(|i| {
        let Block::Micro(micro) = block(&rows[i]) else {
            panic!("expected micro")
        };
        assert_eq!(micro.transactions.len(), 1);
        assert_eq!(micro.header.common.height, 385);
        assert_eq!(
            Protocol::try_from(micro.header.common.version).unwrap(),
            Protocol::Ceres
        );
        micro
    });
    let common = &a.header.common;
    assert_eq!(common.previous_hash, hash(&before["hash"]).0);
    assert_eq!(b.header.common.previous_hash, hash(&sponsored["hash"]).0);
    assert_eq!(b.header.common.previous_key_hash, common.previous_key_hash);
    let ae_codec::headers::Header::Key(key) = view
        .require_header(Hash256(common.previous_key_hash))
        .unwrap()
    else {
        panic!("expected key")
    };
    let pair = [a.transactions[0].clone(), b.transactions[0].clone()];
    execution.with_config(|base| {
        let template = base.fate.unwrap();
        let mut environment = template.environment.clone();
        environment.key_hash = common.previous_key_hash;
        environment.beneficiary = key.beneficiary;
        environment.difficulty = BigInt::from(ae_consensus::on_demand::TAG);
        environment.timestamp = a.header.time.into();
        let fate = ae_execution::contracts::fate::Config {
            environment: &environment,
            ..template.with_control(None)
        };
        let config = transactions::Config {
            fate: Some(&fate),
            ..*base
        };
        let context = ae_execution::Context::transaction(common.height, Protocol::Ceres);
        let mut all = from
            .load(Overlay::new(
                view.source().clone(),
                OverlayLimits {
                    nodes: 10_000,
                    bytes: 16 * 1024 * 1024,
                },
            ))
            .unwrap();
        let mut prefix = all.clone();
        let fees = integer(&rows[15]["fees"]);

        // A strict micro must also discard the first auth, escrow and payer nonce.
        let err = batch::apply_micro(
            &pair,
            &mut all,
            &context,
            &config,
            (TOTAL - 1).into(),
            fees.clone(),
        )
        .unwrap_err();
        assert_eq!(err.index, 1);
        assert!(matches!(err.failure, batch::Failure::GasLimitExceeded));
        assert_eq!(Roots::of(&all), from);

        let selected = batch::apply(
            &pair,
            &mut prefix,
            &context,
            &config,
            &batch::Options {
                mode: batch::Mode::SkipInvalid,
                ..batch::Options::strict_block((TOTAL - 1).into())
            },
        )
        .unwrap();
        assert!(matches!(selected.accepted.as_slice(), [(0, _)]));
        assert!(matches!(
            selected.rejected.as_slice(),
            [(
                1,
                batch::Rejection::Failure(batch::Failure::GasLimitExceeded)
            )]
        ));
        assert_eq!(selected.remaining_gas, Some((DIRECT - 1).into()));
        assert_eq!(Roots::of(&prefix), first);
        account(&prefix, &sponsored["owner"]);
        account(&prefix, &sponsored["sponsor"]);

        let exact =
            batch::apply_micro(&pair, &mut all, &context, &config, TOTAL.into(), fees).unwrap();
        assert_eq!(exact.fees, integer(&rows[17]["fees"]));
        let receipt = exact.transactions;
        assert!(matches!(receipt.accepted.as_slice(), [(0, _), (1, _)]));
        assert!(receipt.rejected.is_empty());
        assert_eq!(receipt.remaining_gas, Some(0.into()));
        assert_eq!(Roots::of(&all), both);
        account(&all, &direct["owner"]);
        account(&all, &direct["sponsor"]);
        let events = receipt
            .events
            .strip_prefix(selected.events.as_slice())
            .unwrap();
        let owner = AccountPublicKey(hash(&direct["owner"]["public"]).0);
        let sponsor = AccountPublicKey(hash(&sponsored["sponsor"]["public"]).0);
        // Original insertion order, including the auth gas reserve and refund.
        assert_eq!(
            deltas(&selected.events, pair[0].hash(), TransactionKind::PayingFor),
            [
                (sponsor, -1_000_000_000_000, "Chain.fee"),
                (sponsor, -1_050_000_000_000, "Chain.fee"),
                (sponsor, 47_674_000_000, "Chain.refund"),
                (owner, -1_000, "Chain.fee"),
                (sponsor, -1_000_000_000_000, "Chain.fee"),
            ]
        );
        assert_eq!(
            deltas(events, pair[1].hash(), TransactionKind::OracleQuery),
            [
                (owner, -1_050_000_000_000, "GA.amount"),
                (owner, 47_674_000_000, "Chain.refund"),
                (owner, -1_000_000_001_000, "Chain.fee"),
            ]
        );

        // These are internal prune events. Key insertion discards the prune
        // environment. Only the GA sender recovers escrow, even with a payer.
        let refund = ae_execution::Event::OracleRefund {
            account: owner,
            amount: 1_000.into(),
        };
        let ids = [3usize, 4].map(|i| hash(&direct["queries"][i]["id"]).0);
        for row in &rows[18..=22] {
            let height = row["height"].as_u64().unwrap();
            let expired = height == 390;
            let reference = view.require_record(hash(&row["hash"])).unwrap().roots;
            for (trees, count) in [(&mut prefix, 1), (&mut all, 2)] {
                let changes =
                    ae_execution::oracles::prune(&mut trees.accounts, &mut trees.oracles, height)
                        .unwrap();
                assert_eq!(
                    changes,
                    vec![refund.clone(); if expired { count } else { 0 }]
                );
                for (index, id) in ids.iter().enumerate() {
                    assert_eq!(
                        trees.oracles.query(owner.0, *id).unwrap().is_some(),
                        !expired && index < count
                    );
                }
                let agrees = count == 2 || expired;
                assert_eq!(trees.oracles.root_hash() == reference.state.oracles, agrees);
                assert_eq!(trees.oracles.cache_root_hash() == reference.oracles, agrees);
                account(trees, &sponsored["sponsor"]);
            }
            account(
                &prefix,
                if expired {
                    &before["owner"]
                } else {
                    &sponsored["owner"]
                },
            );
            account(
                &all,
                if expired {
                    &named("height_390")["owner"]
                } else {
                    &direct["owner"]
                },
            );
        }
    });
    assert_eq!(db.view().unwrap().status(), status);
    assert_eq!(db.events().cursor(), cursor);
}

fn deltas(
    events: &[batch::Event],
    tx: Hash256,
    kind: TransactionKind,
) -> Vec<(AccountPublicKey, i64, &'static str)> {
    events
        .iter()
        .map(|event| {
            assert_eq!(event.transaction_hash, tx);
            assert_eq!(event.transaction_type, kind);
            let (account, amount, debit, info) = match &event.value {
                transactions::Event::Primitive(ae_execution::Event::FeeDebit {
                    account,
                    amount,
                }) => (*account, amount, true, "Chain.fee"),
                transactions::Event::Contract(ae_execution::contracts::Event::Delta {
                    account,
                    amount,
                    debit,
                    info,
                }) => (*account, amount, *debit, *info),
                other => panic!("unexpected query event {other:?}"),
            };
            let n = i64::try_from(amount.to_u64().unwrap()).unwrap();
            (account, if debit { -n } else { n }, info)
        })
        .collect()
}
