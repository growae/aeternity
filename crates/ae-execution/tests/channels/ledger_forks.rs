use super::*;
use std::collections::BTreeMap;

fn balance(trees: &Trees, peer: u8) -> u64 {
    let mut key = [0; 32];
    key[31] = peer;
    trees
        .accounts
        .lookup(AccountPublicKey(key))
        .unwrap()
        .unwrap()
        .balance()
        .to_u64()
        .unwrap()
}

fn funds(trees: &Trees, channel: [u8; 32]) -> u64 {
    // The zero account holds any residual value locked at settlement.
    let held = trees
        .channels
        .lookup(channel)
        .unwrap()
        .map_or(0, |c| c.channel_amount.to_u64().unwrap());
    held + balance(trees, 0) + balance(trees, 1) + balance(trees, 2)
}

#[test]
fn carried_channels_match_original_fees_locks_and_settlement_at_mainnet_forks() {
    let cases = unpack(include_str!("ledger_forks.json"));
    let cases = cases.as_array().unwrap();
    let network = NetworkProfile::mainnet();
    let config = Config::primitives(&network);
    let forks = [47_800u64, 90_800, 161_150, 441_444, 941_700];
    assert_eq!(cases.len(), forks.len());
    let mut counts = (0, 0);
    for (case, fork) in cases.iter().zip(forks) {
        assert_eq!(case["activation"], fork);
        let channel: [u8; 32] = bytes(&case["channel"]).try_into().unwrap();
        let rows = case["steps"].as_array().unwrap();
        assert_eq!(rows.len(), 15);
        // Fork an earlier Rust state for each alternative. Never reinstall a
        // reference post-state as the input for the next operation.
        let mut versions = BTreeMap::from([("initial", initial(case))]);
        let mut wires = BTreeMap::new();
        for row in rows {
            let label = row["name"].as_str().unwrap();
            let parent = row["parent"].as_str().unwrap();
            let mut trees = versions[parent].clone();
            let before = trees.roots();
            assert_eq!(bin(before.hash().0), row["pre_root"], "{fork} {label}");
            let height = row["height"].as_u64().unwrap();
            let protocol = network.protocol_at(height).unwrap();
            assert_eq!(
                protocol,
                Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap()
            );
            let raw = bytes(&row["wire"]);
            let tx = SignedTransaction::<Transaction>::decode(&raw).unwrap();
            assert_eq!(tx.encode(), raw);
            assert!(wires.insert(label, raw).is_none());
            let context = Context::transaction(height, protocol);
            let result = transactions::process_with_signed_source(
                tx.transaction(),
                &mut trees,
                &context,
                &config,
                Some(&tx),
            );
            let rejection = match label {
                "cheap_before" | "cheap_at_fork" if protocol >= Protocol::Minerva => {
                    Some("too_low_fee")
                }
                "mutual_before" | "mutual_at_fork" if protocol < Protocol::Lima => {
                    Some("channel_not_active")
                }
                "settle_early" => Some("channel_not_closed"),
                "settle_expired" => Some("ttl_expired"),
                _ => None,
            };
            assert_eq!(row["rejected"].as_str(), rejection, "{fork} {label}");
            if let Some(reason) = rejection {
                let Err(error) = result else {
                    panic!("accepted {fork} {label}")
                };
                assert_eq!(trees.roots(), before, "rollback {fork} {label}");
                assert_eq!(
                    captured_error(&error),
                    json!({"kind":"ok","value":tuple(vec![atom("error"),atom(reason)])}),
                    "{fork} {label}"
                );
                counts.1 += 1;
                continue;
            }
            let receipt = result.unwrap_or_else(|e| panic!("{fork} {label} {e:?}"));
            let actual = normalize(&snapshot(&trees, &receipt, Some(&tx)));
            if let Some(d) = difference(&actual, &normalize(&row["snapshot"]), "") {
                panic!("{fork} {label} {d}");
            }
            assert_eq!(number(&receipt.gas), row["gas"]);
            let fee = tx.transaction().view().fee().to_u64().unwrap();
            assert_eq!(
                funds(&versions[parent], channel),
                funds(&trees, channel) + fee,
                "conservation {fork} {label}"
            );
            let current = trees.channels.lookup(channel).unwrap();
            if label.starts_with("mutual_") || label.starts_with("settle_") {
                assert!(current.is_none());
                let locked = match label {
                    "mutual_before" | "mutual_at_fork" => 250_000_000_000,
                    "settle_after_withdraw" => 0,
                    _ => 500_000_000_000,
                };
                assert_eq!(balance(&trees, 0), 13 + locked);
            } else {
                let c = current.unwrap();
                // A fork does not reserialize an existing channel into the new
                // creation format. Both post-fork branches keep its old version.
                assert_eq!(
                    c.object_version,
                    match fork {
                        47_800 | 90_800 => 1,
                        161_150 | 441_444 => 2,
                        _ => 3,
                    }
                );
                if label == "solo" || label == "solo_after_withdraw" {
                    assert!(!c.is_solo_closed(&(height + 1).into()));
                    assert!(c.is_solo_closed(&(height + 2).into()));
                    assert_eq!(c.initiator_amount, 3_000_000_000_123u64.into());
                    assert_eq!(c.responder_amount, 3_999_999_999_877u64.into());
                } else {
                    assert!(c.is_active());
                }
            }
            assert!(versions.insert(label, trees).is_none());
            counts.0 += 1;
        }
        // Same parent state and bytes on either side of each decision.
        for (a, b) in [
            ("cheap_before", "cheap_at_fork"),
            ("mutual_before", "mutual_at_fork"),
            ("settle_early", "settle_exact"),
            ("settle_exact", "settle_expired"),
        ] {
            assert_eq!(wires[a], wires[b]);
        }
        assert_eq!(
            versions["settle_exact"].roots(),
            versions["settle_late"].roots()
        );
        assert_ne!(
            versions["settle_exact"].roots(),
            versions["settle_other_peer"].roots()
        );
    }
    assert_eq!(counts, (51, 24));
}
