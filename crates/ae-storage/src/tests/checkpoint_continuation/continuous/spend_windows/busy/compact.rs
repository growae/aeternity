use super::*;
use ae_execution::{Context, transactions::batch};
use ae_tx::{TransactionKind, TransactionLeaf};

mod claims;
mod distribution;
mod subsidy;

fn index(v: &J) -> usize {
    usize::try_from(v.as_u64().unwrap()).unwrap()
}

pub(super) fn actions(events: &J, row: usize) -> &[J] {
    events
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["row"] == row)
        .map_or(&[], |e| e["channels"].as_array().unwrap().as_slice())
}

pub(super) fn kind(events: &J, row: usize, position: usize) -> Option<TransactionKind> {
    actions(events, row)
        .iter()
        .find(|e| e["index"] == position)
        // Older samples only create and mutually close channels. Updates
        // and settlements carry the original transaction kind as well.
        .map(|e| {
            match (
                e["before"].is_null(),
                e["after"].is_null(),
                e["kind"].as_str(),
            ) {
                (true, false, None | Some("ChannelCreateTx")) => ChannelCreate,
                (false, true, None | Some("ChannelCloseMutualTx")) => ChannelCloseMutual,
                (false, true, Some("ChannelSettleTx")) => ChannelSettle,
                (false, false, Some("ChannelWithdrawTx")) => ChannelWithdraw,
                (false, false, Some("ChannelDepositTx")) => ChannelDeposit,
                (false, false, Some("ChannelSnapshotSoloTx")) => ChannelSnapshotSolo,
                (false, false, Some("ChannelCloseSoloTx")) => ChannelCloseSolo,
                (false, false, Some("ChannelSlashTx")) => ChannelSlash,
                (false, false, Some("ChannelForceProgressTx")) => ChannelForceProgress,
                _ => panic!("unexpected channel operation at row {row}"),
            }
        })
}

type Leaves = Vec<(Vec<u8>, Vec<u8>)>;
pub(super) fn transition(events: &J, row: usize, before: Leaves, after: Leaves) {
    let mut leaves = BTreeMap::from_iter(before);
    for action in actions(events, row) {
        seed::Checked::apply_channel_change(&mut leaves, action);
    }
    assert_eq!(leaves.into_iter().collect::<Vec<_>>(), after);
}

// The larger batches pin only the accounts touched by the next
// transaction, including a null preimage for a newly funded recipient.
fn check_images<S: ae_trie::NodeReader>(
    accounts: &ae_state::accounts::Accounts<S>,
    changes: &J,
    side: &str,
) {
    for image in changes.as_array().unwrap() {
        let key = AccountPublicKey(hash(&image["key"]).0);
        let stored = accounts
            .lookup(key)
            .unwrap()
            .map(|a| a.serialize().unwrap());
        let expected = &image[side];
        assert_eq!(stored, (!expected.is_null()).then(|| bytes(expected)));
    }
}

// Re-execute every prefix from the authentic parent. The committed
// states supply the two endpoints. Only intermediate roots need extra
// storage, e.g. the payment before the close in micro 11690-25.
fn prefixes(
    view: &repo::View<Snapshot<'_>>,
    micro: &ae_chain::block::MicroBlock,
    event: &J,
    before: &J,
    after: &J,
) {
    let parent = hash(&before["hash"]);
    assert_eq!(micro.header.common.previous_hash, parent.0);
    let original = view.trees(parent, Default::default()).unwrap();
    assert_eq!(Roots::of(&original), roots(before));
    let context = Context::transaction(micro.header.common.height, ae_protocol::Protocol::Roma);
    // At 17011-43 two claims enclose a self-payment. Inspect the
    // serialized payer and locked account after each individual step.
    let images = event["images"].as_array();
    if let Some(images) = images {
        assert_eq!(images.len(), micro.transactions.len() + 1);
        for image in images[0].as_array().unwrap() {
            account(&original.accounts, &image["key"], image);
        }
    }
    let changes = event["changes"].as_array();
    if let Some(steps) = changes {
        assert_eq!(steps.len(), micro.transactions.len());
        check_images(&original.accounts, &steps[0], "before");
    }
    let intermediate = event["intermediate"].as_array().unwrap();
    assert_eq!(intermediate.len() + 1, micro.transactions.len());
    execution::configured(|config| {
        let mut fees = Unsigned::from(0u64);
        // Some microblocks contain several adjacent payments with deadlines.
        // Preserve the preceding state only when the following step needs it.
        let mut deadlines = event
            .get("ttl")
            .into_iter()
            .chain(event["deadlines"].as_array().into_iter().flatten())
            .peekable();
        let mut previous = None;
        for (i, expected) in intermediate.iter().chain([after]).enumerate() {
            fees = fees.add(micro.transactions[i].transaction().view().fee());
            let mut state = original.clone();
            let receipt = batch::apply_micro(
                &micro.transactions[..=i],
                &mut state,
                &context,
                config,
                execution::rules().admission.configured_gas_limit,
                0.into(),
            )
            .unwrap();
            assert_eq!(
                receipt.fees,
                num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, fees.as_bytes())
            );
            // A spend changes only the account root. Preserve the other
            // seven original roots, including both independent expiry tries.
            let expected_roots = if let Some(accounts) = expected.get("spend_root") {
                let mut parent = roots(before);
                parent.state.accounts = Some(hash(accounts));
                parent
            } else if let Some(step) = expected.get("name_step") {
                // A claim changes the accounts, names and name expiry
                // tries. Subsequent payments inherit the two new name roots.
                let [accounts, names, expiry] = step.as_array().unwrap().as_slice() else {
                    panic!("expected three name-prefix roots")
                };
                let mut parent = roots(before);
                parent.state.accounts = Some(hash(accounts));
                parent.state.names = Some(hash(names));
                parent.names = Some(hash(expiry));
                parent
            } else {
                roots(expected)
            };
            assert_eq!(Roots::of(&state), expected_roots);
            assert_eq!(state.roots().hash(), hash(&expected["state"]));
            if let Some(steps) = changes {
                check_images(&state.accounts, &steps[i], "after");
                if let Some(following) = steps.get(i + 1) {
                    check_images(&state.accounts, following, "before");
                }
            }
            // Vary only the height, keeping the payment's actual input.
            // Index zero starts from the canonical parent, including when
            // this is the only transaction in the microblock.
            if let Some(probe) = deadlines.next_if(|p| i == index(&p["position"])) {
                assert_eq!(previous.is_some(), i > 0);
                let payment = &micro.transactions[i];
                let TransactionLeaf::Spend(tx) = payment.transaction().leaf() else {
                    panic!()
                };
                let ttl = probe["height"].as_u64().unwrap();
                assert_eq!(tx.ttl(), &ttl.into());
                let mut input = previous.take().unwrap_or_else(|| original.clone());
                let prior_roots = Roots::of(&input);
                let mut exact = input.clone();
                let apply = |height, candidate: &mut _| {
                    batch::apply_micro(
                        std::slice::from_ref(payment),
                        candidate,
                        &Context::transaction(height, ae_protocol::Protocol::Roma),
                        config,
                        execution::rules().admission.configured_gas_limit,
                        0.into(),
                    )
                };
                let receipt = apply(ttl, &mut exact).unwrap();
                assert_eq!(Roots::of(&exact), expected_roots);
                assert_eq!(
                    receipt.fees,
                    num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, tx.fee().as_bytes())
                );
                let error = apply(ttl + 1, &mut input).err().unwrap();
                assert_eq!(error.index, 0);
                assert!(matches!(error.failure,batch::Failure::Transaction(cause)
                    if matches!(*cause, ae_execution::transactions::Error::Primitive(ae_execution::Error::TtlExpired))));
                assert_eq!(Roots::of(&input), prior_roots);
            }
            if let Some(images) = images {
                for image in images[i + 1].as_array().unwrap() {
                    account(&state.accounts, &image["key"], image);
                }
            }
            if deadlines
                .peek()
                .is_some_and(|p| i + 1 == index(&p["position"]))
            {
                previous = Some(state);
            }
        }
        assert!(
            deadlines.next().is_none(),
            "missing or unordered deadline position"
        );
    });
}

// Check both generation traversal directions against the independently
// ordered header hashes. A rollback can end inside a generation or leave
// its micros stored off chain. Only the canonical prefix may be served.
fn ordered_generation(view: &repo::View<Snapshot<'_>>, rows: &[J], canonical: usize, sample: &J) {
    use ae_chain::repository::serving::{Limits, generation_summary};
    let key = index(&sample["key"]);
    let next = index(&sample["next"]);
    if key >= canonical {
        return;
    }
    let first = key + 1;
    let visible = &rows[first..next.min(canonical)];
    let expected: Vec<_> = visible.iter().map(|row| hash(&row["hash"])).collect();
    let limits = Limits {
        items: expected.len() + 1,
        bytes: 8 * 1024 * 1024,
    };
    let read = |i: usize, forward| {
        generation_summary(view, hash(&rows[i]["hash"]), forward, limits)
            .unwrap()
            .unwrap()
    };
    let forward = read(key, true);
    assert_eq!(forward.micros, expected);
    if next < canonical {
        let backward = read(next, false);
        assert_eq!(backward.micros, expected);
    }
    // At 17557 payments occur among preclaims. Match every full block,
    // including the transition from microblock index 255 to 256.
    if let Some(count) = sample.get("mixed_transactions") {
        let mut transactions = 0;
        for (id, row) in expected.into_iter().zip(visible) {
            let block = view.require_block(id).unwrap();
            assert_eq!(block.encode().unwrap(), bytes(&row["block"]));
            let Block::Micro(m) = block else { panic!() };
            transactions += m.transactions.len();
        }
        if next < canonical {
            assert_eq!(transactions, index(count));
        }
        return;
    }
    // Check transaction ordering as well as header order. In generation
    // 17365 the first micro contains 22 preclaims, then one per micro.
    let mut nonce = sample["first_nonce"].as_u64().unwrap();
    let owner = hash(&sample["owner"]).0;
    for id in expected {
        let Block::Micro(m) = view.require_block(id).unwrap() else {
            panic!()
        };
        for signed in &m.transactions {
            let TransactionLeaf::Name(tx) = signed.transaction().leaf() else {
                panic!()
            };
            assert!(matches!(
                tx.operation(),
                ae_tx::NameOperation::Preclaim { .. }
            ));
            assert_eq!(tx.account().0, owner);
            assert_eq!(tx.nonce(), &nonce.into());
            assert_eq!(tx.ttl(), &number(&sample["ttl"]));
            nonce += 1;
        }
    }
    if next < canonical {
        assert_eq!(sample["last_nonce"], nonce - 1);
    }
}

fn account_change<'a>(row: &'a J, key: &J) -> &'a J {
    row["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["key"] == *key)
        .unwrap()
}

// In 22 microblocks at 17486 and 17488, 99 distinct senders credit
// the same account. Other recipients and name operations are interleaved.
fn shared_credits(blocks: &[Block], rows: &[J], sample: &J) {
    let key = &sample["key"];
    let recipient = hash(key).0;
    let mut senders = BTreeSet::new();
    let mut total = Unsigned::from(0u64);
    let mut fees = Unsigned::from(0u64);
    for i in sample["rows"].as_array().unwrap().iter().map(index) {
        let Block::Micro(m) = &blocks[i] else {
            panic!()
        };
        let mut credited = Unsigned::from(0u64);
        for signed in &m.transactions {
            if let TransactionLeaf::Spend(tx) = signed.transaction().leaf()
                && tx.recipient().value == recipient
            {
                assert!(senders.insert(tx.sender().0));
                assert!(matches!(tx.ttl().to_u64().unwrap(), 17496 | 17497));
                credited = credited.add(tx.amount());
                fees = fees.add(tx.fee());
            }
        }
        assert_ne!(credited, Unsigned::from(0u64));
        let change = account_change(&rows[i], key);
        assert_eq!(change["before"]["nonce"], sample["nonce"]);
        assert_eq!(change["after_state"]["nonce"], sample["nonce"]);
        assert_eq!(
            number(&change["before"]["balance"]).add(&credited),
            number(&change["after_state"]["balance"])
        );
        total = total.add(&credited);
    }
    assert_eq!(senders.len(), index(&sample["senders"]));
    assert_eq!(total, number(&sample["amount"]));
    assert_eq!(fees, number(&sample["fees"]));
}

// A height rollback retains the generation's micros off chain, whereas
// rolling back to its key removes them. Inspect the journal and both
// location indexes even for events with no channel effects.
fn journal(
    db: &Database,
    window: &replay::Window,
    blocks: &[Block],
    canonical: usize,
    retained: usize,
) {
    let view = db.view().unwrap();
    let rows = &window.rows;
    assert_eq!(view.status().tip, Some(hash(&rows[canonical - 1]["hash"])));
    if window.payments["end"] == 18252 {
        claims::check(
            &view,
            rows,
            &blocks[..canonical],
            &window.payments["naming"],
        );
    }
    if window.payments["end"] == 18103 {
        subsidy::check(&view, rows, &blocks[..canonical]);
    }
    if let Some(sample) = window.payments.get("distribution") {
        distribution::check(&view, rows, &blocks[..canonical], sample);
    }
    if let Some(history) = window.payments.get("oracle") {
        // A height rollback can keep the response block off chain while
        // the new canonical tip still exposes the open query.
        let tip = canonical - 1;
        let trees = view
            .trees(hash(&rows[tip]["hash"]), Default::default())
            .unwrap();
        oracles::check(history, tip, &trees.oracles);
        let key = &history["operator"];
        let steps = history["steps"].as_array().unwrap();
        let latest = steps
            .iter()
            .rev()
            .find(|step| index(&step["row"]) < canonical);
        let expected = if let Some(step) = latest {
            &account_change(&rows[index(&step["row"])], key)["after_state"]
        } else {
            &account_change(&rows[index(&steps[0]["row"])], key)["before"]
        };
        account(&trees.accounts, key, expected);
    }
    // A key rollback crossing name expiry must restore the claimed name
    // and the original expiry entry, with no new deadline left behind.
    if let Some(changes) = window.payments["revocations"].as_array() {
        for update in changes {
            let i = index(&update["row"]);
            if !(canonical..blocks.len()).contains(&i) {
                continue;
            }
            assert!(view.block(hash(&rows[i]["hash"])).unwrap().is_none());
            let at = view
                .trees(hash(&rows[canonical - 1]["hash"]), Default::default())
                .unwrap();
            let name = at.names.name(hash(&update["key"]).0).unwrap().unwrap();
            assert_eq!(name.serialize().unwrap(), bytes(&update["before"]));
            let cache = BTreeMap::from_iter(entries(at.names.cache()));
            assert_eq!(cache.get(&bytes(&update["removed"])), Some(&vec![0u8]));
            assert!(!cache.contains_key(&bytes(&update["added"])));
        }
    }
    if let Some(history) = window.payments.get("naming") {
        // Old cache entries can remove a newer commitment. Crossing
        // that key in either direction must retain the new cache entry.
        let trees = view
            .trees(hash(&rows[canonical - 1]["hash"]), Default::default())
            .unwrap();
        assert_eq!(Roots::of(&trees), roots(&rows[canonical - 1]));
        seed::naming::check_replacements(&trees.names, canonical - 1, history);
        if canonical == rows.len()
            && let Some(sample) = window.payments.get("shared_credit")
        {
            shared_credits(blocks, rows, sample);
        }
        // Follow each credit or debit up to the current canonical tip.
        // A drained account keeps its nonce at zero balance. Rolling back
        // past an earlier credit must restore the original pre-credit image.
        for group in ["new_recipients", "drained", "account_paths"] {
            let Some(samples) = window.payments[group].as_array() else {
                continue;
            };
            for item in samples {
                let key = &item["key"];
                let indices = item["rows"]
                    .as_array()
                    .map(Vec::as_slice)
                    .unwrap_or_else(|| std::slice::from_ref(&item["row"]));
                // A first credit can fund a full debit, then receive
                // several return payments in this very same window.
                let empty_at = match group {
                    "drained" => Some(index(&item["row"])),
                    _ => item.get("empty_at").map(index),
                };
                let mut previous = None;
                let mut expected = None;
                let mut empty = None;
                for i in indices.iter().map(index) {
                    let change = account_change(&rows[i], key);
                    if let Some((last, image)) = previous {
                        assert!(last < i);
                        assert_eq!(image, &change["before"]);
                    } else {
                        assert_eq!(change["before"].is_null(), group == "new_recipients");
                        expected = Some(&change["before"]);
                    }
                    if change["after_state"]["balance"] == "0" && empty_at.is_some() {
                        assert!(empty.replace(i).is_none());
                        let before = &change["before"];
                        assert!(!before.is_null());
                        assert_ne!(before["balance"], "0");
                        assert_ne!(change["after_state"]["nonce"], before["nonce"]);
                    }
                    previous = Some((i, &change["after_state"]));
                    if i < canonical {
                        expected = Some(&change["after_state"]);
                    }
                }
                assert_eq!(empty, empty_at);
                if group == "drained" {
                    assert_eq!(previous.unwrap().0, index(&item["row"]));
                }
                account(&trees.accounts, key, expected.unwrap());
            }
        }
        // A claim consumes its commitment but keeps the old expiry entry.
        // Some preclaims belong to the opening state. Others are created
        // within the window, so rollback can remove both the leaf and marker.
        if let Some(consumed) = history["consumed"].as_array() {
            for item in consumed {
                let created = item.get("created").is_none_or(|row| index(row) < canonical);
                let claimed = index(&item["row"]) < canonical;
                assert!(!claimed || created);
                let commitment = trees.names.commitment(hash(&item["commitment"]).0).unwrap();
                let name = trees.names.name(hash(&item["name"]).0).unwrap();
                assert_eq!(
                    commitment.map(|c| c.serialize().unwrap()),
                    (created && !claimed).then(|| bytes(&item["before"]))
                );
                assert_eq!(
                    name.map(|n| n.serialize().unwrap()),
                    claimed.then(|| bytes(&item["after"]))
                );
                let cache = trees
                    .names
                    .cache()
                    .get(&Nibbles::from_bytes(&bytes(&item["cache"])))
                    .unwrap();
                assert_eq!(cache, created.then(|| Value::Bytes(vec![0])));
            }
        }
    }
    if let Some(sample) = window.payments.get("preclaim_generation") {
        ordered_generation(&view, rows, canonical, sample);
    }
    let events = &window.payments["events"];
    if window.payments.get("contracts").is_some() {
        contracts::journal(&view, rows, canonical, events);
    }
    let mut last = 0;
    for event in events.as_array().unwrap() {
        let i = index(&event["row"]);
        assert!(last < i && i < rows.len());
        last = i;
        if i >= blocks.len() {
            continue;
        }
        let Block::Micro(m) = &blocks[i] else {
            panic!()
        };
        let id = blocks[i].hash().unwrap();
        let stored = i < canonical + retained;
        for tx in &m.transactions {
            assert_eq!(
                view.location(tx.hash()).unwrap(),
                (i < canonical).then_some(id)
            );
            assert_eq!(
                view.client_location(tx.hash()).unwrap(),
                stored.then_some(id)
            );
        }
        let actual = view.channel_events(id).unwrap();
        if !stored {
            assert!(actual.is_none() && view.block(id).unwrap().is_none());
            continue;
        }
        let actual = actual.unwrap();
        let expected = actions(events, i);
        assert_eq!(actual.len(), expected.len());
        for (effect, e) in actual.iter().zip(expected) {
            let pos = index(&e["index"]);
            let signed = &m.transactions[pos];
            assert_eq!(effect.transaction, signed.hash());
            assert_eq!(effect.channel, hash(&e["key"]).0);
            assert_eq!(effect.kind, kind(events, i, pos).unwrap());
            let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
                panic!()
            };
            assert_eq!(tx.nonce().to_u64().unwrap(), e["nonce"].as_u64().unwrap());
            assert_eq!(tx.fee(), &number(&e["fee"]));
        }
        let before = view
            .trees(hash(&rows[i - 1]["hash"]), Default::default())
            .unwrap();
        let after = view.trees(id, Default::default()).unwrap();
        assert_eq!(Roots::of(&after), roots(&rows[i]));
        if let Some(history) = window.payments.get("oracle") {
            oracles::check(history, i, &after.oracles);
        }
        if let Some(receipt) = event.get("contract") {
            let signed = &m.transactions[index(&receipt["index"])];
            contracts::receipt(&before, &after, signed, receipt, m.header.common.height);
        }
        for e in expected {
            if e.get("call").is_some() {
                // Includes the retained off-chain micro after a height rollback.
                force_progress::receipt(&after.calls, &m.transactions[index(&e["index"])], e);
            }
        }
        for delta in rows[i]["accounts"].as_array().unwrap() {
            account(&before.accounts, &delta["key"], &delta["before"]);
            account(&after.accounts, &delta["key"], &delta["after_state"]);
        }
        transition(
            events,
            i,
            entries(before.channels.tree()),
            entries(after.channels.tree()),
        );
        if let Some(payments) = event.get("payments") {
            let mut senders = BTreeSet::new();
            let mut recipients = BTreeSet::new();
            let mut nonces = Vec::new();
            let mut ttls = Vec::new();
            for pos in 0..m.transactions.len() {
                let tx = consecutive::spend(&blocks[i], pos);
                senders.insert(tx.sender().0);
                recipients.insert(tx.recipient().value);
                nonces.push(tx.nonce().to_u64().unwrap());
                ttls.push(tx.ttl().to_u64().unwrap());
            }
            assert_eq!(payments["senders"], senders.len());
            assert_eq!(payments["recipients"], recipients.len());
            assert_eq!(payments["nonces"], json!(nonces));
            assert_eq!(payments["ttls"], json!(ttls));
            // Replaying every prefix takes quadratic work. Run these
            // batches at the restored tip and again in its cold reader.
            if canonical != rows.len() {
                continue;
            }
        }
        // Long name-history batches include up to 242 payments. Run
        // every strict prefix on the final restoration and cold reopen.
        if let Some(final_revision) = window
            .payments
            .get("naming")
            .and_then(|h| h["restored"].as_u64())
            && m.transactions.len() > 1
            && view.status().revision != final_revision
        {
            continue;
        }
        prefixes(&view, m, event, &rows[i - 1], &rows[i]);
    }
}

fn run(end: u64, tip: &str) {
    let (checked, opening, fixture) = seed::Checked::compact_case(end);
    let summary = &fixture["payments"]["summary"];
    let count = index(&summary["micros"])
        + usize::try_from(end - opening["height"].as_u64().unwrap()).unwrap()
        + 1;
    let first = fixture["first"].as_u64().unwrap();
    let state = fixture["state"].as_str().unwrap().to_owned();
    let plan = fixture["cuts"].as_array().unwrap().clone();
    let window = replay::Window::new(opening, fixture, end, count, tip, &state);
    let cuts: Vec<_> = plan
        .iter()
        .map(|cut| {
            let i = index(&cut["row"]);
            let target = match cut["kind"].as_str().unwrap() {
                "height" => {
                    assert_eq!(window.rows[i]["kind"], "key");
                    Target::Height(window.rows[i]["height"].as_u64().unwrap())
                }
                "key" => window.key(i),
                "micro" => window.micro(i),
                _ => panic!("unexpected rollback target"),
            };
            (
                index(&cut["end"]),
                target,
                (i + 1, index(&cut["retained"]), index(&cut["discarded"])),
                index(&cut["budget"]),
                cut["revision"].as_u64().unwrap(),
            )
        })
        .collect();
    window.run_with_rollback(
        checked,
        first,
        &cuts,
        |db, blocks, revision| {
            assert_eq!(db.view().unwrap().status().revision, revision);
            journal(db, &window, blocks, blocks.len(), 0);
        },
        |db, blocks, kept, retained| journal(db, &window, blocks, kept, retained),
    );
}

macro_rules! register_cases {
    ($(($height:literal, $test:ident, $tip:literal, $digest:literal),)+) => {
        pub(super) fn test_name(height:u64) -> &'static str {
            match height {
                $($height => concat!("tests::checkpoint_continuation::continuous::spend_windows::busy::compact::", stringify!($test)),)+
                _=>panic!("unexpected reader height {height}"),
            }
        }

        $(
            #[test]
            fn $test() {
                run($height,$tip);
            }
        )+
    };
}
seed::compact_windows!(register_cases);
