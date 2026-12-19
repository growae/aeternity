use super::{Json, amount, bytes, check_account, check_step, hash, source};
use ae_execution::{Context, Event, Origin, names};
use ae_protocol::Protocol;
use ae_state::{
    Trees,
    accounts::Accounts,
    names::{Names, hashing},
};
use ae_tx::{CanonicalTransaction, NameOperation, NameTransaction};
use ae_types::{AccountPublicKey, Unsigned};

fn check_ledger(trees: &Trees, step: &Json) {
    check_step(trees, step);
    for account in ["owner", "miner", "lock"] {
        check_account(trees, &step[account]);
    }
}

fn prune(trees: &mut Trees, step: &Json, height: u64, fee: &Unsigned) {
    assert_eq!(step["height"], height);
    assert_eq!(amount(&step["locked_fee"]), *fee);
    let events = names::prune(
        &mut trees.accounts,
        &mut trees.names,
        height,
        Protocol::Ceres,
    )
    .unwrap();
    if fee == &Unsigned::from(0u64) {
        assert!(events.is_empty());
    } else {
        assert_eq!(
            events,
            [Event::NameFeeLocked {
                amount: fee.clone()
            }]
        );
    }
    check_ledger(trees, step);
    // The expiry cache is outside the state commitment. Reopening it at the
    // saved root must preserve the fact that this fee was already credited.
    trees.accounts = Accounts::from_root(
        trees.accounts.root_hash(),
        trees.accounts.tree().store().clone(),
    )
    .unwrap();
    trees.names = Names::from_roots(
        trees.names.root_hash(),
        trees.names.cache_root_hash(),
        trees.names.tree().store().clone(),
        trees.names.cache().store().clone(),
    )
    .unwrap();
    assert!(
        names::prune(
            &mut trees.accounts,
            &mut trees.names,
            height,
            Protocol::Ceres
        )
        .unwrap()
        .is_empty()
    );
    check_ledger(trees, step);
}

fn claim(bidder: AccountPublicKey, bid: Unsigned) -> NameTransaction {
    let mut tx = NameTransaction::new(
        bidder,
        NameOperation::Claim {
            name: b"auctionentry.chain".to_vec(),
            salt: 0.into(),
            name_fee: Some(bid),
        },
    )
    .unwrap();
    tx.set_nonce(67.into());
    tx
}

fn claimed() -> (Trees, Json, AccountPublicKey, Unsigned) {
    let (mut trees, data) = source();
    let case = &data["settlement"];
    let zero = Unsigned::from(0u64);
    let prelude = case["prelude"].as_array().unwrap();
    assert_eq!(prelude.len(), 3);
    for (step, height) in prelude.iter().zip(180_200..=180_202) {
        prune(&mut trees, step, height, &zero);
    }

    let auction = &case["auction"];
    let name = b"auctionentry.chain";
    let id = hashing::name_hash(name).0;
    assert_eq!(id, hash(&auction["name_hash"]));
    let key = hashing::auction_hash(id);
    assert_eq!(key.as_slice(), bytes(&auction["auction_hash"]));
    let bidder = AccountPublicKey(hash(&auction["bidder"]));
    let bid = amount(&auction["bid"]);
    assert_eq!(bidder.0, hash(&data["owner"]["public"]));
    assert_eq!(auction["started"], 180_358);
    assert_eq!(auction["ttl"], 180_838);

    // The contract-origin claim debits the bid without a separate outer fee
    // or a nonce bump. The lock account changes only when the auction closes.
    let tx = claim(bidder, bid.clone());
    assert_eq!(data["owner"]["nonce"], 66);
    let mut context = Context::transaction(180_358, Protocol::Ceres);
    context.origin = Origin::Contract;
    let claim = &case["claim"];
    assert_eq!(claim["context"], "contract");
    assert_eq!(claim["name"], "auctionentry.chain");
    assert_eq!(claim["salt"], 0);
    assert_eq!(amount(&claim["name_fee"]), bid);
    assert_eq!(amount(&claim["fee"]), zero);
    assert_eq!(claim["nonce"], 67);
    assert_eq!(tx.encode(), bytes(&claim["unsigned"]));
    let errors = claim["errors"].as_array().unwrap();
    assert_eq!(errors.len(), 2);
    for (row, (nonce, reason, error)) in errors.iter().zip([
        (
            66u64,
            "tx_nonce_already_used_for_account",
            ae_execution::Error::NonceAlreadyUsed,
        ),
        (
            68,
            "tx_nonce_too_high_for_account",
            ae_execution::Error::NonceTooHigh,
        ),
    ]) {
        assert_eq!(row["nonce"], nonce);
        assert_eq!(row["reason"], reason);
        let mut invalid = tx.clone();
        invalid.set_nonce(nonce.into());
        assert_eq!(
            names::process(&invalid, &mut trees.accounts, &mut trees.names, &context).unwrap_err(),
            error
        );
        check_ledger(&trees, prelude.last().unwrap());
    }
    let receipt = names::process(&tx, &mut trees.accounts, &mut trees.names, &context).unwrap();
    assert_eq!(
        receipt.events,
        [
            Event::NameDebit {
                account: bidder,
                amount: bid.clone()
            },
            Event::FeeDebit {
                account: bidder,
                amount: zero.clone()
            },
        ]
    );
    assert_eq!(case["initial"]["height"], 180_358);
    assert_eq!(amount(&case["initial"]["locked_fee"]), zero);
    check_ledger(&trees, &case["initial"]);
    check_account(&trees, &data["lock"]);

    (trees, data, bidder, bid)
}

#[test]
fn settled_bid_is_locked_once_and_the_previous_name_expiry_preserves_the_new_owner() {
    let (trees, data, bidder, _) = claimed();
    check_settlement(
        trees,
        &data,
        &data["settlement"],
        bidder,
        180_838,
        [
            180_837, 180_838, 180_839, 180_840, 180_841, 360_837, 360_838, 360_839, 362_853,
            362_854, 362_855,
        ],
    );
}

#[test]
fn same_owner_rebid_refunds_once_and_settles_at_the_stale_name_deadline() {
    let (mut trees, data, bidder, previous) = claimed();
    let case = &data["rebid"];
    let bid = amount(&case["auction"]["bid"]);
    assert_eq!(bid, 3_008_985_000_000_000_000u64.into());
    assert_eq!(previous, amount(&case["refund"]));
    let mut context = Context::transaction(180_600, Protocol::Ceres);
    context.origin = Origin::Contract;
    // One unit below the 5% increase leaves the first bid and both caches intact.
    let low = &case["underbid"];
    let short = bid.checked_sub(&1.into()).unwrap();
    assert_eq!(amount(&low["name_fee"]), short);
    let tx = claim(bidder, short);
    assert_eq!(tx.encode(), bytes(&low["unsigned"]));
    assert_eq!(low["reason"], "name_fee_increment_too_low");
    assert_eq!(
        names::process(&tx, &mut trees.accounts, &mut trees.names, &context).unwrap_err(),
        ae_execution::Error::Naming(names::Failure::NameFeeIncrementTooLow)
    );
    check_ledger(&trees, &data["settlement"]["initial"]);
    let tx = claim(bidder, bid.clone());
    assert_eq!(tx.encode(), bytes(&case["claim"]["unsigned"]));
    let events = &case["claim"]["events"];
    assert_eq!(events.as_array().unwrap().len(), 3);
    for (i, (label, delta)) in [
        ("Chain.fee", "0"),
        ("Name.lock", "-3008985000000000000"),
        ("Name.refund", "2865700000000000000"),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(events[i]["name"], label);
        assert_eq!(events[i]["amount"], delta);
        assert_eq!(hash(&events[i]["account"]), bidder.0);
    }
    let receipt = names::process(&tx, &mut trees.accounts, &mut trees.names, &context).unwrap();
    assert_eq!(
        receipt.events,
        [
            Event::NameRefund {
                account: bidder,
                amount: previous
            },
            Event::NameDebit {
                account: bidder,
                amount: bid
            },
            Event::FeeDebit {
                account: bidder,
                amount: 0.into()
            },
        ]
    );
    check_ledger(&trees, &case["initial"]);
    check_account(&trees, &data["lock"]);
    assert_eq!(case["auction"]["started"], 180_600);
    // The second auction ends on the original name's expiry height.
    check_settlement(
        trees,
        &data,
        case,
        bidder,
        180_840,
        [
            180_838, 180_839, 180_840, 180_841, 180_842, 360_839, 360_840, 360_841, 362_855,
            362_856, 362_857,
        ],
    );
}

fn check_settlement(
    mut trees: Trees,
    data: &Json,
    case: &Json,
    bidder: AccountPublicKey,
    deadline: u64,
    heights: [u64; 11],
) {
    let auction = &case["auction"];
    let bid = amount(&auction["bid"]);
    let zero = Unsigned::from(0u64);
    let id = hashing::name_hash(b"auctionentry.chain").0;
    let key = hashing::auction_hash(id);
    let pending = trees.names.auction(key).unwrap().unwrap();
    assert_eq!(pending.serialize().unwrap(), bytes(&auction["encoded"]));
    assert_eq!(pending.bid, bid);
    assert_eq!(auction["ttl"], deadline);
    assert_eq!(pending.expires_by, deadline.into());
    let expires = deadline + 180_000;
    let protected = expires + 2_016;
    let steps = case["steps"].as_array().unwrap();
    assert_eq!(steps.len(), heights.len());
    for (step, height) in steps.iter().zip(heights) {
        let fee = if height == deadline + 1 { &bid } else { &zero };
        prune(&mut trees, step, height, fee);
        assert_eq!(
            trees.names.auction(key).unwrap().is_some(),
            height <= deadline
        );
        let record = trees.names.name(id).unwrap();
        if (deadline + 1..=protected).contains(&height) {
            let record = record.unwrap();
            assert_eq!(record.owner.value, bidder.0);
            if height <= expires {
                assert_eq!(record.status, b"claimed");
                assert_eq!(record.expires_by, expires.into());
            } else {
                assert_eq!(record.status, b"revoked");
                assert_eq!(record.expires_by, protected.into());
            }
        } else {
            assert!(record.is_none());
        }
    }
    assert_eq!(trees.names.cache_root_hash(), None);
    let locked = trees
        .accounts
        .lookup(AccountPublicKey::ZERO)
        .unwrap()
        .unwrap();
    assert_eq!(
        *locked.balance(),
        amount(&data["lock"]["balance"]).add(&bid)
    );
    let after = trees.accounts.lookup(bidder).unwrap().unwrap();
    assert_eq!(*after.nonce(), 66u64.into());
    assert_eq!(after.balance().add(&bid), amount(&data["owner"]["balance"]));
}
