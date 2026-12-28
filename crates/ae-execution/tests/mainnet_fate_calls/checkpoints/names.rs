use super::*;
use ae_state::names::{Auction, Name, hashing};
use ae_tx::TransactionKind as Kind;

// The original node's serialized object is checked before and after
// the entire signed body, including unrelated transactions in that body.
fn check_subject(state: &Trees, step: &J, expected: &J) {
    let subject = bytes(&step["subject"]);
    let value = state
        .names
        .tree()
        .get(&Nibbles::from_bytes(&subject))
        .unwrap();
    let want = (!expected.is_null()).then(|| Value::Bytes(bytes(expected)));
    assert_eq!(value, want);
}

fn auction(step: &J) -> Auction {
    let hash = hashing::auction_hash(hashing::name_hash(b"kryptokrauts.chain").0);
    assert_eq!(bytes(&step["subject"]), hash);
    Auction::deserialize(hash, &bytes(&step["after"])).unwrap()
}

fn name(step: &J, which: &str) -> Name {
    Name::deserialize(key(&step["subject"]), &bytes(&step[which])).unwrap()
}

#[test]
fn lima_claims_overbids_transfers_and_revocation_match_signed_mainnet_blocks() {
    let cases: Vec<J> =
        serde_json::from_str(include_str!("../../fixtures/lima_names.json")).unwrap();
    let kinds: Vec<_> = cases
        .iter()
        .map(|c| witness::replay(c, check_subject))
        .collect();
    use Kind::*;
    assert_eq!(
        kinds,
        [
            NamePreclaim,
            NameClaim,
            NamePreclaim,
            NameClaim,
            NameClaim,
            NameClaim,
            NameTransfer,
            NameTransfer,
            NameRevoke
        ]
    );
    let step = |i: usize| &cases[i]["step"];

    // The 12-character name starts an auction. The 13-character
    // registration completes immediately and locks the full price.
    let registered = name(step(3), "after");
    assert_eq!(
        registered.hash,
        hashing::name_hash(b"batchpayments.chain").0
    );
    assert_eq!(registered.status, b"claimed");
    assert_eq!(registered.expires_by, 211313u64.into());
    assert_eq!(step(1)["after"], step(4)["before"]);
    assert_eq!(step(4)["after"], step(5)["before"]);
    let [first, rival, last] = [1, 4, 5].map(|i| auction(step(i)));
    assert_eq!(first.bidder, last.bidder);
    assert_ne!(first.bidder, rival.bidder);
    for (bid, height, amount) in [
        (first, 161256u64, 2_865_700_000_000_000_000u64),
        (rival, 161723, 4_000_000_000_000_000_000),
        (last, 161730, 4_200_000_000_000_000_000),
    ] {
        assert_eq!(bid.bid, amount.into());
        assert_eq!(bid.started, height.into());
        assert_eq!(bid.expires_by, (height + 480).into());
    }

    // A second transfer restores the original owner. Revocation is
    // a separate name whose object remains during the protection interval.
    assert_eq!(step(6)["after"], step(7)["before"]);
    let from = name(step(6), "before");
    let recipient = name(step(6), "after");
    assert_ne!(from.owner, recipient.owner);
    assert_eq!(name(step(7), "after").owner, from.owner);
    let revoked = name(step(8), "after");
    assert_eq!(revoked.status, b"revoked");
    assert_eq!(revoked.expires_by, 243059u64.into());
}
