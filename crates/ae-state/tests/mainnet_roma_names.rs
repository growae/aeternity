use ae_protocol::{Protocol, names as rules};
use ae_state::names::{Commitment, Name, Names, hashing};
use ae_trie::{Nibbles, Value};
use ae_types::AccountPublicKey;
use serde_json::Value as Json;

fn bytes(v: &Json) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
fn cached(tree: &Names, entry: &Json) -> bool {
    let key = Nibbles::from_bytes(&bytes(entry));
    tree.cache().get(&key).unwrap() == Some(Value::Bytes(vec![0]))
}

// Mainnet keys 16,985 and 16,998. A successful claim deletes the commitment
// from the main tree, but its original expiry entry remains. The index is
// keyed by expiration and commitment hash, regardless of the later owner.
#[test]
fn roma_reused_preclaims_are_removed_by_the_original_expiry_entry() {
    let rows: Vec<Json> =
        serde_json::from_slice(include_bytes!("fixtures/roma_reused_preclaims.json")).unwrap();
    assert_eq!(rows.len(), 3);
    let mut changed_owner = 0;
    for row in rows {
        let name = row["name"].as_str().unwrap().as_bytes();
        let salt = row["salt"].as_u64().unwrap().into();
        let key = hashing::commitment_hash(name, &salt).unwrap().0;
        assert_eq!(hex::encode(key), row["commitment"]);
        let first = row["first"].as_u64().unwrap();
        let claim = row["claim"].as_u64().unwrap();
        let second = row["second"].as_u64().unwrap();
        let removal = row["removed"].as_u64().unwrap();
        let owner = AccountPublicKey(bytes(&row["owner"]).try_into().unwrap());
        let original = Commitment::new(key, owner, rules::PRECLAIM_EXPIRATION.into(), first.into());
        let replacement = Commitment::deserialize(key, &bytes(&row["raw"])).unwrap();
        assert_eq!(replacement.created, second.into());
        assert_eq!(
            replacement.expires_by,
            (second + rules::PRECLAIM_EXPIRATION).into()
        );
        assert_eq!(removal, first + rules::PRECLAIM_EXPIRATION + 1);
        assert!(first < claim && claim < second && second < removal);
        changed_owner += usize::from(original.owner != replacement.owner);

        let mut tree: Names = Default::default();
        tree.insert_commitment(&original).unwrap();
        tree.delete_commitment(key).unwrap();
        let hash = hashing::name_hash(name).0;
        let mut claimed = Name::new(
            hash,
            owner,
            (claim + rules::max_expiration(Protocol::Roma)).into(),
        );
        tree.enter_name(&claimed).unwrap();
        if let Some(raw) = row.get("updated") {
            claimed = Name::deserialize(hash, &bytes(raw)).unwrap();
            tree.enter_name(&claimed).unwrap();
        }
        assert!(cached(&tree, &row["old_entry"]));
        tree.insert_commitment(&replacement).unwrap();
        let before = tree.clone();
        assert!(tree.prune(removal - 1, Protocol::Roma).unwrap().is_empty());
        assert_eq!(tree.root_hash(), before.root_hash());
        assert_eq!(tree.cache_root_hash(), before.cache_root_hash());
        assert_eq!(tree.commitment(key).unwrap(), Some(replacement.clone()));
        assert!(cached(&tree, &row["old_entry"]) && cached(&tree, &row["later_entry"]));

        assert!(tree.prune(removal, Protocol::Roma).unwrap().is_empty());
        assert!(tree.commitment(key).unwrap().is_none());
        assert!(!cached(&tree, &row["old_entry"]));
        assert!(cached(&tree, &row["later_entry"]));
        assert_eq!(tree.name(hash).unwrap(), Some(claimed.clone()));
        assert_eq!(before.commitment(key).unwrap(), Some(replacement));

        // Isolated continuation with no intervening writes.
        let root = tree.root_hash();
        assert!(
            tree.prune(second + rules::PRECLAIM_EXPIRATION + 1, Protocol::Roma)
                .unwrap()
                .is_empty()
        );
        assert_eq!(tree.root_hash(), root);
        assert!(!cached(&tree, &row["later_entry"]));
        assert_eq!(tree.name(hash).unwrap(), Some(claimed));
    }
    assert_eq!(changed_owner, 1);
}
