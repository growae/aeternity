use super::*;
use ae_trie::{NodeReader, Trie, Value as Leaf};

fn entries<S: NodeReader>(tree: &Trie<S>) -> Vec<Value> {
    let mut rows: Vec<_> = tree
        .iter()
        .map(|row| {
            let (key, value) = row.unwrap();
            assert_eq!(key.as_slice().len() % 2, 0);
            let key: Vec<u8> = key
                .as_slice()
                .chunks_exact(2)
                .map(|n| n[0] << 4 | n[1])
                .collect();
            let Leaf::Bytes(value) = value else {
                panic!("raw state leaf")
            };
            (key, value)
        })
        .collect();
    assert!(rows.len() <= 256);
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows.into_iter()
        .map(|(key, value)| json!({"key":hex::encode(key),"value":hex::encode(value)}))
        .collect()
}

pub(super) fn write(node: &Node, control: &Control) -> Value {
    let view = node.db.view().unwrap();
    view.verify_tip().unwrap();
    let status = view.status();
    let mut hash = status.tip.unwrap();
    let mut rows = vec![];
    loop {
        assert!(rows.len() < 110);
        let block = view.require_block(hash).unwrap();
        let record = view.require_record(hash).unwrap();
        let trees = view.trees(hash, Default::default()).unwrap();
        assert_eq!(record.roots.state, trees.roots());
        let mut collections = serde_json::Map::new();
        for (name, tree) in [
            ("accounts", trees.accounts.tree()),
            ("calls", trees.calls.tree()),
            ("channels", trees.channels.tree()),
            ("contracts", trees.contracts.tree()),
            ("names", trees.names.tree()),
            ("oracles", trees.oracles.tree()),
            ("name_expiry", trees.names.cache()),
            ("oracle_expiry", trees.oracles.cache()),
        ] {
            collections.insert(name.into(), json!(entries(tree)));
        }
        let header = block.header();
        assert_eq!(header.hash().unwrap(), hash);
        assert_eq!(record.roots.state.hash().0, header.common().state_hash);
        rows.push(
            json!({"hash":hex::encode(hash.0),"height":header.common().height,
            "block":hex::encode(block.encode().unwrap()),
            "fees":BigInt::from_bytes_be(num_bigint::Sign::Plus, record.fees.as_bytes()).to_string(),
            "roots":record.roots.array().map(|h|h.map(|h|hex::encode(h.0))),
            "state_root":hex::encode(record.roots.state.hash().0),"collections":collections}),
        );
        if header.common().height == 0 {
            assert!(matches!(block, Block::Key(_)));
            break;
        }
        hash = Hash256(header.common().previous_hash);
    }
    rows.reverse();
    assert_eq!(view.status(), status);
    let result = json!({"network":"ae_hc_reference","rows":rows});
    let raw = serde_json::to_vec(&result).unwrap();
    assert!(raw.len() <= 8 << 20);
    let path = control.root.join("child-history.json");
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap();
    std::io::Write::write_all(&mut file, &raw).unwrap();
    file.sync_all().unwrap();
    json!({"file":"child-history.json","bytes":raw.len(),"blocks":rows.len(),
        "selected_tip":hex::encode(status.tip.unwrap().0)})
}
