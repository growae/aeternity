use super::{BTreeMap, Hash256, HashMap, Snapshot};
use ae_trie::{NodeReader, Trie, Value};
use std::cell::RefCell;

// Successive historical roots share most of their account nodes. Keep
// verified bytes only for this immutable database snapshot. A new view
// after a rollback or reopen must read the database again.
pub(super) struct Scan<'view, 'db> {
    source: &'view Snapshot<'db>,
    nodes: RefCell<HashMap<Hash256, Vec<u8>>>,
}

impl<'view, 'db> Scan<'view, 'db> {
    pub(super) fn new(source: &'view Snapshot<'db>) -> Self {
        Self {
            source,
            nodes: RefCell::default(),
        }
    }

    pub(super) fn verify(&self, root: Option<Hash256>, expected: &BTreeMap<Vec<u8>, Vec<u8>>) {
        let tree = Trie::from_root(root, self).unwrap();
        let mut leaves = tree.iter();
        // Traversal visits nibbles in order, so compare directly to the
        // ordered account keys without sorting a fresh copy every block.
        for (key, raw) in expected {
            let (path, value) = leaves.next().unwrap().unwrap();
            let mut bytes = [0u8; 32];
            assert_eq!(path.as_slice().len(), bytes.len() * 2);
            for (byte, pair) in bytes.iter_mut().zip(path.as_slice().chunks_exact(2)) {
                *byte = pair[0] << 4 | pair[1];
            }
            assert_eq!(bytes.as_slice(), key.as_slice());
            let Value::Bytes(actual) = value else {
                panic!("expected a serialized account")
            };
            assert_eq!(&actual, raw);
        }
        assert!(leaves.next().is_none());
    }
}

impl NodeReader for &Scan<'_, '_> {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        let mut nodes = self.nodes.borrow_mut();
        if let Some(bytes) = nodes.get(hash) {
            return Ok(Some(bytes.clone()));
        }
        let value = self.source.node(hash)?;
        if let Some(bytes) = &value
            && bytes.len() <= 640
            && nodes.len() < 32768
        {
            nodes.insert(*hash, bytes.clone());
        }
        Ok(value)
    }
}
