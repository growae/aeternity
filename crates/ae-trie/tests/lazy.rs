use ae_trie::{Error, MemoryStore, Nibbles, NodeReader, Trie, Value};
use ae_types::Hash256;
use std::{cell::Cell, rc::Rc};

#[derive(Clone)]
struct Reader {
    store: MemoryStore,
    calls: Rc<Cell<usize>>,
    fault: Option<Option<Vec<u8>>>,
}
impl NodeReader for Reader {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, Error> {
        self.calls.set(self.calls.get() + 1);
        match &self.fault {
            Some(value) => Ok(value.clone()),
            None => self.store.node(hash),
        }
    }
}
#[test]
fn lazy_roots_defer_io_and_still_authenticate_each_traversal() {
    let key = Nibbles::from_bytes(&[0xab]);
    let mut original = Trie::new(MemoryStore::default());
    original.put(&key, Value::Bytes(vec![9])).unwrap();
    let root = original.root_hash().unwrap();
    for fault in [None, Some(None), Some(Some(vec![0]))] {
        let calls = Rc::new(Cell::new(0));
        let tree = Trie::from_root_lazy(
            Some(root),
            Reader {
                store: original.store().clone(),
                calls: calls.clone(),
                fault: fault.clone(),
            },
        );
        assert_eq!(tree.root_hash(), Some(root));
        assert_eq!(calls.get(), 0);
        match fault {
            None => {
                assert_eq!(tree.get(&key).unwrap(), Some(Value::Bytes(vec![9])));
                assert_eq!(
                    tree.iter().next().unwrap().unwrap(),
                    (key.clone(), Value::Bytes(vec![9]))
                );
            }
            Some(None) => {
                assert_eq!(tree.get(&key), Err(Error::MissingNode(root)));
                assert_eq!(tree.iter().next().unwrap(), Err(Error::MissingNode(root)));
            }
            Some(Some(_)) => {
                assert_eq!(tree.get(&key), Err(Error::HashMismatch(root)));
                assert_eq!(tree.iter().next().unwrap(), Err(Error::HashMismatch(root)));
            }
        }
        assert!(calls.get() >= 2);
    }
}
#[test]
fn empty_lazy_roots_do_not_touch_unavailable_backing_storage() {
    let calls = Rc::new(Cell::new(0));
    let tree = Trie::from_root_lazy(
        None,
        Reader {
            store: MemoryStore::default(),
            calls: calls.clone(),
            fault: Some(Some(vec![0])),
        },
    );
    assert_eq!(tree.get(&Nibbles::from_bytes(&[1])).unwrap(), None);
    assert!(tree.iter().next().is_none());
    assert_eq!(calls.get(), 0);
}
