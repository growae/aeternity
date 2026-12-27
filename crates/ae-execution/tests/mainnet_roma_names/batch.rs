use super::*;
use ae_execution::transactions::{self, batch};
use ae_state::{StateRoots, Trees};
use ae_trie::{MemoryStore, NodeReader, NodeWriter};
use ae_tx::{Transaction, TransactionKind};
use ae_types::Hash256;
use std::{cell::Cell, rc::Rc};

#[derive(Debug, Clone)]
struct Witness {
    nodes: MemoryStore,
    name_root: Hash256,
    reads: Rc<Cell<usize>>,
}
impl NodeReader for Witness {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        if *hash == self.name_root {
            self.reads.set(self.reads.get() + 1);
        }
        self.nodes.node(hash)
    }
}
impl NodeWriter for Witness {
    fn put_node(&mut self, hash: Hash256, data: Vec<u8>) -> Result<(), ae_trie::Error> {
        self.nodes.put_node(hash, data)
    }
}
fn hash(v: &Value) -> Hash256 {
    Hash256(bytes(v).try_into().unwrap())
}
fn run(case: &Value) {
    let initial = &case["roots"];
    let optional = |i: usize| (initial[i] != "").then(|| hash(&initial[i]));
    let roots = StateRoots {
        accounts: optional(0),
        calls: optional(1),
        channels: optional(2),
        contracts: optional(3),
        names: optional(4),
        oracles: optional(5),
    };
    assert_eq!(roots.hash(), hash(&case["opening"]));
    let reads = Rc::new(Cell::new(0));
    let mut witness = Witness {
        nodes: MemoryStore::default(),
        name_root: roots.names.unwrap(),
        reads: reads.clone(),
    };
    for node in case["nodes"].as_array().unwrap() {
        let data = bytes(node);
        witness
            .put_node(ae_crypto::blake2b_256(&data), data)
            .unwrap();
    }
    let mut trees = Trees::from_roots_lazy(&roots, optional(6), optional(7), witness);
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let ctx = Context::transaction(case["height"].as_u64().unwrap(), Protocol::Roma);
    let mut fees = 0.into();
    for block in case["blocks"].as_array().unwrap() {
        let body: Vec<_> = block["signed"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| {
                let raw = bytes(v);
                let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
                assert_eq!(signed.encode(), raw);
                signed
            })
            .collect();
        let receipt =
            batch::apply_micro(&body, &mut trees, &ctx, &config, 6_000_000.into(), fees).unwrap();
        fees = receipt.fees;
        assert_eq!(fees, block["fees"].as_u64().unwrap().into());
        assert!(receipt.transactions.rejected.is_empty());
        assert_eq!(receipt.transactions.accepted.len(), body.len());
        assert_eq!(receipt.transactions.events.len(), body.len());
        for (event, signed) in receipt.transactions.events.iter().zip(&body) {
            assert_eq!(event.transaction_hash, signed.hash());
            assert_eq!(event.transaction_type, TransactionKind::NamePreclaim);
            assert!(
                matches!(&event.value,transactions::Event::Primitive(Event::FeeDebit{amount,..}) if *amount==20_000.into())
            );
        }
        assert_eq!(trees.accounts.root_hash(), Some(hash(&block["accounts"])));
        assert_eq!(trees.names.root_hash(), Some(hash(&block["names"])));
        assert_eq!(trees.names.cache_root_hash(), Some(hash(&block["cache"])));
        assert_eq!(trees.roots().hash(), hash(&block["state"]));
    }
    // First preclaim needs one absence check and one write traversal.
    // Later inserts start from a new root.
    assert_eq!(reads.get(), 2);
}

// The first two complete microblocks at mainnet key 19,913. Only nodes on
// the touched paths are supplied. The roots retain all untouched subtrees.
#[test]
fn consecutive_preclaim_batches_preserve_mainnet_and_expiration_roots() {
    let case: Value =
        serde_json::from_slice(include_bytes!("../fixtures/roma_preclaim_batch.json")).unwrap();
    assert_eq!(case["height"], 19_913);
    assert_eq!(
        case["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["signed"].as_array().unwrap().len())
            .collect::<Vec<_>>(),
        [1, 5]
    );
    run(&case);
}

#[test]
fn existing_commitment_and_wrong_object_leave_the_preclaim_unchanged() {
    use ae_state::names::{Commitment, Name};
    use ae_tx::NameOperation;
    let case: Value =
        serde_json::from_slice(include_bytes!("../fixtures/roma_preclaim_batch.json")).unwrap();
    let raw = bytes(&case["blocks"][0]["signed"][0]);
    let signed = SignedTransaction::<NameTransaction>::decode(&raw).unwrap();
    let tx = signed.transaction();
    let NameOperation::Preclaim { commitment } = tx.operation() else {
        panic!("expected preclaim")
    };
    let who = tx.account();
    let mut sender = Account::new(who, 1_000_000.into());
    sender.set_nonce(12.into());
    let mut accounts = Accounts::default();
    accounts.enter(&sender).unwrap();
    let mut names = Names::default();
    let existing = Commitment::new(*commitment, who, 300.into(), 19_912.into());
    names.insert_commitment(&existing).unwrap();
    for wrong_kind in [false, true] {
        if wrong_kind {
            names
                .enter_name(&Name::new(*commitment, who, 25_000.into()))
                .unwrap();
        }
        let before = (
            accounts.root_hash(),
            names.root_hash(),
            names.cache_root_hash(),
        );
        let error = names::execute_signed(
            &signed,
            &mut accounts,
            &mut names,
            &NetworkProfile::mainnet(),
            &Context::transaction(19_913, Protocol::Roma),
        )
        .unwrap_err();
        if wrong_kind {
            assert!(matches!(error, ae_execution::Error::Name(_)));
        } else {
            assert_eq!(
                error,
                ae_execution::Error::Naming(names::Failure::CommitmentAlreadyPresent)
            );
        }
        assert_eq!(
            names.insert_commitment(&existing),
            Err(ae_state::names::Error::AlreadyPresent)
        );
        assert_eq!(
            (
                accounts.root_hash(),
                names.root_hash(),
                names.cache_root_hash()
            ),
            before
        );
    }
}
