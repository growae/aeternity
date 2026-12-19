use ae_crypto::Ed25519SecretKey;
use ae_execution::{Context, Error, execute_signed_spend, process_spend};
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::accounts::{Account, Accounts};
use ae_trie::{MemoryStore, NodeReader, NodeWriter, Trie};
use ae_tx::{CanonicalTransaction, SignedTransaction, Spend};
use ae_types::{AccountPublicKey, Hash256, Id, IdTag};
use std::{cell::Cell, rc::Rc};

struct FaultStore {
    inner: MemoryStore,
    remaining: Rc<Cell<usize>>,
}
impl NodeReader for FaultStore {
    fn node(&self, h: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        self.inner.node(h)
    }
}
impl NodeWriter for FaultStore {
    fn put_node(&mut self, h: Hash256, b: Vec<u8>) -> Result<(), ae_trie::Error> {
        if self.remaining.get() == 0 {
            return Err(ae_trie::Error::Backend("injected write failure".into()));
        }
        self.remaining.set(self.remaining.get() - 1);
        self.inner.put_node(h, b)
    }
}
#[test]
fn backend_failures_do_not_publish_partial_account_updates() {
    let sender = AccountPublicKey([1; 32]);
    let recipient = AccountPublicKey([2; 32]);
    let mut base = Accounts::default();
    base.enter(&Account::new(sender, 1_000_000_000_000u64.into()))
        .unwrap();
    base.enter(&Account::new(recipient, 7.into())).unwrap();
    let root = base.root_hash();
    let mut tx = Spend::new(sender, Id::new(IdTag::Account, recipient.0)).unwrap();
    tx.set_fee(100_000_000_000u64.into());
    tx.set_amount(17.into());
    tx.set_nonce(1.into());
    let mut failures = 0;
    let mut successes = 0;
    for budget in 0..20 {
        let remaining = Rc::new(Cell::new(budget));
        let store = FaultStore {
            inner: base.tree().store().clone(),
            remaining,
        };
        let mut accounts = Accounts::from_root(root, store).unwrap();
        let result = process_spend(
            &tx,
            &mut accounts,
            &Trie::default(),
            &Context::transaction(1, Protocol::Ceres),
        );
        if result.is_err() {
            failures += 1;
            assert_eq!(accounts.root_hash(), root);
            assert_eq!(
                accounts.lookup(sender).unwrap(),
                base.lookup(sender).unwrap()
            );
            assert_eq!(
                accounts.lookup(recipient).unwrap(),
                base.lookup(recipient).unwrap()
            );
        } else {
            successes += 1;
            assert_eq!(
                accounts.lookup(recipient).unwrap().unwrap().balance(),
                &24.into()
            );
        }
    }
    assert!(failures > 1 && successes > 1);
}
#[test]
fn signature_failure_and_signed_success_have_atomic_state_and_hash() {
    let key = Ed25519SecretKey::from_seed(&[7; 32]);
    let sender = key.public_key();
    let network = NetworkProfile::mainnet();
    let mut accounts = Accounts::default();
    accounts
        .enter(&Account::new(sender, 1_000_000_000_000u64.into()))
        .unwrap();
    let mut tx = Spend::new(sender, Id::new(IdTag::Account, [8; 32])).unwrap();
    tx.set_nonce(1.into());
    tx.set_amount(100.into());
    tx.set_fee(100_000_000_000u64.into());
    let mut payload = network.signing_prefix(false);
    payload.extend_from_slice(&tx.encode());
    let signed = SignedTransaction::new(tx.clone(), vec![key.sign(&payload)]);
    let context = Context::transaction(1, Protocol::Ceres);
    let root = accounts.root_hash();
    assert!(matches!(
        execute_signed_spend(
            &signed,
            &mut accounts,
            &Trie::default(),
            &NetworkProfile::uat(),
            &context
        ),
        Err(Error::Signature(_))
    ));
    assert_eq!(accounts.root_hash(), root);
    let receipt =
        execute_signed_spend(&signed, &mut accounts, &Trie::default(), &network, &context).unwrap();
    assert_eq!(receipt.transaction_hash, Some(signed.hash()));
    assert_eq!(
        accounts
            .lookup(AccountPublicKey([8; 32]))
            .unwrap()
            .unwrap()
            .balance(),
        &100.into()
    );
}

mod batches {
    use super::*;
    use ae_execution::transactions::{self, Config, batch};
    use ae_state::Trees;
    use ae_trie::Overlay;
    use ae_tx::{Transaction, TransactionLeaf};
    use num_bigint::BigInt;

    #[derive(Debug, Default)]
    struct Counted(Rc<Cell<usize>>);

    impl Clone for Counted {
        fn clone(&self) -> Self {
            self.0.set(self.0.get() + 1);
            Self(self.0.clone())
        }
    }

    impl NodeReader for Counted {
        fn node(&self, _: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
            Ok(None)
        }
    }

    type State = Trees<Overlay<Counted>, Overlay<Counted>>;

    fn initial(key: &Ed25519SecretKey) -> State {
        let store = Overlay::new(Counted::default(), Default::default());
        let mut trees = Trees::from_roots_lazy(&Default::default(), None, None, store);
        trees
            .accounts
            .enter(&Account::new(key.public_key(), 100_000_000.into()))
            .unwrap();
        trees
    }

    fn payment(key: &Ed25519SecretKey, nonce: u8, extra: usize) -> SignedTransaction<Transaction> {
        let mut spend = Spend::new(key.public_key(), Id::new(IdTag::Account, [nonce; 32])).unwrap();
        spend.set_nonce(u64::from(nonce).into());
        spend.set_amount(if extra == 0 { 100.into() } else { 101.into() });
        spend.set_fee(100_000.into());
        spend.set_payload(vec![1; extra]);
        let tx = Transaction::new(TransactionLeaf::Spend(spend));
        let mut payload = NetworkProfile::mainnet().signing_prefix(false);
        payload.extend_from_slice(&tx.encode());
        SignedTransaction::new(tx, vec![key.sign(&payload)])
    }

    #[test]
    fn strict_payments_share_one_working_state_and_rollback_on_last_gas_check() {
        let key = Ed25519SecretKey::from_seed(&[7; 32]);
        let network = NetworkProfile::mainnet();
        let config = Config::primitives(&network);
        let context = Context::transaction(7839, Protocol::Roma);
        let signed: Vec<_> = (1..=99).map(|n| payment(&key, n, 0)).collect();
        let mut trees = initial(&key);
        let mut expected = trees.clone();
        let mut gas = BigInt::from(0);
        for tx in &signed {
            let receipt =
                transactions::execute_signed(tx, &mut expected, &context, &config).unwrap();
            gas += BigInt::from_bytes_be(num_bigint::Sign::Plus, receipt.gas.as_bytes());
        }

        let before = trees.clone();
        let clones = trees.accounts.tree().store().base().0.clone();
        clones.set(0);
        let error = batch::apply_micro(&signed, &mut trees, &context, &config, &gas - 1, 7.into())
            .unwrap_err();
        assert_eq!(error.index, 98);
        assert!(matches!(error.failure, batch::Failure::GasLimitExceeded));
        assert_eq!(trees.roots(), before.roots());
        assert_eq!(
            trees.accounts.tree().store().pending(),
            before.accounts.tree().store().pending()
        );
        let batch_clones = clones.get();

        clones.set(0);
        let result =
            batch::apply_micro(&signed, &mut trees, &context, &config, gas, 7.into()).unwrap();
        assert_eq!(clones.get(), batch_clones);
        clones.set(0);
        let _snapshot = before.clone();
        assert_eq!(batch_clones, clones.get());
        assert_eq!(result.transactions.accepted.len(), 99);
        assert_eq!(result.transactions.remaining_gas, Some(0.into()));
        assert_eq!(result.fees, BigInt::from(9_900_007));
        assert_eq!(trees.roots(), expected.roots());
        assert_eq!(
            trees.accounts.tree().store().pending(),
            expected.accounts.tree().store().pending()
        );
    }

    #[test]
    fn rejected_spend_leaves_no_nodes_or_events_before_same_nonce_retry() {
        let key = Ed25519SecretKey::from_seed(&[7; 32]);
        let network = NetworkProfile::mainnet();
        let config = Config::primitives(&network);
        let context = Context::transaction(7839, Protocol::Roma);
        let first = payment(&key, 1, 0);
        let second = payment(&key, 2, 0);
        let oversized = payment(&key, 2, 128);
        let mut trees = initial(&key);
        let mut expected = trees.clone();
        let limit = BigInt::from(6_000_000);
        let good = batch::apply_micro(
            &[first.clone(), second.clone()],
            &mut expected,
            &context,
            &config,
            limit.clone(),
            0.into(),
        )
        .unwrap();
        let gas = limit - good.transactions.remaining_gas.unwrap();
        let options = batch::Options {
            mode: batch::Mode::SkipInvalid,
            ..batch::Options::strict_block(gas)
        };
        let receipt = batch::apply(
            &[first, oversized, second],
            &mut trees,
            &context,
            &config,
            &options,
        )
        .unwrap();
        assert!(matches!(
            receipt.rejected.as_slice(),
            [(
                1,
                batch::Rejection::Failure(batch::Failure::GasLimitExceeded)
            )]
        ));
        assert_eq!(
            receipt.accepted.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
            [0, 2]
        );
        assert_eq!(receipt.remaining_gas, Some(0.into()));
        assert_eq!(receipt.events, good.transactions.events);
        assert_eq!(trees.roots(), expected.roots());
        assert_eq!(
            trees.accounts.tree().store().pending(),
            expected.accounts.tree().store().pending()
        );
    }
}
