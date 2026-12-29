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

    #[test]
    fn roma_17332_spend_accepts_exact_ttl_and_rejects_next_height() {
        // Last transaction in micro 17,332/0. Neither account was changed
        // by the 35 preceding preclaims. Replay the signed bytes from the
        // same two account images, changing only the execution height.
        let raw = hex::decode(concat!(
            "f8a20b01f842b84079453dab4e8259f8ffcd2dd435a15d918235b7a920e8116c",
            "ffaa5114f337313d97b376e5e4c3fc1ae732bd95a8f341959289f60d69561735",
            "b48de3d915aa2f06b85af8580c01a101e53e5ead262bcf6cb8dde23683e56bf8",
            "d028e794ce9e3f8fac807e9eceed69c4a1010d584a4cbbfd9a4878d816512894",
            "e65918e54fae13df39a6f520fc90caea2fb08975544e88d0640c0000824f2482",
            "43bc0480",
        ))
        .unwrap();
        let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
        assert_eq!(signed.encode(), raw);
        let TransactionLeaf::Spend(spend) = signed.transaction().leaf() else {
            panic!("expected a spend");
        };
        assert_eq!(spend.ttl(), &17_340.into());
        assert_eq!(spend.nonce(), &4.into());
        assert_eq!(spend.fee(), &20_260.into());
        let sender = spend.sender();
        let recipient = AccountPublicKey(spend.recipient().value);
        let image =
            |key, encoded: &str| Account::deserialize(key, &hex::decode(encoded).unwrap()).unwrap();
        let from = image(sender, "cd0a01038975544e89b938b02294");
        let to = image(recipient, "cf0a014e8b03d133bcc6bf7ab974a408");
        let mut initial =
            Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
        initial.accounts.enter(&from).unwrap();
        initial.accounts.enter(&to).unwrap();
        let network = NetworkProfile::mainnet();
        let config = Config::primitives(&network);
        let apply = |height, trees: &mut Trees| {
            batch::apply_micro(
                std::slice::from_ref(&signed),
                trees,
                &Context::transaction(height, Protocol::Roma),
                &config,
                6_000_000.into(),
                0.into(),
            )
        };

        for height in [17_332, 17_340] {
            let mut trees = initial.clone();
            let receipt = apply(height, &mut trees).unwrap();
            assert_eq!(receipt.fees, BigInt::from(20_260));
            assert!(receipt.transactions.rejected.is_empty());
            let [(0, tx)] = receipt.transactions.accepted.as_slice() else {
                panic!("expected one accepted spend");
            };
            assert_eq!(tx.transaction_hash, Some(signed.hash()));
            let paid = trees.accounts.lookup(sender).unwrap().unwrap();
            let credited = trees.accounts.lookup(recipient).unwrap().unwrap();
            assert_eq!(paid.nonce(), &4.into());
            assert_eq!(credited.nonce(), to.nonce());
            let debit = spend.amount().add(spend.fee());
            assert_eq!(&paid.balance().add(&debit), from.balance());
            assert_eq!(&to.balance().add(spend.amount()), credited.balance());
            assert_eq!(
                hex::encode(paid.serialize().unwrap()),
                "c90a010485e8d4a3d370"
            );
            assert_eq!(
                hex::encode(credited.serialize().unwrap()),
                "cf0a014e8b03d1a91115484b1d80a408"
            );
        }

        let mut trees = initial.clone();
        let error = apply(17_341, &mut trees).unwrap_err();
        assert_eq!(error.index, 0);
        assert!(matches!(error.failure,
            batch::Failure::Transaction(cause) if matches!(*cause,transactions::Error::Primitive(Error::TtlExpired))
        ));
        assert_eq!(trees.roots(), initial.roots());
        assert_eq!(trees.accounts.lookup(sender).unwrap(), Some(from));
        assert_eq!(trees.accounts.lookup(recipient).unwrap(), Some(to));
    }

    #[test]
    fn roma_forwarded_spend_preserves_large_amount_and_rolls_back_at_second_expiry() {
        // The only transactions in micros 18,629/0 and 18,639/0.
        let decode = |encoded: &str| {
            let raw = hex::decode(encoded).unwrap();
            let tx = SignedTransaction::<Transaction>::decode(&raw).unwrap();
            assert_eq!(tx.encode(), raw);
            tx
        };
        let pair = [
            decode(concat!(
                "f8a70b01f842b84060ef45308f4d3ea8f5c0ab95e622dba4549f08d9fbe6fc79",
                "13d044d91099df29e0e58e7e2f6a1dd63c92eb7a247a0a69fede9696d1d4b8cd",
                "1e90e1d341c1b50cb85ff85d0c01a10158bc43a3c82c1585e3843b25f2d9ee7c",
                "0ec736387e8fba5a57492523f444b990a1019b26f11352fc6532021839477449",
                "f5cce8305148a571507337122e78c01279988903342d60dff196000082c29687",
                "1fffffffffffff0380"
            )),
            decode(concat!(
                "f8a90b01f842b84007805a70c8836ef690e65ff01f75ca023dc4eac6ae727588",
                "0e845bc1808d80efc1f05650233b4eb7371bebfea0881e5160637b798e244685",
                "fd559e42c7688e0bb861f85f0c01a1019b26f11352fc6532021839477449f5cc",
                "e8305148a571507337122e78c0127998a1010fc77520de829dc79dae2ecb3637",
                "48a5167d5f4d279e6db96c3899495d997c738903342d60dff195bd9882426882",
                "490103877472616e666572"
            )),
        ];
        let [
            TransactionLeaf::Spend(first),
            TransactionLeaf::Spend(second),
        ] = pair.each_ref().map(|tx| tx.transaction().leaf())
        else {
            panic!("expected spends")
        };
        let source = first.sender();
        let middle = second.sender();
        let target = AccountPublicKey(second.recipient().value);
        assert_eq!(middle, AccountPublicKey(first.recipient().value));
        assert_eq!(first.ttl(), &9_007_199_254_740_991u64.into());
        assert_eq!(second.ttl(), &18_689.into());
        assert_eq!(first.amount(), &second.amount().add(second.fee()));
        assert!(first.amount().to_u64().is_err());

        let mut initial =
            Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
        for (key, encoded) in [
            (source, "cd0a0102890334e11804db59c6b4"),
            (middle, "c80a0102843b9a8798"),
            (target, "ce0a010a8a01cb62adb4d91f661e50"),
        ] {
            let account = Account::deserialize(key, &hex::decode(encoded).unwrap()).unwrap();
            initial.accounts.enter(&account).unwrap();
        }
        let network = NetworkProfile::mainnet();
        let config = Config::primitives(&network);
        let apply = |height, txs: &[SignedTransaction<Transaction>], trees: &mut Trees| {
            batch::apply_micro(
                txs,
                trees,
                &Context::transaction(height, Protocol::Roma),
                &config,
                6_000_000.into(),
                0.into(),
            )
        };
        let image = |trees: &Trees, key| {
            hex::encode(
                trees
                    .accounts
                    .lookup(key)
                    .unwrap()
                    .unwrap()
                    .serialize()
                    .unwrap(),
            )
        };
        let mut actual = initial.clone();
        let credit = apply(18_629, &pair[..1], &mut actual).unwrap();
        assert_eq!(credit.fees, BigInt::from(49_814));
        assert_eq!(image(&actual, source), "cb0a010387b3b724e9c3041e");
        assert_eq!(image(&actual, middle), "cd0a01028903342d60e02d308798");
        let forward = apply(18_639, &pair[1..], &mut actual).unwrap();
        assert_eq!(forward.fees, BigInt::from(17_000));
        assert_eq!(image(&actual, middle), "c80a0103843b9a8798");
        assert_eq!(image(&actual, target), "ce0a010a8a01ce96db15b910fbdbe8");

        // Isolated strict batches at the second transaction's expiry boundary.
        let mut exact = initial.clone();
        let valid = apply(18_689, &pair, &mut exact).unwrap();
        assert_eq!(valid.fees, BigInt::from(66_814));
        assert_eq!(exact.roots(), actual.roots());
        let mut expired = initial.clone();
        let error = apply(18_690, &pair, &mut expired).unwrap_err();
        assert_eq!(error.index, 1);
        assert!(matches!(error.failure,
            batch::Failure::Transaction(cause) if matches!(*cause,transactions::Error::Primitive(Error::TtlExpired))
        ));
        assert_eq!(expired.roots(), initial.roots());
        for key in [source, middle, target] {
            assert_eq!(image(&expired, key), image(&initial, key));
        }
    }
}

// Three signed Roma spends between the same two accounts. Start from the
// incoming credit at 24,580 and compare the original account encodings.
#[test]
fn roma_drained_account_keeps_its_nonce_after_reopen_and_credit() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/mainnet_roma_zero_balance.json")).unwrap();
    let decode = |v: &serde_json::Value| hex::decode(v.as_str().unwrap()).unwrap();
    let steps = fixture["steps"].as_array().unwrap();
    let signed: Vec<_> = steps
        .iter()
        .map(|step| SignedTransaction::<Spend>::decode(&decode(&step["signed"])).unwrap())
        .collect();
    assert_eq!(signed.len(), 3);
    let a = signed[0].transaction().sender();
    let b = signed[1].transaction().sender();
    let mut accounts = Accounts::default();
    accounts
        .enter(&Account::deserialize(a, &decode(&fixture["initial"])).unwrap())
        .unwrap();
    assert!(accounts.lookup(b).unwrap().is_none());

    let network = NetworkProfile::mainnet();
    let names = Trie::default();
    for (i, height) in [24_584, 24_585, 24_594].into_iter().enumerate() {
        assert_eq!(steps[i]["height"], height);
        let context = Context::transaction(height, network.scheduled_protocol_at(height));
        execute_signed_spend(&signed[i], &mut accounts, &names, &network, &context).unwrap();
        accounts =
            Accounts::from_root(accounts.root_hash(), accounts.tree().store().clone()).unwrap();
        for (side, key) in [a, b].into_iter().enumerate() {
            let stored = accounts.lookup(key).unwrap().unwrap();
            assert_eq!(
                stored.serialize().unwrap(),
                decode(&steps[i]["after"][side])
            );
        }
        if i == 1 {
            let drained = accounts.lookup(b).unwrap().unwrap();
            assert_eq!(drained.balance(), &0.into());
            assert_eq!(drained.nonce(), &1.into());
        }
    }

    // After the credit the old debit is affordable again, but its nonce is spent.
    let root = accounts.root_hash();
    let context = Context::transaction(24_594, Protocol::Roma);
    assert!(matches!(
        execute_signed_spend(&signed[1], &mut accounts, &names, &network, &context),
        Err(Error::NonceAlreadyUsed)
    ));
    assert_eq!(accounts.root_hash(), root);
}
