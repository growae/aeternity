// Admit all three Roma microblocks, then execute only the linked spends on
// four projected accounts. The first sender's image is from just before slot 12.
use super::reward_cases::{amount, owner};
use super::*;
use ae_execution::transactions::{self, batch};
use ae_protocol::Protocol;
use ae_state::{Trees, accounts::Account};
use ae_trie::MemoryStore;
use ae_tx::{Spend, TransactionLeaf};
use ae_types::IdTag;

fn admitted(
    row: &Value,
    net: &NetworkProfile,
    height: u64,
    index: usize,
    size: usize,
) -> MicroBlock {
    let leader = key(&row["leader"]);
    let mut previous = Header::Key(leader.clone());
    assert_eq!(leader.common.height, height);
    headers::validate_standalone(&previous, net, leader.time).unwrap();
    // At 18,982 the selected transfer follows five other microblocks.
    let prefix = row["prefix"].as_array().unwrap();
    assert_eq!(prefix.len(), index);
    let validate = |previous: &Header, h: &Header| {
        assert!(matches!(h, Header::Micro(_)));
        let ctx = Context {
            previous,
            previous_key: &leader,
            recent_keys: &[],
        };
        headers::validate_header(h, net, headers::timestamp(h), &ctx, &Checkpoints::new()).unwrap();
    };
    for h in prefix.iter().map(header) {
        validate(&previous, &h);
        previous = h;
    }
    let block = micro(row);
    let current = Header::Micro(block.header.clone());
    validate(&previous, &current);
    admission::validate_pow_micro(&block, net, Some(&previous), &rules(block.header.time)).unwrap();
    assert_eq!(current.hash().unwrap().0.as_slice(), bytes(&row["hash"]));
    assert_eq!(
        Block::Micro(block.clone()).encode().unwrap(),
        bytes(&row["block"])
    );
    assert_eq!(block.transactions.len(), size);
    for signed in &block.transactions {
        let sender = signed.transaction().view().origin().unwrap();
        signed
            .verify_signers(&[sender], net, Protocol::Roma, false)
            .unwrap();
    }
    block
}

fn check_accounts(state: &Trees, accounts: &[Value], step: usize) {
    for row in accounts {
        let pk = owner(row);
        let account = state.accounts.lookup(pk).unwrap().unwrap();
        assert_eq!(
            account.serialize().unwrap(),
            bytes(&row["images"][step]),
            "{pk:?} at step {step}"
        );
    }
}

const SLOTS: [usize; 3] = [12, 0, 0];

fn spend(block: &MicroBlock, i: usize) -> &Spend {
    let TransactionLeaf::Spend(tx) = block.transactions[SLOTS[i]].transaction().leaf() else {
        panic!("expected a spend at step {i}")
    };
    tx
}

#[test]
fn roma_forwarding_requires_both_prior_credits_across_generations() {
    let data: Value =
        serde_json::from_slice(include_bytes!("../fixtures/roma_forwarding.json")).unwrap();
    let net = NetworkProfile::mainnet();
    let rows = &data["blocks"];
    assert_eq!(rows.as_array().unwrap().len(), 3);
    let blocks = [
        admitted(&rows[0], &net, 18_923, 0, 194),
        admitted(&rows[1], &net, 18_982, 5, 1),
        admitted(&rows[2], &net, 18_994, 0, 1),
    ];
    let accounts = data["accounts"].as_array().unwrap();
    assert_eq!(accounts.len(), 4);
    assert_eq!(accounts.iter().map(owner).collect::<BTreeSet<_>>().len(), 4);
    let mut state: Trees =
        Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    for row in accounts {
        let account = Account::deserialize(owner(row), &bytes(&row["images"][0])).unwrap();
        state.accounts.enter(&account).unwrap();
    }
    check_accounts(&state, accounts, 0);
    let config = transactions::Config::primitives(&net);
    let apply = |i: usize, state: &mut Trees| {
        let block = &blocks[i];
        batch::apply_micro(
            std::slice::from_ref(&block.transactions[SLOTS[i]]),
            state,
            &ae_execution::Context::transaction(block.header.common.height, Protocol::Roma),
            &config,
            rules(block.header.time).configured_gas_limit,
            BigInt::ZERO,
        )
    };
    for (i, block) in blocks.iter().enumerate() {
        let tx = spend(block, i);
        let (value, fee, nonce, ttl, payload): (&str, u64, u64, u64, &[u8]) = match i {
            0 => ("60264261850000000000", 20_000, 5_958, 0, b""),
            1 => (
                "60000000000000000000",
                70_964,
                4,
                9_007_199_254_740_991,
                b"",
            ),
            _ => ("59999999999999983000", 17_000, 4, 19_042, b"tranfer"),
        };
        assert_eq!(
            block.transactions[SLOTS[i]].hash().0.as_slice(),
            bytes(&rows[i]["tx"])
        );
        assert_eq!(tx.sender(), owner(&accounts[i]));
        assert_eq!(tx.recipient().tag, IdTag::Account);
        assert_eq!(tx.recipient().value, owner(&accounts[i + 1]).0);
        assert_eq!(tx.amount(), &amount(value));
        assert_eq!(tx.fee(), &fee.into());
        assert_eq!(tx.nonce(), &nonce.into());
        assert_eq!(tx.ttl(), &ttl.into());
        assert_eq!(tx.payload(), payload);

        // Try the following signed payment in its own height context but
        // before its funding credit. Its sender already has the right nonce.
        if let Some(next) = blocks.get(i + 1) {
            let debit = spend(next, i + 1);
            let from = state.accounts.lookup(debit.sender()).unwrap().unwrap();
            assert_eq!(from.nonce().add(&1.into()), *debit.nonce());
            let required = debit.amount().add(debit.fee());
            let shortfall = ["59949414610000285974", "59999999999000017000"][i];
            assert_eq!(
                required.checked_sub(from.balance()).unwrap(),
                amount(shortfall)
            );
            assert!(from.balance().add(tx.amount()) >= required);
            let roots = state.roots();
            let error = apply(i + 1, &mut state).unwrap_err();
            assert_eq!(error.index, 0);
            let batch::Failure::Transaction(cause) = error.failure else {
                panic!("expected a rejected transaction")
            };
            assert!(matches!(
                *cause,
                transactions::Error::Primitive(ae_execution::Error::InsufficientFunds)
            ));
            assert_eq!(state.roots(), roots);
            check_accounts(&state, accounts, i);
        }
        let receipt = apply(i, &mut state).unwrap();
        assert_eq!(receipt.fees, BigInt::from(fee));
        assert_eq!(receipt.transactions.accepted.len(), 1);
        assert!(receipt.transactions.rejected.is_empty());
        check_accounts(&state, accounts, i + 1);
    }
}
