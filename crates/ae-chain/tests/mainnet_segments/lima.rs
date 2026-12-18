use super::*;
use ae_chain::{
    execution::{Parent, PreviousGeneration},
    gas_prices::Stats,
    key as transition, rewards, transaction_info as info,
};
use ae_codec::api::{self, ApiType};
use ae_execution::transactions::{self, accounting};
use ae_protocol::Protocol;
use ae_state::{
    Trees,
    calls::{Call, Calls},
};
use ae_trie::MemoryStore;
use ae_tx::{SignedTransaction, Transaction};
use ae_types::{AccountPublicKey, Hash256, Unsigned};

// Independent roots of the cumulative calls trie after each FATE transaction.
const CALL_ROOTS: [&str; 8] = [
    "912964d0dca50cf950a87908ec38a703f2a81cb5d28f3411e8ae31e4672bf10e",
    "ab376a203bb39ea94480e752a42439938f43eaddb54c43ba57132092f9d0b8ac",
    "7dac38af9f2eb430b30e90fed7cc357ae0e59ce2e50e63fbda8981cd65f29c99",
    "4115ec54a0774c3ee8f9bf1709b4a1c211ba38ca30c6b1bb2ff7740a72226f8e",
    "44219b5e478329aeb90573dfd91fe60e933c573a4e4c2937740950d6b4c9eab6",
    "d428b70f9b32edbaf1845e830d32e724162f010cbe2e8cbde7c2262b3f9ba2f6",
    "d4815d99cdc1730e70ef244860f6ab8971cf99eed4c624a2257b7f98aba2ecb9",
    "579c783555b4fc6f55882b50745a28a7f039147cde11e61377fb55accf9460c1",
];

struct Receipts<'a> {
    block: Hash256,
    calls: &'a Calls,
}

impl info::Lookup for Receipts<'_> {
    fn contract(
        &mut self,
        target: [u8; 32],
        id: Hash256,
        block: Hash256,
    ) -> Result<Call, info::Error> {
        assert_eq!(block, self.block);
        self.calls
            .lookup(&target, id.0)
            .unwrap()
            .ok_or(info::Error::CallNotFound)
    }
    fn ga(&mut self, _: AccountPublicKey, _: Hash256, _: Hash256) -> Result<info::Ga, info::Error> {
        unreachable!("no generalized accounts in this generation")
    }
}

fn balances(accounts: &Value) -> BigInt {
    accounts
        .as_array()
        .unwrap()
        .iter()
        .map(|account| account["balance"].to_string().parse::<BigInt>().unwrap())
        .sum()
}

fn close_generation(g: &Value, parent: Parent<'_>, state: &Trees) {
    let next = key(&g["next_key"]);
    assert_eq!(
        next.common.previous_hash,
        parent.headers.previous.hash().unwrap().0
    );
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let mut policy = transition::Rules::new(rules(next.time), Hash256::ZERO);
    let prepare = |policy: &transition::Rules| {
        transition::prepare(state, &next, &parent, &Default::default(), &config, policy)
    };
    let roots = state.roots();
    // Only the calls tree is reconstructed. Default reward processing still
    // requires historical keys outside this fixture.
    assert!(matches!(prepare(&policy), Err(transition::Error::Rewards(
        rewards::Error::HistoryMissing(hash)
    )) if hash.0 == next.common.previous_key_hash));
    // Isolate fee collection and pruning by deferring rewards in this test.
    policy.reward_delay = next.common.height;
    policy.max_calls = 7;
    assert!(matches!(
        prepare(&policy),
        Err(transition::Error::GasFees(
            transition::GasFeesError::ResourceLimit
        ))
    ));
    policy.max_calls = 8;
    let prepared = prepare(&policy).unwrap();
    assert!(prepared.reward().is_none());
    let debit = balances(&g["seed"]) - balances(&g["public_accounts_after"]);
    assert_eq!(debit, BigInt::from(12_017_168_000_000_000u64));
    assert_eq!(&debit - parent.fees, BigInt::from(23_628_000_000_000u64));
    assert_eq!(
        prepared.fees().to_u64().unwrap(),
        u64::try_from(debit).unwrap()
    );
    assert_eq!(prepared.trees().calls.root_hash(), None);
    assert_eq!(state.roots(), roots);
}

#[test]
fn public_bodies_preserve_reservations_receipts_and_generation_fees() {
    let g: Value = serde_json::from_slice(include_bytes!(
        "../../../ae-execution/tests/fixtures/mainnet_lima_generation.json"
    ))
    .unwrap();
    let network = NetworkProfile::mainnet();
    let leader = key(&g["key"]);
    let height = Unsigned::from(leader.common.height);
    let mut previous = Header::Key(leader.clone());
    let mut state = Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    let (mut reserved, mut used, mut fees) = (BigInt::ZERO, BigInt::ZERO, BigInt::ZERO);
    let (mut calls, mut count) = (0, 0);
    let rows = g["rows"].as_array().unwrap();
    for (i, row) in rows.iter().enumerate() {
        let current = header(&row["header"]);
        let block = current.hash().unwrap();
        let Header::Micro(micro) = &current else {
            panic!("expected microblock")
        };
        let steps = row["steps"].as_array().unwrap();
        let body = MicroBlock {
            header: micro.clone(),
            transactions: steps
                .iter()
                .map(|step| {
                    let wire =
                        api::decode_as(ApiType::Transaction, step["tx"].as_str().unwrap()).unwrap();
                    SignedTransaction::<Transaction>::decode(&wire).unwrap()
                })
                .collect(),
            proof: None,
        };
        let policy = rules(micro.time);
        admission::validate_pow_micro(&body, &network, Some(&previous), &policy).unwrap();
        headers::validate_context(
            &current,
            &Context {
                previous: &previous,
                previous_key: &leader,
                recent_keys: &[],
            },
            &Checkpoints::new(),
        )
        .unwrap();

        // Both admission and pre-Ceres gas-price statistics use the full
        // reservation, available before this microblock's receipts exist.
        let limit = admission::gas(&body).unwrap();
        let stats = Stats::transactions(
            &body.transactions,
            &height,
            Protocol::Lima,
            &state,
            &policy.configured_gas_limit,
            Default::default(),
            || Ok(()),
        )
        .unwrap();
        assert_eq!(stats.minimum, Some(1_000_000_000u64.into()));
        assert_eq!(stats.used, limit, "micro {i}");
        let mut refund = 0u64;
        let mut actual = BigInt::ZERO;
        for (step, signed) in steps.iter().zip(&body.transactions) {
            let tx = signed.transaction().view();
            let expected = if let Some(receipt) = step.get("call") {
                assert!(matches!(
                    accounting::used_gas(tx, &height, Protocol::Lima, &state),
                    Err(accounting::Error::MissingCall { .. })
                ));
                let id = bytes(&receipt["id"]).try_into().unwrap();
                let call = Call::deserialize(id, &bytes(&receipt["encoded"])).unwrap();
                let vm_used = receipt["public"]["gas_used"].as_u64().unwrap();
                assert_eq!(call.gas_used, Unsigned::from(vm_used));
                assert_eq!(call.gas_price, Unsigned::from(1_000_000_000u64));
                refund += 1_579_000 - vm_used;
                state.calls.insert(&call).unwrap();
                assert_eq!(
                    hex::encode(state.calls.root_hash().unwrap().0),
                    CALL_ROOTS[calls]
                );
                calls += 1;
                Ok(info::Info::Call(Box::new(call)))
            } else {
                Err(info::Error::WithoutInfo)
            };
            let mut provider = Receipts {
                block,
                calls: &state.calls,
            };
            assert_eq!(
                info::select(signed, block, &mut provider, Default::default()),
                expected
            );
            let gas = accounting::used_gas(tx, &height, Protocol::Lima, &state).unwrap();
            assert_eq!(gas, BigInt::from(step["used_gas"].as_u64().unwrap()));
            actual += gas;
            fees += accounting::deep_fee(tx, &state).unwrap();
            count += 1;
        }
        assert_eq!(actual, BigInt::from(row["gas"].as_u64().unwrap()));
        assert_eq!(fees, BigInt::from(row["fees"].as_u64().unwrap()));
        assert_eq!(limit, &actual + BigInt::from(refund));
        assert_eq!(
            admission::validate_body(&body, &actual, Default::default()),
            if refund == 0 {
                Ok(())
            } else {
                Err(BodyError::GasLimit)
            },
            "micro {i}"
        );
        reserved += limit;
        used += actual;
        previous = current;
    }
    assert_eq!((rows.len(), count, calls), (356, 460, 8));
    assert_eq!(reserved, BigInt::from(22_735_540));
    assert_eq!(used, BigInt::from(10_127_168));
    let parent = Parent {
        headers: Context {
            previous: &previous,
            previous_key: &leader,
            recent_keys: &[],
        },
        previous_generation: PreviousGeneration::Unavailable,
        fees,
        reported_fraud: false,
    };
    close_generation(&g, parent, &state);
}
