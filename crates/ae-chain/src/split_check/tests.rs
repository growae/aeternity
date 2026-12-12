use super::*;
use std::collections::BTreeMap;
mod native;
mod repository;

#[derive(Default)]
struct Script {
    fortuna: Option<u64>,
    delay: u64,
    selected: BTreeMap<i128, Hash256>,
    states: BTreeMap<Hash256, BTreeMap<Vec<u8>, Unsigned>>,
    fees: BTreeMap<Hash256, Unsigned>,
    coins: BTreeMap<u64, Unsigned>,
    fraud: BTreeMap<Hash256, bool>,
    previous: BTreeMap<Hash256, Hash256>,
    trace: Vec<String>,
    fail: Option<String>,
    remaining: Option<usize>,
}
fn hash(n: u8) -> Hash256 {
    Hash256([n; 32])
}
impl Script {
    fn event(&mut self, event: String) -> Result<(), Error> {
        self.trace.push(event.clone());
        if self.fail.as_ref() == Some(&event) {
            return Err(Error::Backend(repo::Error::Backend(
                "scripted callback".into(),
            )));
        }
        Ok(())
    }
    fn run(&mut self, height: i128, operation: Operation) -> Result<Reply, Error> {
        evaluate(self, &Request { height, operation }, Limits::default())
    }
    fn one() -> Self {
        Self {
            fortuna: Some(0),
            delay: 2,
            selected: BTreeMap::from([(2, hash(1))]),
            fees: BTreeMap::from([(hash(1), 25.into())]),
            coins: BTreeMap::from([(1, 19.into())]),
            fraud: BTreeMap::from([(hash(1), false), (hash(0), false)]),
            previous: BTreeMap::from([(hash(1), hash(0))]),
            ..Default::default()
        }
    }
}
impl Source for Script {
    type State = Hash256;
    fn check(&mut self) -> Result<(), Error> {
        if let Some(n) = &mut self.remaining {
            *n = n.checked_sub(1).ok_or(Error::Interrupted)?;
        }
        Ok(())
    }
    fn fortuna_height(&mut self) -> Result<Option<u64>, Error> {
        self.event("fortuna".into())?;
        Ok(self.fortuna)
    }
    fn reward_delay(&mut self) -> Result<u64, Error> {
        self.event("delay".into())?;
        Ok(self.delay)
    }
    fn selected_previous(&mut self, height: i128) -> Result<Option<Hash256>, Error> {
        self.event(format!("selected:{height}"))?;
        Ok(self.selected.get(&height).copied())
    }
    fn state(&mut self, hash: Hash256) -> Result<Option<Hash256>, Error> {
        self.event(format!("state:{}", hash.0[0]))?;
        Ok(self.states.contains_key(&hash).then_some(hash))
    }
    fn account(&mut self, state: Hash256, key: &[u8]) -> Result<Option<Unsigned>, Error> {
        self.event(format!("account:{}", key.len()))?;
        Ok(self.states[&state].get(key).cloned())
    }
    fn fees(&mut self, hash: Hash256) -> Result<Option<Unsigned>, Error> {
        self.event(format!("fees:{}", hash.0[0]))?;
        Ok(self.fees.get(&hash).cloned())
    }
    fn coinbase(&mut self, height: u64) -> Result<Unsigned, Error> {
        self.event(format!("coinbase:{height}"))?;
        Ok(self.coins[&height].clone())
    }
    fn fraud(&mut self, hash: Hash256) -> Result<Option<bool>, Error> {
        self.event(format!("fraud:{}", hash.0[0]))?;
        Ok(self.fraud.get(&hash).copied())
    }
    fn previous_key(&mut self, hash: Hash256) -> Result<Option<Hash256>, Error> {
        self.event(format!("previous:{}", hash.0[0]))?;
        Ok(self.previous.get(&hash).copied())
    }
}

#[test]
fn all_six_operations_preserve_named_accounts_balance_first_and_individual_floors() {
    let mut source = Script::one();
    // H=3 balance resolves H+1=4. The reward row instead resolves 2.
    source.selected.insert(4, hash(3));
    source.states.insert(
        hash(3),
        BTreeMap::from([
            (api::decode(MAINNET_ACCOUNT).unwrap().1, 4.into()),
            (api::decode(TESTNET_ACCOUNT).unwrap().1, 5.into()),
        ]),
    );
    for (operation, expected) in [
        (Operation::Rewards, Reply::Amount(4.into())),
        (Operation::BalanceMainnet, Reply::Amount(4.into())),
        (Operation::BalanceTestnet, Reply::Amount(5.into())),
        (
            Operation::Balance(MAINNET_ACCOUNT.into()),
            Reply::Amount(4.into()),
        ),
        (Operation::RunMainnet, Reply::Matches(true)),
        (Operation::RunTestnet, Reply::Matches(false)),
    ] {
        source.trace.clear();
        assert_eq!(source.run(3, operation.clone()).unwrap(), expected);
        if matches!(operation, Operation::RunMainnet | Operation::RunTestnet) {
            assert_eq!(
                &source.trace[..4],
                ["selected:4", "state:3", "account:32", "fortuna"]
            );
        }
    }
    source.trace.clear();
    assert_eq!(
        source.run(3, Operation::Rewards).unwrap(),
        Reply::Amount(4.into())
    );
    assert_eq!(
        source.trace,
        [
            "fortuna",
            "delay",
            "selected:2",
            "fees:1",
            "coinbase:1",
            "fraud:1",
            "previous:1",
            "fraud:0"
        ]
    );
    // floor(10*109/1000)+floor(15*109/1000)+floor(19*109/1000)=4;
    // aggregating all three amounts before rounding would incorrectly give 5.
}

#[test]
fn range_boundaries_and_multiple_rows_are_inclusive_without_state_reads() {
    let mut source = Script::one();
    assert_eq!(
        source.run(2, Operation::Rewards).unwrap(),
        Reply::Amount(0.into())
    );
    assert_eq!(source.trace, ["fortuna", "delay"]);
    source.trace.clear();
    assert_eq!(source.run(1, Operation::Rewards), Err(Error::InvalidRange));
    assert_eq!(source.trace, ["fortuna", "delay"]);
    source.selected.insert(3, hash(2));
    source.fees.insert(hash(2), 9.into());
    source.coins.insert(2, 1000.into());
    source.fraud.insert(hash(2), false);
    source.previous.insert(hash(2), hash(1));
    source.trace.clear();
    assert_eq!(
        source.run(4, Operation::Rewards).unwrap(),
        Reply::Amount(113.into())
    );
    assert_eq!(
        &source.trace[8..],
        [
            "selected:3",
            "fees:2",
            "coinbase:2",
            "fraud:2",
            "previous:2",
            "fraud:1"
        ]
    );
    source.fortuna = None;
    source.trace.clear();
    assert_eq!(
        source.run(0, Operation::Rewards),
        Err(Error::MissingFortuna)
    );
    assert_eq!(source.trace, ["fortuna"]);
}

#[test]
fn missing_state_precedes_identifier_decode_and_foreign_prefix_keeps_payload() {
    let mut source = Script::one();
    assert_eq!(
        source.run(1, Operation::Balance("bad".into())),
        Err(Error::MissingState(hash(1)))
    );
    assert_eq!(source.trace, ["selected:2", "state:1"]);
    source
        .states
        .insert(hash(1), BTreeMap::from([(vec![7; 32], 81.into())]));
    source.trace.clear();
    assert_eq!(
        source.run(1, Operation::Balance("bad".into())),
        Err(Error::InvalidIdentifier)
    );
    assert_eq!(source.trace, ["selected:2", "state:1"]);
    let key = api::encode(api::ApiType::KeyBlockHash, &[7; 32]);
    assert_eq!(
        source.run(1, Operation::Balance(key)).unwrap(),
        Reply::Amount(81.into())
    );
    source.fortuna = None;
    source.selected.clear();
    source.trace.clear();
    assert_eq!(
        source.run(3, Operation::RunMainnet),
        Err(Error::MissingSelected(4))
    );
    assert_eq!(source.trace, ["selected:4"]);
}

#[test]
fn fee_coinbase_and_both_fraud_failures_keep_native_callback_order() {
    for (fault, expected, last) in [
        ("fees", Error::MissingFees(hash(1)), "fees:1"),
        (
            "fraud-current-absent",
            Error::Fraud {
                key: hash(1),
                value: None,
            },
            "fraud:1",
        ),
        (
            "fraud-current-true",
            Error::Fraud {
                key: hash(1),
                value: Some(true),
            },
            "fraud:1",
        ),
        ("header", Error::MissingHeader(hash(1)), "previous:1"),
        (
            "fraud-previous-absent",
            Error::Fraud {
                key: hash(0),
                value: None,
            },
            "fraud:0",
        ),
        (
            "fraud-previous-true",
            Error::Fraud {
                key: hash(0),
                value: Some(true),
            },
            "fraud:0",
        ),
    ] {
        let mut source = Script::one();
        match fault {
            "fees" => {
                source.fees.clear();
            }
            "fraud-current-absent" => {
                source.fraud.remove(&hash(1));
            }
            "fraud-current-true" => {
                source.fraud.insert(hash(1), true);
            }
            "header" => {
                source.previous.clear();
            }
            "fraud-previous-absent" => {
                source.fraud.remove(&hash(0));
            }
            "fraud-previous-true" => {
                source.fraud.insert(hash(0), true);
            }
            _ => unreachable!(),
        }
        assert_eq!(source.run(3, Operation::Rewards), Err(expected));
        assert_eq!(source.trace.last().unwrap(), last);
    }
    let mut source = Script::one();
    source.fail = Some("coinbase:1".into());
    assert!(matches!(
        source.run(3, Operation::Rewards),
        Err(Error::Backend(_))
    ));
    assert_eq!(source.trace.last().unwrap(), "coinbase:1");
}

#[test]
fn row_integer_and_cancellation_limits_never_return_a_partial_sum() {
    let mut source = Script::one();
    let request = Request {
        height: 3,
        operation: Operation::Rewards,
    };
    assert_eq!(
        evaluate(
            &mut source,
            &request,
            Limits {
                rows: 0,
                ..Default::default()
            }
        ),
        Err(Error::ResourceLimit)
    );
    assert_eq!(source.trace, ["fortuna", "delay"]);
    source.trace.clear();
    source
        .fees
        .insert(hash(1), Unsigned::from_field_bytes(&vec![1; 4097]).unwrap());
    assert_eq!(
        evaluate(&mut source, &request, Limits::default()),
        Err(Error::ResourceLimit)
    );
    assert_eq!(source.trace.last().unwrap(), "fees:1");
    source.trace.clear();
    source.remaining = Some(0);
    assert_eq!(source.run(3, Operation::Rewards), Err(Error::Interrupted));
    assert!(source.trace.is_empty());
}
