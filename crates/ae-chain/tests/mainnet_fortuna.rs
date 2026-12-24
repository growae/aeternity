use ae_chain::rewards::{self, History, Policy, Record, Schedule};
use ae_codec::headers::{Header, HeaderMode};
use ae_protocol::{MAINNET_GENESIS_HASH, NetworkProfile, coinbase};
use ae_state::{Trees, accounts::Account};
use ae_types::{AccountPublicKey, Hash256, Unsigned};

fn amount(value: &str) -> Unsigned {
    Unsigned::from_decimal(value).unwrap()
}

fn account(address: &str, balance: &str, nonce: u64) -> Account {
    let key = AccountPublicKey(hex::decode(address).unwrap().try_into().unwrap());
    let mut account = Account::new(key, amount(balance));
    account.set_nonce(nonce.into());
    account
}

// Only the two beneficiaries are materialized. Their starting balances and
// nonces are taken immediately before the key at 90,980.
#[test]
fn mainnet_fortuna_first_protocol_payment_uses_the_opening_key_version() {
    let raw = include_bytes!("fixtures/mainnet_fortuna_reward_headers.json");
    let headers: Vec<String> = serde_json::from_slice(raw).unwrap();
    assert_eq!(headers.len(), 183);
    let network = NetworkProfile::mainnet();
    let policy = Policy::for_network(&network, None);
    let mut history = History::new();
    let mut ids = Vec::new();
    for (offset, encoded) in headers.iter().enumerate() {
        let bytes = hex::decode(encoded).unwrap();
        let header = Header::decode(&bytes, HeaderMode::ProofOfWork).unwrap();
        assert_eq!(header.encode().unwrap(), bytes);
        let id = header.hash().unwrap();
        let Header::Key(key) = header else { panic!() };
        let height = 90_799 + offset as u64;
        assert_eq!(key.common.height, height);
        assert_eq!(
            key.common.version,
            network.scheduled_protocol_at(height) as u32
        );
        if let Some(parent) = ids.last() {
            assert_eq!(&Hash256(key.common.previous_key_hash), parent);
        }
        // The first generation is empty. The next has four spends.
        let fees = match height {
            90_800 => Some(0.into()),
            90_801 => Some(100_900_000_005_280u64.into()),
            _ => None,
        };
        let record = Record {
            header: key,
            fees,
            reported_fraud: (90_801..=90_803).contains(&height).then_some(false),
        };
        assert!(history.insert(id, record).is_none());
        ids.push(id);
    }
    assert_eq!(
        hex::encode(ids[182].0),
        "d3944ef0f8079f5f135bd70051667840a47b5b2a9aabf95597d734f359ca165f"
    );
    let schedule = Schedule {
        history: &history,
        delay: coinbase::REWARD_DELAY,
        policy: &policy,
        max_history: history.len(),
        genesis_hash: MAINNET_GENESIS_HASH,
    };
    let mut trees: Trees = Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let miner = account(
        "684175ae31fb1dca45ae93383c96bcf7955596945866bad057654e6fbd059065",
        "469215552582998664733643",
        213_796,
    );
    let developer = account(
        "acf180557468778fc56904c0e0cfc88ae6546f265921ef15c9b7b9d1133c6d88",
        "0",
        1,
    );
    trees.accounts.enter(&miner).unwrap();
    trees.accounts.enter(&developer).unwrap();
    // Both mining shares go to the same address. Check their rounding
    // independently as well as the resulting combined balance.
    for (index, (balance, share)) in [
        ("469559552582998664733643", "0"),
        ("469866056672900564738348", "37496010998100000575"),
    ]
    .into_iter()
    .enumerate()
    {
        let current = &history[&ids[181 + index]].header;
        let award = rewards::grant(&mut trees, current, false, &schedule)
            .unwrap()
            .unwrap();
        assert_eq!((award.first, award.second), (ids[index], ids[index + 1]));
        let m = miner.public_key();
        let d = developer.public_key();
        if index == 0 {
            assert_eq!(
                award.beneficiaries,
                [(m, 0.into()), (m, amount("344000000000000000000"))]
            );
        } else {
            assert_eq!(
                award.beneficiaries,
                [
                    (m, amount("35960760001882")),
                    (m, amount("306504053941140002823")),
                    (d, amount(share)),
                ]
            );
        }
        for (key, expected, nonce) in [(m, balance, 213_796u64), (d, share, 1)] {
            let row = trees.accounts.lookup(key).unwrap().unwrap();
            assert_eq!(row.balance(), &amount(expected));
            assert_eq!(row.nonce(), &nonce.into());
        }
    }
}

// A synthetic fee of 19 distinguishes per-beneficiary truncation from a
// single division of the combined reward. The historical fee does not.
#[test]
fn fortuna_floors_each_mining_share_before_combining_the_protocol_payment() {
    let network = NetworkProfile::mainnet();
    let policy = Policy::for_network(&network, None);
    let reward = coinbase::mining_reward(&90_801u64.into());
    let parts = rewards::calculate(false, false, &19.into(), &reward, &0.into(), false);
    assert_eq!(parts.first, 7.into());
    assert_eq!(parts.second, reward.add(&12.into()));
    let ((older, newer), payments) = policy.split(
        &parts.first,
        &parts.second,
        network.scheduled_protocol_at(90_800),
    );
    assert_eq!(older, 7.into());
    assert_eq!(newer, amount("306504000000000000011"));
    let [(_, paid)] = payments.as_slice() else {
        panic!()
    };
    assert_eq!(paid, &amount("37496000000000000001"));
    let combined = reward
        .add(&19.into())
        .mul_u64(109)
        .div_rem_u64(1000)
        .unwrap()
        .0;
    assert_eq!(combined, paid.add(&1.into()));
}
