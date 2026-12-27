use super::*;
use ae_vm_fate::value::ObjectKind;

pub(super) const RESTAKING: &str =
    "1262bc6d5408a3c4e025aa0c15e64f69197cdb38911be5ad344a949779df3da6";
pub(super) const RECIPIENT: &str =
    "3ab9cc26e2e4142e800d629423642f49708b20f8f4eb368195b84efc64928a67";
pub(super) const PRODUCER: &str =
    "9035dd13c4c9eb3d8f71adf9cfd629abbcb6849a4d8ec9ed772996aaeab8fa65";
const LOCKED_9: u128 = 1_000_001_178_562_801_000;
const LOCKED_10: u128 = 2_000_002_358_178_201_000;
// The producer of key 25 receives 20% of key 24 fees at key 27.
// The new stake first applies to the lock for epoch 13.
const LOCKED_13: u128 = LOCKED_10 + 957_122_200_000;

// Key 25 has no fees to share with key 24. From that epoch onward
// the single restaking leader earns every coinbase, fee share and pin.
// Each payment at the end of epoch E is locked for E+4. Rebuild these
// amounts from canonical fees, independently of the staking contract.
fn weight(node: &Node, epoch: u64) -> u128 {
    match epoch {
        6..=8 => 1_000,
        9 => LOCKED_9,
        10..=12 => LOCKED_10,
        13..=26 => {
            let mut stake = BigInt::from(LOCKED_13);
            for e in 10..=epoch - 4 {
                stake += payout::distribution(node, 3 * e);
            }
            u128::try_from(stake).unwrap()
        }
        _ => unreachable!("fixture lock"),
    }
}

fn address(bytes: Vec<u8>) -> Fate {
    Fate::Object(ObjectKind::Address, ObjectPayload::Bytes(bytes))
}

// Keys 15..19 share one beneficiary. At key 24 that validator receives
// the key 19 coinbase and 10% of the key 20 fees. The other non-restaking
// validator receives the rest, including the delayed sixth pin.
pub(super) fn check(node: &Node, epoch: u64) {
    let view = node.db.view().unwrap();
    let status = view.status();
    let env = RunEnv::Hash(status.tip.unwrap().0.to_vec());
    let reader = node
        .config
        .reader(view, node.config.profile.clone())
        .unwrap();
    let unchanged = 12_000_020_046_120_203_028u128;
    let (recipient_balance, producer_balance) = match epoch {
        7 => (1_000_004_516_538_602_007u128, unchanged),
        8 => (4_000_010_312_692_602_014, unchanged),
        9 => (5_000_010_412_692_602_014, 14_000_025_731_731_203_035),
        10..=23 => (6_000_011_591_253_702_014, 16_000_029_381_658_903_042),
        _ => unreachable!("validator snapshot"),
    };
    let restaked = weight(node, epoch + 3);
    if epoch >= 16 {
        // Key 45 crosses the u64 boundary. Its stake cannot be used for
        // production until epoch 19, four epochs after the payment.
        assert_eq!(weight(node, 18), 17_000_032_190_717_401_035);
        assert_eq!(weight(node, 19), 20_000_037_965_802_401_042);
        assert!(restaked > u128::from(u64::MAX));
    }
    if epoch >= 11 {
        // The first full restaking payout must not change locks 10..13.
        assert_eq!(weight(node, 14), 5_000_009_090_385_401_007);
    }
    for (owner, signer, balance, stake, restake) in [
        (2, RESTAKING, restaked, restaked, true),
        (3, RECIPIENT, recipient_balance, 2_000, false),
        (4, PRODUCER, producer_balance, 3_000, false),
    ] {
        let account = address(key(owner).to_vec());
        let actual = reader
            .query(
                &env,
                Contract::Staking,
                b"get_validator_state",
                vec![account.clone()],
            )
            .unwrap();
        let locked = (epoch - 1..=epoch + 3)
            .map(|e| {
                let amount = if restake { weight(node, e) } else { stake };
                (Fate::Integer(e.into()), Fate::Integer(amount.into()))
            })
            .collect();
        assert_eq!(
            actual,
            Fate::Tuple(vec![
                account,
                address(hex::decode(signer).unwrap()),
                Fate::Integer(balance.into()),
                Fate::Integer(stake.into()),
                Fate::Map(locked),
                Fate::Boolean(restake),
            ])
        );
    }
    if epoch >= 8 {
        // The election contract exposes at most two future epochs.
        // The staking map above includes one further lock.
        for number in 9.max(epoch - 1)..=epoch + 2 {
            let weight = weight(node, number);
            let info = reader
                .epoch_info_for_epoch(&env, Fate::Integer(number.into()))
                .unwrap();
            let validators = info.validators.unwrap();
            assert_eq!(validators.len(), 3);
            for (validator, (signer, amount)) in
                validators
                    .iter()
                    .zip([(RESTAKING, weight), (PRODUCER, 3_000), (RECIPIENT, 2_000)])
            {
                assert_eq!(
                    validator.address,
                    ObjectPayload::Bytes(hex::decode(signer).unwrap())
                );
                assert_eq!(validator.stake, Fate::Integer(amount.into()));
            }
        }
    }
    assert_eq!(node.db.view().unwrap().status(), status);
}
