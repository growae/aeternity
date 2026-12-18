use super::*;
use ae_vm_fate::value::ObjectKind;

const RESTAKING: &str = "1262bc6d5408a3c4e025aa0c15e64f69197cdb38911be5ad344a949779df3da6";
pub(super) const RECIPIENT: &str =
    "3ab9cc26e2e4142e800d629423642f49708b20f8f4eb368195b84efc64928a67";
pub(super) const PRODUCER: &str =
    "9035dd13c4c9eb3d8f71adf9cfd629abbcb6849a4d8ec9ed772996aaeab8fa65";
const LOCKED_9: u64 = 1_000_001_178_562_801_000;
const LOCKED_10: u64 = 2_000_002_358_178_201_000;

fn address(bytes: Vec<u8>) -> Fate {
    Fate::Object(ObjectKind::Address, ObjectPayload::Bytes(bytes))
}

// All three fee shares, three coinbases and the delayed pin go to the
// non-restaking validator who produced keys 15..19. The validator that
// submits the sixth proof only earns its pin at the next boundary.
pub(super) fn check(node: &Node, epoch: u64) {
    let view = node.db.view().unwrap();
    let status = view.status();
    let env = RunEnv::Hash(status.tip.unwrap().0.to_vec());
    let reader = node
        .config
        .reader(view, node.config.profile.clone())
        .unwrap();
    let recipient_balance = match epoch {
        7 => 1_000_004_516_538_602_007u64,
        8 => 4_000_010_312_692_602_014u64,
        _ => unreachable!("validator snapshot"),
    };
    for (owner, signer, balance, stake, restake) in [
        (2, RESTAKING, LOCKED_10, LOCKED_10, true),
        (3, RECIPIENT, recipient_balance, 2_000, false),
        (4, PRODUCER, 12_000_020_046_120_203_028, 3_000, false),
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
                let amount = match (restake, e) {
                    (true, 6..=8) => 1_000,
                    (true, 9) => LOCKED_9,
                    _ => stake,
                };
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
    if epoch == 8 {
        // The public election reader exposes epochs 7..10. The staking
        // maps above also include newly locked epoch 11.
        for (number, weight) in [(9, LOCKED_9), (10, LOCKED_10)] {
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
