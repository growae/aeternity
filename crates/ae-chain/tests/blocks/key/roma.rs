use super::*;

// Synthetic consecutive settlements. The report at 20,004 withholds the
// 20,002 award, then funds a bonus as the subsidy falls from 455 to 454 AE.
#[test]
fn roma_report_bonus_uses_the_withheld_subsidy_across_the_20003_change() {
    let template = row(1, 2, "empty");
    let mut header = key_header(&template["header"]);
    let mut history = rewards::History::new();
    let mut hashes = std::collections::BTreeMap::new();
    for height in 20_001..=20_184 {
        header.common.height = height;
        header.beneficiary = small(u8::try_from(height - 20_000).unwrap());
        let hash = Header::Key(header.clone()).hash().unwrap();
        hashes.insert(height, hash);
        history.insert(
            hash,
            rewards::Record {
                header: header.clone(),
                fees: match height {
                    20_002 => Some(20_007u64.into()),
                    20_003 => Some(20_003u64.into()),
                    20_004 => Some(20_011u64.into()),
                    _ => None,
                },
                reported_fraud: (20_003..=20_006)
                    .contains(&height)
                    .then_some(height == 20_004),
            },
        );
        header.common.previous_key_hash = hash.0;
        header.common.previous_hash = hash.0;
    }

    let schedule = rewards::Schedule {
        history: &history,
        delay: ae_protocol::coinbase::REWARD_DELAY,
        policy: &rewards::Policy::for_network(&NetworkProfile::mainnet(), None),
        max_history: 181,
        genesis_hash: ae_protocol::MAINNET_GENESIS_HASH,
    };
    let grant = |t: &mut Trees, height: u64| {
        rewards::grant(t, &history[&hashes[&height]].header, false, &schedule)
    };
    let mut state = trees(&template["before"]);
    state.accounts = Accounts::default();

    // Credit precedes the debit of locked funds. Skipping the first payment
    // must leave no partial credit and allow the complete sequence to retry.
    let before = roots(&state);
    assert!(matches!(
        grant(&mut state, 20_183),
        Err(rewards::Error::InsufficientLockedBalance)
    ));
    assert_eq!(roots(&state), before);

    // Original grant_fees/6 results. The bonus is 455/20 AE, not 454/20.
    for (height, first, second, locked) in [
        (20_182, 8_002u64, "0", 455_000_000_000_000_012_005i128),
        (
            20_183,
            0,
            "476750000000000012002",
            -22_749_999_999_999_991_999,
        ),
        (20_184, 8_004, "454000000000000012007", 0),
    ] {
        let award = grant(&mut state, height).unwrap().unwrap();
        assert_eq!(award.first, hashes[&(height - 181)]);
        assert_eq!(award.second, hashes[&(height - 180)]);
        assert_eq!(
            award.distribution,
            rewards::Distribution {
                first: first.into(),
                second: Unsigned::from_decimal(second).unwrap(),
                locked: locked.into()
            }
        );
    }
    assert!(
        state
            .accounts
            .lookup(AccountPublicKey(small(2)))
            .unwrap()
            .is_none()
    );
    for (rank, amount) in [
        (0, "432250000000000020006"),
        (1, "8002"),
        (3, "476750000000000020006"),
        (4, "454000000000000012007"),
    ] {
        let account = state
            .accounts
            .lookup(AccountPublicKey(small(rank)))
            .unwrap()
            .unwrap();
        assert_eq!(account.balance(), &Unsigned::from_decimal(amount).unwrap());
    }
}
