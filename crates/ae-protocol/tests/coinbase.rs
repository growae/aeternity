use ae_protocol::coinbase::{fraud_reward, mining_reward};
use ae_types::Unsigned;

// Original aec_coinbase_gen CSV projected to whole AE. Each row gives
// the first height, its subsidy and total issuance through that block.
// The generator also emits the requested final height after issuance ends.
#[test]
fn every_pow_subsidy_change_matches_the_original_curve_and_supply() {
    let mut last = None;
    let mut issued = 0u64;
    let mut changes = 0;
    for line in include_str!("fixtures/erlang_coinbase.tsv").lines() {
        let mut fields = line.split('\t').map(|s| s.parse::<u64>().unwrap());
        let (height, reward, total) = (
            fields.next().unwrap(),
            fields.next().unwrap(),
            fields.next().unwrap(),
        );
        assert!(fields.next().is_none());
        let amount = |n: u64| Unsigned::from(n).mul_u64(1_000_000_000_000_000_000);
        if let Some((start, prior)) = last {
            assert!(start < height);
            assert_eq!(mining_reward(&(height - 1).into()), amount(prior));
            if reward != prior {
                changes += 1;
            }
            issued += (height - start - 1) * prior;
        } else {
            assert_eq!((height, reward), (0, 0));
        }
        let actual = mining_reward(&height.into());
        assert_eq!(actual, amount(reward), "height {height}");
        assert_eq!(fraud_reward(&height.into()).mul_u64(20), actual);
        issued += reward;
        assert_eq!(issued, total, "through {height}");
        last = Some((height, reward));
    }
    assert_eq!(last, Some((20_351_985, 0)));
    assert_eq!(changes, 946);
    assert_eq!(issued, 259_856_369);
}
#[test]
fn heights_beyond_the_pow_reward_schedule_do_not_wrap() {
    for height in [
        20_351_983u64.into(),
        u64::MAX.into(),
        Unsigned::from_decimal("18446744073709551617").unwrap(),
    ] {
        assert_eq!(mining_reward(&height), 0.into());
        assert_eq!(fraud_reward(&height), 0.into());
    }
}
