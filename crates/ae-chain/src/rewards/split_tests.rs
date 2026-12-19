use super::*;
use ae_protocol::Activation;

fn row(rank: u8, shares: u64, from: Protocol, through: Protocol) -> Beneficiary {
    Beneficiary {
        key: AccountPublicKey([rank; 32]),
        shares,
        from,
        through,
    }
}

fn check(
    policy: &Policy,
    protocol: Protocol,
    input: (u64, u64),
    expected: (u64, u64),
    payouts: &[(u8, u64)],
) {
    let ((a, b), paid) = policy.split(&input.0.into(), &input.1.into(), protocol);
    assert_eq!((a, b), (expected.0.into(), expected.1.into()));
    let want: Vec<_> = payouts
        .iter()
        .map(|&(rank, n)| (AccountPublicKey([rank; 32]), Unsigned::from(n)))
        .collect();
    assert_eq!(paid, want);
    assert_eq!(
        input.0 + input.1,
        expected.0 + expected.1 + payouts.iter().map(|p| p.1).sum::<u64>()
    );
}

#[test]
fn disabled_policy_skips_numeric_validation_and_never_allocates() {
    use Protocol::*;
    for rows in [
        vec![row(1, 0, Fortuna, Iris)],
        vec![row(1, 100, Iris, Fortuna)],
        vec![row(1, 600, Fortuna, Lima), row(2, 401, Lima, Iris)],
        vec![
            row(1, u64::MAX, Fortuna, Fortuna),
            row(2, 1, Fortuna, Fortuna),
        ],
    ] {
        assert!(matches!(
            Policy::custom(true, rows.clone()),
            Err(Error::Allocation)
        ));
        let disabled = Policy::custom(false, rows).unwrap();
        assert!(disabled.beneficiaries.is_empty());
        check(&disabled, Lima, (37, 41), (37, 41), &[]);
    }
}

#[test]
fn splits_floor_each_input_before_dividing_and_assign_residue_in_reverse_order() {
    use Protocol::*;
    let halves = Policy::custom(
        true,
        vec![row(2, 333, Fortuna, Iris), row(1, 333, Fortuna, Iris)],
    )
    .unwrap();
    check(&halves, Fortuna, (1, 1), (1, 1), &[(2, 0), (1, 0)]);
    check(&halves, Iris, (11, 10), (4, 4), &[(2, 7), (1, 6)]);
    let repeated = Policy::custom(
        true,
        vec![
            row(2, 300, Fortuna, Iris),
            row(1, 200, Fortuna, Iris),
            row(2, 100, Fortuna, Iris),
        ],
    )
    .unwrap();
    check(&repeated, Lima, (13, 7), (6, 3), &[(2, 7), (2, 1), (1, 3)]);
}

#[test]
fn inclusive_ranges_allow_disjoint_full_allocations_and_preserve_large_values() {
    use Protocol::*;
    let policy = Policy::custom(
        true,
        vec![row(2, 1000, Roma, Fortuna), row(1, 1000, Lima, Iris)],
    )
    .unwrap();
    check(&policy, Minerva, (11, 7), (11, 7), &[]);
    check(&policy, Fortuna, (11, 7), (0, 0), &[(2, 18)]);
    check(&policy, Lima, (11, 7), (0, 0), &[(1, 18)]);
    check(&policy, Iris, (11, 7), (0, 0), &[(1, 18)]);
    check(&policy, Ceres, (11, 7), (11, 7), &[]);
    let large = BigInt::from(10).pow(40);
    let ((a, b), paid) = policy.split(&unsigned(large.clone()), &1.into(), Fortuna);
    assert_eq!((a, b), (0.into(), 0.into()));
    assert_eq!(paid, vec![(AccountPublicKey([2; 32]), unsigned(large + 1))]);
}

#[test]
fn default_and_explicit_empty_policies_have_distinct_fortuna_behavior() {
    use Protocol::*;
    let local = NetworkProfile::custom(
        b"reward-example".to_vec(),
        vec![Activation {
            height: 0,
            protocol: Fortuna,
        }],
    )
    .unwrap();
    for network in [
        NetworkProfile::mainnet(),
        NetworkProfile::uat(),
        local.clone(),
    ] {
        let default = Policy::for_network(&network, None);
        check(&default, Minerva, (1000, 1000), (1000, 1000), &[]);
        for protocol in [Fortuna, Lima, Iris] {
            let ((a, b), paid) = default.split(&1000.into(), &1000.into(), protocol);
            assert_eq!((a, b), (891.into(), 891.into()));
            assert_eq!(paid.len(), 1);
            assert_eq!(paid[0].1, 218.into());
        }
        check(&default, Ceres, (1000, 1000), (1000, 1000), &[]);
        let empty = Policy::for_network(&network, Some(Policy::custom(true, vec![]).unwrap()));
        if network == local {
            check(&empty, Fortuna, (1000, 1000), (1000, 1000), &[]);
        } else {
            assert_eq!(
                empty.split(&1000.into(), &1000.into(), Fortuna),
                default.split(&1000.into(), &1000.into(), Fortuna)
            );
        }
    }
}

fn configured(
    network: &NetworkProfile,
    enabled: bool,
    rows: Option<&[(AccountPublicKey, &str)]>,
) -> Result<Policy, AllocationError> {
    Policy::configured(network, enabled, rows.map(|v| v.iter().copied().map(Ok)))
}

fn schedule(protocols: &[Protocol]) -> NetworkProfile {
    let heights = protocols
        .iter()
        .copied()
        .enumerate()
        .map(|(i, protocol)| Activation {
            height: i as u64,
            protocol,
        })
        .collect();
    NetworkProfile::custom(b"reward-example".to_vec(), heights).unwrap()
}

#[test]
fn configured_defaults_empty_and_disabled_obey_profile_precedence() {
    use Protocol::*;
    let local = schedule(&[Fortuna, Iris]);
    let invalid = [(AccountPublicKey([1; 32]), "0")];
    let defaults = configured(&local, true, None).unwrap();
    let ((a, b), paid) = defaults.split(&1000.into(), &1000.into(), Fortuna);
    assert_eq!((a, b), (891.into(), 891.into()));
    assert_eq!(paid[0].1, 218.into());
    check(&defaults, Lima, (1000, 1000), (1000, 1000), &[]);
    for policy in [
        configured(&local, true, Some(&[])).unwrap(),
        configured(&local, false, Some(&invalid)).unwrap(),
        configured(&local, false, None).unwrap(),
    ] {
        check(&policy, Fortuna, (1000, 1000), (1000, 1000), &[]);
    }
    for public in [NetworkProfile::mainnet(), NetworkProfile::uat()] {
        assert_eq!(
            configured(&public, false, Some(&invalid)).unwrap(),
            Policy::for_network(&public, None)
        );
    }
}

#[test]
fn configured_numeric_ranges_follow_native_validation_order() {
    use Protocol::*;
    let local = schedule(&[Fortuna, Lima, Iris]);
    let rank = AccountPublicKey([1; 32]);
    let policy = |text: &str| configured(&local, true, Some(&[(rank, text)]));
    for text in [
        "",
        "0",
        "0:6:8",
        "1:0:1",
        "1:5:3",
        "1:4",
        "1:3:4:",
        "-5",
        "1:3:+4",
        "1.5",
        " 5",
        "5 ",
        "1001",
        "99999999999999999999999999999",
    ] {
        assert!(policy(text).is_err(), "{text}");
    }
    for text in [
        "1:5:2",
        "1:6:3",
        "1::0",
        "99999999999999999999999999999:6:",
        "1001:99999999999999999999999:5",
    ] {
        check(&policy(text).unwrap(), Lima, (500, 1500), (500, 1500), &[]);
    }
    for text in [
        "100",
        "0100::",
        "100:3:",
        "100::5",
        "100:1:99999999999999999999999",
    ] {
        let p = policy(text).unwrap();
        for protocol in [Fortuna, Lima, Iris] {
            check(&p, protocol, (500, 1500), (450, 1350), &[(1, 200)]);
        }
    }
}

#[test]
fn configured_sparse_schedules_validate_only_reachable_allocations() {
    use Protocol::*;
    let local = schedule(&[Fortuna, Iris]);
    let x = AccountPublicKey([1; 32]);
    let y = AccountPublicKey([2; 32]);
    let rows = [
        (x, "800:3:4"),
        (y, "900:4:5"),
        (x, "99999999999999999999999999:4:4"),
    ];
    let p = configured(&local, true, Some(&rows)).unwrap();
    check(&p, Fortuna, (100, 200), (20, 40), &[(1, 240)]);
    check(&p, Lima, (100, 200), (100, 200), &[]);
    check(&p, Iris, (100, 200), (10, 20), &[(2, 270)]);
    assert!(matches!(
        configured(&schedule(&[Fortuna, Lima, Iris]), true, Some(&rows)),
        Err(AllocationError::SumSharesTooLarge)
    ));
    let mut reversed = rows;
    reversed.reverse();
    assert_eq!(p, configured(&local, true, Some(&reversed)).unwrap());
    // Even pre-activation versions take part in setup validation.
    assert!(matches!(
        configured(&schedule(&[Roma, Fortuna]), true, Some(&[(x, "1001:1:1")])),
        Err(AllocationError::SumSharesTooLarge)
    ));
}

#[test]
fn configured_pending_forks_count_before_activation() {
    use Protocol::*;
    let pending = |version| {
        schedule(&[Fortuna, Iris])
            .with_community_fork(Some(ae_protocol::signaling::Fork {
                start: 2,
                end: 6,
                threshold: 3,
                info: 0,
                version,
            }))
            .unwrap()
    };
    let x = AccountPublicKey([1; 32]);
    let p = configured(&pending(6), true, Some(&[(x, "1000:6:")])).unwrap();
    check(&p, Iris, (11, 3), (11, 3), &[]);
    check(&p, Ceres, (11, 3), (0, 0), &[(1, 14)]);
    for version in [6, 42] {
        assert!(matches!(
            configured(&pending(version), true, Some(&[(x, "1000"), (x, "1:6:")])),
            Err(AllocationError::SumSharesTooLarge)
        ));
    }
}

fn allocated(policy: &Policy, version: Protocol) -> u64 {
    policy
        .beneficiaries
        .iter()
        .filter(|row| row.from <= version && version <= row.through)
        .map(|row| row.shares)
        .sum()
}

#[test]
fn overrides_defaults_and_empty_lists_preserve_enabled_state_and_exact_allocations() {
    use Protocol::*;
    let versions = [Roma, Minerva, Fortuna, Lima, Iris, Ceres];
    let local = schedule(&versions);
    let sparse = schedule(&[Roma, Ceres]);
    let invalid = [(AccountPublicKey([1; 32]), "0::")];
    let replacement = [(AccountPublicKey([2; 32]), "700::")];
    for profile in [
        NetworkProfile::mainnet(),
        NetworkProfile::uat(),
        local.clone(),
    ] {
        let policy = if profile == local {
            configured(&profile, true, None)
        } else {
            configured(&profile, false, Some(&replacement))
        }
        .unwrap();
        assert!(policy.enabled);
        let key = Policy::for_network(&profile, None).beneficiaries[0].key;
        for version in versions {
            if matches!(version, Fortuna | Lima | Iris) {
                assert_eq!(allocated(&policy, version), 109);
                assert_eq!(
                    policy.split(&999.into(), &101.into(), version),
                    ((891.into(), 90.into()), vec![(key, 119.into())])
                );
            } else {
                assert_eq!(allocated(&policy, version), 0);
                check(&policy, version, (999, 101), (999, 101), &[]);
            }
        }
    }
    for (profile, enabled, rows) in [
        (&sparse, true, None),
        (&local, true, Some([].as_slice())),
        (&sparse, false, Some(invalid.as_slice())),
    ] {
        let policy = configured(profile, enabled, rows).unwrap();
        assert_eq!(policy.enabled, enabled);
        for entry in profile.activations() {
            assert_eq!(allocated(&policy, entry.protocol), 0);
            check(&policy, entry.protocol, (999, 101), (999, 101), &[]);
        }
    }
}

#[test]
fn sparse_allocations_include_only_configured_and_pending_versions() {
    use Protocol::*;
    let sparse = schedule(&[Roma, Ceres]);
    let pending = sparse
        .clone()
        .with_community_fork(Some(ae_protocol::signaling::Fork {
            start: 2,
            end: 6,
            threshold: 3,
            info: 0,
            version: Arcus as u32,
        }))
        .unwrap();
    let first = AccountPublicKey([1; 32]);
    let second = AccountPublicKey([2; 32]);
    let overlap = [(first, "900:3:5"), (second, "900:3:5")];
    let future = [(second, "900:7:"), (first, "900:7:")];
    for rows in [&overlap, &future] {
        let policy = configured(&sparse, true, Some(rows)).unwrap();
        assert!(policy.enabled);
        for version in [Roma, Ceres] {
            assert_eq!(allocated(&policy, version), 0);
            check(&policy, version, (999, 101), (999, 101), &[]);
        }
    }
    assert_eq!(
        configured(&schedule(&[Roma, Lima, Ceres]), true, Some(&overlap)),
        Err(AllocationError::SumSharesTooLarge)
    );
    assert_eq!(
        configured(&pending, true, Some(&future)),
        Err(AllocationError::SumSharesTooLarge)
    );
    assert_eq!(
        configured(&pending, true, Some(&[(first, "8:7:3")])),
        Err(AllocationError::InvalidToProtocol)
    );
    let open = [(first, "3::"), (second, "9:7:")];
    let policy = configured(&pending, true, Some(&open)).unwrap();
    assert!(policy.enabled);
    assert_eq!(
        [Roma, Ceres, Arcus].map(|v| allocated(&policy, v)),
        [3, 3, 12]
    );
    check(&policy, Roma, (999, 101), (999, 101), &[]);
    check(&policy, Ceres, (999, 101), (997, 101), &[(1, 2)]);
    check(&policy, Arcus, (999, 101), (988, 100), &[(2, 9), (1, 3)]);
}

fn split_fixture() -> serde_json::Value {
    serde_json::from_str(include_str!("../../tests/fixtures/reward_split.json")).unwrap()
}

#[test]
fn numeric_schedule_rows_match_exact_split_amounts_and_rejections() {
    use Protocol::*;
    type Expected = (String, String, Vec<(u8, String)>);
    type Row = (
        String,
        u32,
        bool,
        Vec<(u8, String)>,
        String,
        String,
        Option<Expected>,
    );
    fn amount(s: &str) -> Unsigned {
        unsigned(s.parse::<BigInt>().unwrap())
    }
    let network = schedule(&[Roma, Minerva, Fortuna, Lima, Iris, Ceres]);
    let rows: Vec<Row> = serde_json::from_value(split_fixture()["splits"].take()).unwrap();
    let (mut accepted, mut rejected) = (0, 0);
    for (name, version, enabled, recipients, first, second, expected) in rows {
        let inputs: Vec<_> = recipients
            .iter()
            .map(|(rank, text)| (AccountPublicKey([*rank; 32]), text.as_str()))
            .collect();
        let policy = configured(&network, enabled, Some(&inputs));
        let Some((a, b, paid)) = expected else {
            let reason = match name.as_str() {
                "zero_share" | "zero_before_exclusion" | "parse_before_sum" => {
                    AllocationError::InvalidShare
                }
                "zero_start" => AllocationError::InvalidFromProtocol,
                "bad_range" => AllocationError::InvalidToProtocol,
                "overlap" | "early_overflow" => AllocationError::SumSharesTooLarge,
                _ => panic!("unknown rejected configuration {name}"),
            };
            assert_eq!(policy, Err(reason), "{name}");
            rejected += 1;
            continue;
        };
        let payouts: Vec<_> = paid
            .into_iter()
            .map(|(rank, n)| (AccountPublicKey([rank; 32]), amount(&n)))
            .collect();
        let policy = policy.unwrap();
        assert_eq!(policy.enabled, enabled, "{name}");
        if matches!(name.as_str(), "roma_open" | "minerva_open") {
            assert_eq!(
                allocated(&policy, Protocol::try_from(version).unwrap()),
                1000
            );
        }
        let result = policy.split(
            &amount(&first),
            &amount(&second),
            Protocol::try_from(version).unwrap(),
        );
        assert_eq!(result, ((amount(&a), amount(&b)), payouts), "{name}");
        accepted += 1;
    }
    assert_eq!((accepted, rejected), (31, 7));
}

#[test]
fn payment_height_uses_the_opening_version_on_both_sides_of_each_public_fork() {
    type Boundary = (String, u64, u64, u64, u32, u64);
    let boundaries: Vec<Boundary> =
        serde_json::from_value(split_fixture()["activations"].take()).unwrap();
    assert_eq!(boundaries.len(), 20);
    for (name, height, opening, closing, version, allocation) in boundaries {
        let profile = match name.as_str() {
            "ae_mainnet" => NetworkProfile::mainnet(),
            "ae_uat" => NetworkProfile::uat(),
            _ => panic!("unexpected reward schedule"),
        };
        let newest = height - coinbase::REWARD_DELAY + coinbase::FRAUD_REPORT_DELAY;
        assert_eq!(opening, height - coinbase::REWARD_DELAY - 1);
        assert_eq!((newest - 3, newest - 2), (opening, closing));
        let protocol = profile.scheduled_protocol_at(opening);
        assert_eq!(protocol as u32, version);
        let policy = configured(&profile, true, None).unwrap();
        assert!(policy.enabled);
        assert_eq!(allocated(&policy, protocol), allocation);
        let ((a, b), paid) = policy.split(&1000.into(), &0.into(), protocol);
        assert_eq!(
            (a, b),
            ((1000 - allocation).into(), 0.into()),
            "{name} {height}"
        );
        if allocation == 0 {
            assert!(paid.is_empty());
        } else {
            assert_eq!(paid.len(), 1);
            assert_eq!(paid[0].1, allocation.into());
        }
    }
}

// Exercise the reward path with a linked synthetic window across each fork.
// Only the schedule heights are public data. No historical state is assumed.
#[test]
fn grant_uses_the_opening_block_and_credits_exact_balances_across_forks() {
    type Boundary = (String, u64, u64, u64, u32, u64);
    let cases: Vec<Boundary> =
        serde_json::from_value(split_fixture()["activations"].take()).unwrap();
    assert_eq!(cases.len(), 20);
    for (name, height, opening, closing, version, allocation) in cases {
        let profile = match name.as_str() {
            "ae_mainnet" => NetworkProfile::mainnet(),
            "ae_uat" => NetworkProfile::uat(),
            _ => unreachable!(),
        };
        let make = |height, previous: Hash256| KeyHeader {
            common: ae_codec::headers::CommonHeader {
                height,
                version: profile.scheduled_protocol_at(height) as u32,
                previous_hash: previous.0,
                previous_key_hash: previous.0,
                state_hash: [0; 32],
            },
            beneficiary: if height == opening { [1; 32] } else { [2; 32] },
            miner: [3; 32],
            target: 0x1f1f1f1f,
            seal: [0; 42],
            nonce: 0,
            time: height,
            info: None,
            hole: false,
            end_of_epoch: false,
        };
        let mut history = History::new();
        let mut previous = Hash256([0; 32]);
        for h in opening..height {
            let header = make(h, previous);
            previous = Header::Key(header.clone()).hash().unwrap();
            history.insert(
                previous,
                Record {
                    header,
                    fees: (h == closing).then(|| 2501.into()),
                    reported_fraud: Some(false),
                },
            );
        }
        let current = make(height, previous);
        let policy = configured(&profile, true, None).unwrap();
        let mut schedule = Schedule {
            history: &history,
            delay: coinbase::REWARD_DELAY,
            policy: &policy,
            max_history: history.len() - 1,
            genesis_hash: Hash256([0; 32]),
        };
        let mut trees: Trees = Trees {
            accounts: Default::default(),
            calls: Default::default(),
            channels: Default::default(),
            contracts: Default::default(),
            names: Default::default(),
            oracles: Default::default(),
        };
        let before = trees.roots();
        assert!(matches!(
            grant(&mut trees, &current, false, &schedule),
            Err(Error::ResourceLimit)
        ));
        assert_eq!(before, trees.roots());
        schedule.max_history = history.len();
        let award = grant(&mut trees, &current, false, &schedule)
            .unwrap()
            .unwrap();
        assert_eq!(history[&award.first].header.common.height, opening);
        assert_eq!(history[&award.first].header.common.version, version);
        assert_eq!(history[&award.second].header.common.height, closing);
        let second = number(&coinbase::mining_reward(&closing.into())) + 1501u64;
        let share = &second * allocation / 1000u64;
        let first_paid = unsigned((1000u64 - allocation).into());
        let second_paid = unsigned(&second - &share);
        assert_eq!(
            award.beneficiaries[0],
            (AccountPublicKey([1; 32]), first_paid)
        );
        assert_eq!(
            award.beneficiaries[1],
            (AccountPublicKey([2; 32]), second_paid)
        );
        if allocation == 0 {
            assert_eq!(award.beneficiaries.len(), 2);
        } else {
            assert_eq!(award.beneficiaries.len(), 3);
            assert_eq!(award.beneficiaries[2].1, unsigned(share + allocation));
        }
        for (account, amount) in &award.beneficiaries {
            assert_eq!(
                trees.accounts.lookup(*account).unwrap().unwrap().balance(),
                amount
            );
        }
        assert_eq!(
            trees.accounts.tree().iter().count(),
            award.beneficiaries.len()
        );
    }
}

#[test]
fn malformed_rows_precede_allocation_totals_in_input_order() {
    use AllocationError::*;
    let network = schedule(&[Protocol::Fortuna, Protocol::Iris]);
    let k = AccountPublicKey([7; 32]);
    for (text, error) in [
        ("0", InvalidShare),
        ("1:0:", InvalidFromProtocol),
        ("1:5:4", InvalidToProtocol),
        ("25:4", InvalidFormat),
        ("999", SumSharesTooLarge),
    ] {
        let entries = [(k, "1001"), (k, text)];
        assert_eq!(configured(&network, true, Some(&entries)), Err(error));
    }
    assert_eq!(
        Policy::configured(&network, true, Some([Ok((k, "0")), Err(InvalidAccount)])),
        Err(InvalidShare)
    );
    assert_eq!(
        Policy::configured(&network, true, Some([Ok((k, "1001")), Err(InvalidAccount)])),
        Err(InvalidAccount)
    );
}
