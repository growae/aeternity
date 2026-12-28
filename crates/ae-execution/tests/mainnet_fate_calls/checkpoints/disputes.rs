use super::*;
use ae_tx::TransactionKind as Kind;

static CASES: LazyLock<Vec<J>> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../fixtures/roma_fortuna.json")).unwrap()
});

fn check_subject(state: &Trees, step: &J, expected: &J) {
    if let Some(id) = step.get("channel") {
        let channel = state.channels.lookup(key(id)).unwrap();
        if expected.is_null() {
            assert!(channel.is_none());
            return;
        }
        let value = channel.unwrap();
        assert_eq!(value.serialize().unwrap(), bytes(&expected["bytes"]));
        assert_eq!(value.round, number(&expected["round"]));
        assert_eq!(value.solo_round, number(&expected["solo"]));
        assert_eq!(value.locked_until, number(&expected["locked"]));
    } else {
        let account = state
            .accounts
            .lookup(AccountPublicKey(key(&step["account"])))
            .unwrap()
            .unwrap();
        assert_eq!(account.serialize().unwrap(), bytes(&expected["bytes"]));
        assert_eq!(
            account.authorization().is_some(),
            expected["type"] == "generalized"
        );
    }
}

#[test]
fn roma_channel_disputes_include_a_failed_call_that_advances_the_solo_round() {
    use Kind::*;
    let channels = CASES.iter().filter(|c| c["context"]["protocol"] == 1);
    let kinds = channels
        .map(|case| {
            let kind = witness::replay(case, check_subject);
            let step = &case["step"];
            match kind {
                ChannelForceProgress => {
                    assert_eq!(step["call"]["return_type"], "error");
                    assert_eq!(step["after"]["solo"], 201);
                }
                ChannelSettle => assert!(step["after"].is_null()),
                ChannelSlash => {
                    assert!(number(&step["after"]["round"]) > number(&step["before"]["round"]))
                }
                _ => {}
            }
            kind
        })
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        [
            ChannelSnapshotSolo,
            ChannelCloseSolo,
            ChannelCloseSolo,
            ChannelSlash,
            ChannelSettle,
            ChannelForceProgress,
            ChannelCloseSolo,
            ChannelSettle
        ]
    );
}

#[test]
fn fortuna_attach_and_authorized_spends_include_two_inner_failures() {
    let mut counts = (0, 0, 0);
    for case in CASES.iter().filter(|c| c["context"]["protocol"] == 3) {
        let step = &case["step"];
        match witness::replay(case, check_subject) {
            Kind::GaAttach => {
                assert_eq!(step["before"]["type"], "basic");
                assert_eq!(step["call"]["gas_used"], 193);
                counts.0 += 1;
            }
            Kind::GaMeta => {
                assert_eq!(step["call"]["gas_used"], 169);
                if step["call"]["return_type"] == "error" {
                    counts.2 += 1;
                } else {
                    assert_eq!(step["call"]["return_type"], "ok");
                    counts.1 += 1;
                }
            }
            k => panic!("unexpected transaction {k:?}"),
        }
        assert_eq!(step["after"]["type"], "generalized");
    }
    assert_eq!(counts, (2, 3, 2));
}
