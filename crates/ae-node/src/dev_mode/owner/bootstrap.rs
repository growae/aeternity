use ae_chain::{block::Block, repository::ledger::Origin};
use ae_sync::chain::{
    on_demand::{
        control::{self, Command},
        runtime,
    },
    pow::producer,
};

// Producer shutdown closes consensus queries and observation before the
// command worker sees its stop flag. A single bootstrap key can be waiting
// for either. In the latter case admit() has journaled the acknowledgement
// but control has not yet received the block. Preserve the exact receipt,
// including its unsuccessful command count. Never retry an admitted key.
pub(super) fn producer_retired(command: &Command, report: &runtime::Report, closing: bool) -> bool {
    if !closing
        || !matches!(command, Command::Key)
        || !matches!(
            report.command.result,
            Err(control::Error::Host(runtime::Error::Producer(
                producer::Error::Closed
            )))
        )
        || report.recovery_required
        || !report.command.produced.is_empty()
        || !report.promotions.is_empty()
        || report.cancelled_packing.is_some()
    {
        return false;
    }
    match report.admissions.as_slice() {
        [] => true,
        [
            runtime::Admission {
                block,
                origin: Origin::Sync,
                result: Ok(committed),
            },
        ] if matches!(block.as_ref(), Block::Key(_)) => {
            matches!(committed.accepted.as_slice(), [key] if key.micro_transactions.is_none() && block.hash().is_ok_and(|hash| hash == key.hash))
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ae_sync::chain::{self, Accepted, Outcome};
    use std::sync::Arc;

    fn closed() -> runtime::Report {
        runtime::Report {
            command: control::Report {
                produced: Vec::new(),
                result: Err(control::Error::Host(runtime::Error::Producer(
                    producer::Error::Closed,
                ))),
            },
            admissions: Vec::new(),
            promotions: Vec::new(),
            cancelled_packing: None,
            recovery_required: false,
        }
    }

    fn admission(kind: &str) -> runtime::Admission {
        let archive: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/native_peer_recovery.json"
        ))
        .unwrap();
        let row = archive["records"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["kind"] == kind && r["height"] == 3 && r["canonical"] == true)
            .unwrap();
        let bytes = hex::decode(row["block"].as_str().unwrap()).unwrap();
        let block = Arc::new(Block::decode(&bytes, Default::default()).unwrap());
        let key = Accepted {
            hash: block.hash().unwrap(),
            outcome: Outcome::Committed { revision: 2 },
            micro_transactions: None,
        };
        runtime::Admission {
            block,
            origin: Origin::Sync,
            result: Ok(chain::Report {
                accepted: vec![key],
            }),
        }
    }

    #[test]
    fn explicit_close_during_bootstrap_keeps_the_single_admitted_key_receipt() {
        let mut report = closed();
        assert!(!producer_retired(&Command::Key, &report, false));
        assert!(producer_retired(&Command::Key, &report, true));
        report.admissions.push(admission("key"));
        let expected = report.admissions[0].result.clone();
        assert!(producer_retired(&Command::Key, &report, true));
        assert_eq!(report.admissions[0].result, expected);
        assert!(!producer_retired(&Command::Key, &report, false));
        assert!(!producer_retired(&Command::Micro, &report, true));
        report.admissions[0].result.as_mut().unwrap().accepted[0].outcome = Outcome::Present;
        assert!(producer_retired(&Command::Key, &report, true));
        report.recovery_required = true;
        assert!(!producer_retired(&Command::Key, &report, true));
        report.recovery_required = false;
        report.command.result = Err(control::Error::Host(runtime::Error::Producer(
            producer::Error::Panicked,
        )));
        assert!(!producer_retired(&Command::Key, &report, true));
    }

    #[test]
    fn bootstrap_closure_cannot_hide_uncertain_or_inconsistent_imports() {
        let mut report = closed();
        let retired = |r: &runtime::Report| producer_retired(&Command::Key, r, true);
        report.admissions.push(admission("key"));
        report.admissions[0].origin = Origin::Gossip;
        assert!(!retired(&report));
        report.admissions[0] = admission("micro");
        assert!(!retired(&report));
        report.admissions[0] = admission("key");
        report.admissions.push(admission("key"));
        assert!(!retired(&report));
        report.admissions.pop();
        report
            .command
            .produced
            .push(report.admissions[0].block.clone());
        assert!(!retired(&report));
        report.command.produced.clear();
        let accepted = &mut report.admissions[0].result.as_mut().unwrap().accepted;
        accepted.push(accepted[0].clone());
        assert!(!retired(&report));
        report.admissions[0]
            .result
            .as_mut()
            .unwrap()
            .accepted
            .remove(0);
        report.admissions[0].result.as_mut().unwrap().accepted[0]
            .hash
            .0[0] ^= 1;
        assert!(!retired(&report));
        report.admissions[0].result = Ok(chain::Report::default());
        assert!(!retired(&report));
        report.admissions[0].result = Err(chain::Failure {
            progress: None,
            error: chain::Error::Closed,
        });
        assert!(!retired(&report));
    }
}
