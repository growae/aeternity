// Sample the existing sync status outside the importer. A sample is the latest
// diagnostic at the selected height, not a claim about the failing block's height.
use super::Launch;
use ae_node::operational_log::{Level, Sink};
use ae_sync::chain::{self, sync};
use std::time::Duration;
use tokio::time::Instant;

#[derive(Default)]
pub(super) struct Sampler {
    last_sample: Option<Instant>,
    seen: Option<(u64, u64, u64)>,
}

impl Sampler {
    fn due(&mut self, now: Instant) -> bool {
        if self
            .last_sample
            .is_some_and(|then| now.duration_since(then) < Duration::from_secs(30))
        {
            return false;
        }
        self.last_sample = Some(now);
        true
    }

    pub(super) fn sample(&mut self, launch: &Launch, runtime: &ae_node::runtime::Handle) {
        let Some(log) = launch.logging.get() else {
            return;
        };
        if !self.due(Instant::now()) {
            return;
        }
        let Some(current) = runtime.connections().and_then(|owner| owner.current()) else {
            self.seen = None;
            return;
        };
        let status = current.sync.status();
        if let Some(message) = self.message(
            current.number,
            &status.counts,
            status.lifecycle.selected,
            status.last_error.as_ref(),
            status.last_validation_failure.as_deref(),
        ) {
            // A filtered, full or closed sink must never change retry or admission.
            let _ = log.record(Sink::Sync, Level::Warning, &message);
        }
    }

    fn message(
        &mut self,
        generation: u64,
        counts: &sync::Counts,
        selected: Option<sync::Point>,
        last: Option<&sync::Error>,
        validation: Option<&sync::validation::Failure>,
    ) -> Option<String> {
        let (failed, refused) = (counts.failed, counts.refused);
        let sample = (generation, failed, refused);
        let previous = self.seen.replace(sample);
        if previous == Some(sample) || (failed == 0 && refused == 0) {
            return None;
        }
        let cause = match last? {
            sync::Error::Import(failure) => {
                let accepted = failure.progress.as_ref().map_or_else(
                    || "unknown".to_owned(),
                    |report| report.accepted.len().to_string(),
                );
                format!(
                    "import.{} accepted_prefix={accepted}",
                    import_cause(&failure.error)
                )
            }
            sync::Error::Policy(e) => format!("policy.{}", import_cause(e)),
            sync::Error::Stale => "stale".into(),
            sync::Error::Timeout => "timeout".into(),
            sync::Error::ResourceLimit => "resource_limit".into(),
            sync::Error::Busy => "busy".into(),
            sync::Error::NoProgress => "no_progress".into(),
            sync::Error::Coordination(_) => "coordination".into(),
            sync::Error::Network(_) => "network".into(),
            sync::Error::Runtime(_) => "transport".into(),
            sync::Error::Storage(_) => "storage".into(),
            sync::Error::Refused(_) => "refused".into(),
            sync::Error::MalformedResponse => "malformed_response".into(),
            sync::Error::Regulator(_) => "regulator".into(),
            _ => "other".into(),
        };
        let height =
            selected.map_or_else(|| "unknown".to_owned(), |point| point.height.to_string());
        let mut message = format!(
            "Sync failure sample generation={generation} selected_height={height} failed={failed} refused={refused} last_error={cause}"
        );
        // A validation failure can be followed by busy, stale or timeout
        // completions within one sample. Report it once, in its own generation.
        let since = match previous {
            Some((epoch, count, _)) if epoch == generation => count,
            _ => 0,
        };
        // A routing refusal replaces last_error but increments only refused.
        // The latest completed failure may still need its first report.
        let direct = matches!(
            last,
            Some(sync::Error::Import(chain::Failure {
                error: chain::Error::Validation { .. } | chain::Error::FateResourceLimit { .. },
                ..
            }))
        );
        if let Some(failure) = validation
            && since < failure.number
            && failure.number <= failed
            && (failure.number < failed || !direct)
        {
            let accepted = failure
                .accepted_prefix
                .map_or_else(|| "unknown".into(), |n| n.to_string());
            message.push_str(&format!(
                " earlier_failure={} earlier_error=import.{} accepted_prefix={accepted}",
                failure.number, failure.cause
            ));
        }
        Some(message)
    }
}

// Never format an error via Debug or Display here. Payloads can include
// complete protocol objects, remote messages, hashes and local backend text.
fn import_cause(error: &chain::Error) -> String {
    if let Some(cause) = sync::validation::cause(error) {
        return cause;
    }
    use chain::Error::*;
    match error {
        Timeout => "timeout",
        Stale => "stale",
        Busy => "busy",
        Refused(_) => "refused",
        Policy { .. } => "height_policy",
        BlockedByWhitelist => "checkpoint",
        Generation(chain::generation::Error::ResourceLimit) => "generation.limit",
        Generation(chain::generation::Error::NonConsecutive) => "generation.non_consecutive",
        Generation(chain::generation::Error::HashMismatch) => "generation.hash_mismatch",
        Generation(_) => "generation",
        Network(_) => "network",
        Runtime(ae_p2p::runtime::Error::Timeout) => "transport.timeout",
        Runtime(_) => "transport",
        Storage(ae_chain::repository::Error::Missing(_)) => "storage.missing",
        Storage(ae_chain::repository::Error::Pruned { .. }) => "storage.pruned",
        Storage(ae_chain::repository::Error::ResourceLimit) => "storage.limit",
        Storage(_) => "storage",
        CommitUncertain { .. } => "commit_uncertain",
        PolicyUncertain { .. } => "policy_uncertain",
        RecoveryRequired => "recovery_required",
        WorkerPanicked => "worker_panicked",
        Block(_) => "block",
        Message(_) => "message",
        _ => "other",
    }
    .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ae_types::Hash256;
    #[test]
    fn sample_cadence_and_per_generation_counts_limit_repeated_failures() {
        let mut sample = Sampler::default();
        let t = Instant::now();
        assert!(sample.due(t));
        assert!(!sample.due(t + Duration::from_secs(29)));
        assert!(sample.due(t + Duration::from_secs(30)));
        let e = sync::Error::Timeout;
        let mut counts = sync::Counts::default();
        assert!(sample.message(7, &counts, None, Some(&e), None).is_none());
        counts.failed = 1;
        assert!(sample.message(7, &counts, None, Some(&e), None).is_some());
        assert!(sample.message(7, &counts, None, Some(&e), None).is_none());
        counts.refused = 2;
        assert!(sample.message(7, &counts, None, Some(&e), None).is_some());
        assert!(sample.message(8, &counts, None, Some(&e), None).is_some());
        assert!(sample.message(8, &counts, None, None, None).is_none());
    }

    #[test]
    fn admission_can_mask_a_rejection_without_advancing_the_failed_count() {
        let error = sync::Error::Import(chain::Failure {
            error: chain::Error::Validation {
                operational: false,
                reason: "Key(Rewards(private details)".into(),
            },
            progress: None,
        });
        let mut sampler = Sampler::default();
        let mut counts = sync::Counts {
            failed: 2,
            refused: 1,
            ..Default::default()
        };
        let saved = sync::validation::Failure::capture(2, &error).unwrap();
        let sample = sampler
            .message(1, &counts, None, Some(&sync::Error::Busy), Some(&saved))
            .unwrap();
        assert!(sample.ends_with(
            "last_error=busy earlier_failure=2 earlier_error=import.validation.key_rewards operational=false accepted_prefix=unknown"
        ));
        counts.refused += 1;
        let next = sampler
            .message(1, &counts, None, Some(&sync::Error::Stale), Some(&saved))
            .unwrap();
        assert!(!next.contains("earlier_"));
    }

    #[test]
    fn later_peer_failures_do_not_hide_or_replay_an_import_rejection() {
        let error = sync::Error::Import(chain::Failure {
            error: chain::Error::Validation {
                operational: true,
                reason: "Micro(Transactions(private details)".into(),
            },
            progress: Some(chain::Report { accepted: vec![] }),
        });
        let capture = sync::validation::Failure::capture(4, &error).unwrap();
        let mut sampler = Sampler::default();
        let mut counts = sync::Counts {
            failed: 5,
            ..Default::default()
        };
        let busy = sync::Error::Busy;
        let sample = sampler
            .message(3, &counts, None, Some(&busy), Some(&capture))
            .unwrap();
        assert_eq!(
            sample,
            "Sync failure sample generation=3 selected_height=unknown failed=5 refused=0 last_error=busy earlier_failure=4 earlier_error=import.validation.micro_transactions operational=true accepted_prefix=0"
        );
        assert!(
            sampler
                .message(3, &counts, None, Some(&busy), Some(&capture))
                .is_none()
        );
        counts.refused = 1;
        let refused = sampler
            .message(3, &counts, None, Some(&busy), Some(&capture))
            .unwrap();
        assert!(!refused.contains("earlier_"));
        counts.failed += 1;
        assert!(
            !sampler
                .message(3, &counts, None, Some(&busy), Some(&capture))
                .unwrap()
                .contains("earlier_")
        );
        assert!(
            sampler
                .message(4, &counts, None, Some(&busy), Some(&capture))
                .unwrap()
                .contains("earlier_failure=4")
        );
        let direct = sync::validation::Failure::capture(7, &error).unwrap();
        counts.failed = 7;
        let line = sampler
            .message(4, &counts, None, Some(&error), Some(&direct))
            .unwrap();
        assert_eq!(line.matches("validation.micro_transactions").count(), 1);
        assert!(!line.contains("earlier_"));
    }

    #[test]
    fn generation_failure_records_prefix_and_validation_class_without_payloads() {
        let hash = Hash256([91; 32]);
        let block = chain::Accepted {
            hash,
            outcome: chain::Outcome::Present,
            micro_transactions: Some(1),
        };
        let failure = sync::Error::Import(chain::Failure {
            progress: Some(chain::Report {
                accepted: vec![block; 3],
            }),
            error: chain::Error::Validation {
                operational: false,
                reason: format!("Micro(StateHash {{ actual: {hash:?}, expected: {hash:?} }})"),
            },
        });
        let counts = sync::Counts {
            failed: 2,
            ..Default::default()
        };
        let message = Sampler::default()
            .message(
                1,
                &counts,
                Some(sync::Point { height: 123, hash }),
                Some(&failure),
                None,
            )
            .unwrap();
        assert_eq!(
            message,
            "Sync failure sample generation=1 selected_height=123 failed=2 refused=0 last_error=import.validation.micro_state_hash operational=false accepted_prefix=3"
        );
    }

    #[test]
    fn vm_limit_identifies_failed_input_and_work_before_the_step_without_payloads() {
        use ae_execution::contracts::fate::{ResourceFailure, resources::transaction_limits};
        use ae_vm_fate::machine::resources::{Checkpoint, Phase};
        let mut limits = transaction_limits();
        limits.max_nodes = 200;
        limits.max_bytes = 500;
        let mut checkpoint = Checkpoint::new([91; 32], limits);
        checkpoint.location.function = Some([42; 4]);
        checkpoint.phase = Phase::MemoryValue(12);
        checkpoint.allowance.nodes = 5;
        checkpoint.allowance.bytes = 100;
        for (charged_before_checkpoint, charged) in [
            (
                Some((195, 400)),
                "charged_nodes_before=195 charged_bytes_before=400",
            ),
            (
                None,
                "charged_nodes_before=unknown charged_bytes_before=unknown",
            ),
        ] {
            let failure = sync::Error::Import(chain::Failure {
                progress: None,
                error: chain::Error::FateResourceLimit {
                    height: 123,
                    transaction_index: 0,
                    report: Box::new(ResourceFailure {
                        allowance_at_run_start: limits.into(),
                        attempted_advances: 27,
                        maximum_advances: 99,
                        checkpoint,
                        charged_before_checkpoint,
                    }),
                },
            });
            let counts = sync::Counts {
                failed: 1,
                ..Default::default()
            };
            let saved = sync::validation::Failure::capture(1, &failure).unwrap();
            let later = sync::Counts {
                failed: 2,
                ..Default::default()
            };
            let masked = Sampler::default()
                .message(1, &later, None, Some(&sync::Error::Timeout), Some(&saved))
                .unwrap();
            assert!(masked.contains("last_error=timeout earlier_failure=1 earlier_error=import.validation.micro_transactions"));
            assert!(
                masked.contains(
                    "failed_height=123 transaction_index=0 phase=memory_value advances=27"
                )
            );
            assert!(masked.ends_with("accepted_prefix=unknown"));
            let message = Sampler::default()
                .message(
                    1,
                    &counts,
                    Some(sync::Point {
                        height: 122,
                        hash: Hash256([7; 32]),
                    }),
                    Some(&failure),
                    None,
                )
                .unwrap();
            assert_eq!(
                message,
                format!(
                    "Sync failure sample generation=1 selected_height=122 failed=1 refused=0 last_error=import.validation.micro_transactions operational=true cause=fate_resource_limit failed_height=123 transaction_index=0 phase=memory_value advances=27 maximum_advances=99 {charged} remaining_nodes_before=5 remaining_bytes_before=100 accepted_prefix=unknown"
                )
            );
        }
    }

    #[test]
    fn unavailable_prefix_is_distinct_from_empty_and_untrusted_text_stays_out_of_logs() {
        let mut sample = Sampler::default();
        let mut counts = sync::Counts {
            failed: 1,
            ..Default::default()
        };
        for (progress, error, expected) in [
            (
                None,
                chain::Error::Timeout,
                "import.timeout accepted_prefix=unknown",
            ),
            (
                Some(chain::Report::default()),
                chain::Error::Refused(b"raw bytes".to_vec()),
                "import.refused accepted_prefix=0",
            ),
            (
                None,
                chain::Error::Validation {
                    operational: true,
                    reason: "Micro(Transactions(\n".repeat(2000),
                },
                "import.validation.micro_transactions operational=true accepted_prefix=unknown",
            ),
            (
                None,
                chain::Error::Storage(ae_chain::repository::Error::Backend("raw path".into())),
                "import.storage accepted_prefix=unknown",
            ),
        ] {
            let failure = sync::Error::Import(chain::Failure { progress, error });
            let message = sample
                .message(1, &counts, None, Some(&failure), None)
                .unwrap();
            assert_eq!(
                message,
                format!(
                    "Sync failure sample generation=1 selected_height=unknown failed={} refused=0 last_error={expected}",
                    counts.failed
                )
            );
            counts.failed += 1;
        }
    }
}
