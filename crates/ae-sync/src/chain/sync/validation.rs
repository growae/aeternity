// aec_sync:post_blocks reports a failed import even if later peer work
// returns a different error before the next node log sample.
use super::Error;
use crate::chain;

#[derive(Debug)]
pub struct Failure {
    pub number: u64,
    pub cause: String,
    pub accepted_prefix: Option<usize>,
}

impl Failure {
    // Retain one bounded summary, never the block report or validation text.
    pub fn capture(number: u64, error: &Error) -> Option<Self> {
        let Error::Import(failure) = error else {
            return None;
        };
        Some(Self {
            number,
            cause: cause(&failure.error)?,
            accepted_prefix: failure.progress.as_ref().map(|r| r.accepted.len()),
        })
    }
}

pub fn cause(error: &chain::Error) -> Option<String> {
    use chain::Error::*;
    match error {
        Validation {
            operational,
            reason,
        } => Some(format!(
            "validation.{} operational={operational}",
            validation_kind(reason)
        )),
        FateResourceLimit {
            height,
            transaction_index,
            report,
        } => {
            use ae_vm_fate::machine::resources::Phase;
            let phase = match report.checkpoint.phase {
                Phase::Setup => "setup",
                Phase::Environment => "environment",
                Phase::Session => "session",
                Phase::Cursor => "cursor",
                Phase::Accumulator(_) => "accumulator",
                Phase::MemoryKey(_) => "memory_key",
                Phase::MemoryValue(_) => "memory_value",
                Phase::Operand(_) => "operand",
                Phase::Instruction => "instruction",
                Phase::HostStore => "host_store",
                Phase::Finalize => "finalize",
                Phase::AdvanceLimit => "advance_limit",
            };
            let charged = match report.charged_before_checkpoint {
                Some((nodes, bytes)) => {
                    format!("charged_nodes_before={nodes} charged_bytes_before={bytes}")
                }
                None => "charged_nodes_before=unknown charged_bytes_before=unknown".into(),
            };
            let remaining = report.checkpoint.allowance;
            Some(format!(
                "validation.micro_transactions operational=true cause=fate_resource_limit failed_height={height} transaction_index={transaction_index} phase={phase} advances={} maximum_advances={} {charged} remaining_nodes_before={} remaining_bytes_before={}",
                report.attempted_advances,
                report.maximum_advances,
                remaining.nodes,
                remaining.bytes
            ))
        }
        _ => None,
    }
}

// The importer retains a string for validation failures. Only return
// predefined labels for known outer variants, never any part of that string.
fn validation_kind(reason: &str) -> &'static str {
    for (prefix, label) in [
        ("Micro(StateHash ", "micro_state_hash"),
        ("Micro(Transactions(", "micro_transactions"),
        ("Micro(Admission(", "micro_admission"),
        ("Micro(Header(", "micro_header"),
        ("Micro(", "micro_validation"),
        ("Key(StateHash ", "key_state_hash"),
        ("Key(Rewards(", "key_rewards"),
        ("Key(Migration(", "key_migration"),
        ("Key(", "key_validation"),
    ] {
        if reason.starts_with(prefix) {
            return label;
        }
    }
    "other"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_import_validation_retains_a_bounded_summary() {
        let failure = Error::Import(chain::Failure {
            error: chain::Error::Validation {
                operational: false,
                reason: format!("Key(Migration({}", "unbounded".repeat(2000)),
            },
            progress: Some(chain::Report { accepted: vec![] }),
        });
        let saved = Failure::capture(12, &failure).unwrap();
        assert_eq!(saved.number, 12);
        assert_eq!(saved.accepted_prefix, Some(0));
        assert_eq!(saved.cause, "validation.key_migration operational=false");
        for error in [
            Error::Busy,
            Error::Import(chain::Failure {
                error: chain::Error::Busy,
                progress: None,
            }),
            Error::Policy(chain::Error::Validation {
                operational: true,
                reason: "Key(".into(),
            }),
        ] {
            assert!(Failure::capture(13, &error).is_none());
        }
    }
}
