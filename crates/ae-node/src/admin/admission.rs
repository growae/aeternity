use super::*;
use ae_codec::api::{self, ApiType};
use ae_tx::{SignedTransaction, Transaction};
use std::sync::Arc;

type Signed = SignedTransaction<Transaction>;
pub(super) enum Decoded {
    Size(Selection),
    Inspect(Hash256),
    MinerGasPrice,
    SetMinerGasPrice(Unsigned),
    Delete(Hash256),
    Push {
        transaction: Arc<Signed>,
        force: bool,
    },
}
pub(super) fn decode(operation: Operation) -> Result<Decoded, Response> {
    Ok(match operation {
        Operation::Recording(_)
        | Operation::Console(_)
        | Operation::Plugin(_)
        | Operation::Peer(_)
        | Operation::Configuration(_)
        | Operation::ModeStatus(_)
        | Operation::Switch(_)
        | Operation::Rollback(_)
        | Operation::Migrate { .. }
        | Operation::Status
        | Operation::Forks(_)
        | Operation::Whitelist(_)
        | Operation::SplitCheck(_)
        | Operation::Scan(_)
        | Operation::Interactive(_) => {
            return Err(Response::error("Invalid transaction pool command"));
        }
        Operation::Size(show) => Decoded::Size(show),
        Operation::Inspect(hash) => Decoded::Inspect(hash),
        Operation::MinerGasPrice => Decoded::MinerGasPrice,
        Operation::SetMinerGasPrice(price) => Decoded::SetMinerGasPrice(price),
        Operation::Delete(hash) => Decoded::Delete(hash),
        Operation::Push { encoded, force } => Decoded::Push {
            transaction: transaction(&encoded)?,
            force,
        },
    })
}
fn transaction(encoded: &str) -> Result<Arc<Signed>, Response> {
    let invalid = || Response::error("Decode error, the transaction is invalid");
    // Reject foreign prefixes before invoking potentially quadratic Base58.
    if !encoded.starts_with("tx_") {
        return Err(invalid());
    }
    let (kind, bytes) = api::decode_with_limit(encoded, 8 << 20).map_err(|error| {
        if error == api::ApiError::ResourceLimit {
            Response::error("Transaction decoding limit reached")
        } else {
            invalid()
        }
    })?;
    if kind != ApiType::Transaction {
        return Err(invalid());
    }
    let limits = ae_tx::TransactionLimits {
        rlp: ae_codec::rlp::DecodeLimits {
            max_input_bytes: 8 << 20,
            max_items: 65536,
            max_depth: 64,
        },
        max_layers: 64,
        max_total_bytes: 32 << 20,
    };
    let state = ae_state::transport::Config {
        limits: ae_state::transport::Limits {
            max_input_bytes: 8 << 20,
            max_items: 65536,
            max_depth: 64,
            max_entries: 65536,
            max_work_bytes: 32 << 20,
            ..Default::default()
        },
        ..Default::default()
    };
    Signed::decode_with_state_config(&bytes, limits, state)
        .map(Arc::new)
        .map_err(|error| {
            if error.is_operational() {
                Response::error("Transaction decoding limit reached")
            } else {
                invalid()
            }
        })
}
pub(super) fn pushed() -> Response {
    Response::ok("The transaction is being put in the pool.\n".into())
}
pub(super) fn deleted() -> Response {
    Response::ok("Tx deleted from the pool.\n".into())
}
pub(super) fn push_failure(error: worker::Error) -> Response {
    let worker::Error::Service(Failure::Policy(error)) = error else {
        return Response::failure(error);
    };
    match crate::runtime::pool_push_reason(&error) {
        Some(reason) => Response::error(&format!("Transaction push failed: {reason}")),
        None if error.is_operational() => Response::error("Transaction pool request limit reached"),
        None => Response::error("Transaction pool unavailable"),
    }
}
pub(super) fn mutation_failure(error: worker::Error, push: bool) -> Response {
    match error {
        worker::Error::Service(Failure::Policy(_)) | worker::Error::Stopped => {
            if push {
                push_failure(error)
            } else {
                Response::failure(error)
            }
        }
        _ => Response::error("Admin command failed; transaction outcome is unknown"),
    }
}
