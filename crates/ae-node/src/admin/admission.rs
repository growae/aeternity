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
        | Operation::Status
        | Operation::Forks(_)
        | Operation::Whitelist(_)
        | Operation::SplitCheck(_)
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
    use ae_mempool::pool::Error as E;
    let worker::Error::Service(Failure::Policy(error)) = error else {
        return Response::failure(error);
    };
    if error.is_operational() {
        return Response::error("Transaction pool request limit reached");
    }
    let reason = match error {
        E::AlreadyKnown => "already_known",
        E::AlreadyAccepted => "already_accepted",
        E::NoOrigin => "no_origin",
        E::NonceTooLow => "nonce_too_low",
        E::NonceTooHigh => "nonce_too_high",
        E::GeneralizedAccount => "generalized_account_cant_sign_non_meta_tx",
        E::TooMuchAuthGas => "too_much_gas_for_auth_function",
        E::InvalidAtProtocol => "invalid_at_protocol",
        E::Signature(_) => "signature_check_failed",
        E::TooLowFee => "too_low_fee",
        E::TooLowGasPrice => "too_low_gas_price",
        E::TooLowMinerGasPrice => "too_low_gas_price_for_miner",
        E::NotPayable => "account_is_not_payable",
        E::UnresolvedRecipient => "could_not_resolve_recipient",
        E::TtlExpired => "ttl_expired",
        _ => return Response::error("Transaction pool unavailable"),
    };
    Response::error(&format!("Transaction push failed: {reason}"))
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
