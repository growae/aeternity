// aehttp_dispatch_ext Hyperchain reads, aeternity fa2a6d7. ISC: LICENSE.
use super::{Config, response::Response};
use crate::runtime;
use ae_codec::api::{self, ApiType};
use ae_hyperchain::consensus_contract::Contracts;
use ae_sync::{
    chain::{self, hyperchain::parent, query::Retained},
    parent_pins,
};
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Operation {
    Pin,
    Contracts,
}
impl Operation {
    fn name(self) -> &'static str {
        match self {
            Self::Pin => "GetPinningTx",
            Self::Contracts => "GetHyperchainContractPubkeys",
        }
    }
}
fn contracts(keys: Contracts) -> Value {
    json!({"staking":api::encode(ApiType::ContractPubkey,&keys.staking),
        "election":api::encode(ApiType::ContractPubkey,&keys.election),
        "rewards":api::encode(ApiType::ContractPubkey,&keys.rewards)})
}
fn pin(data: &parent::Data) -> Result<Value, Response> {
    // Reserve output/conversion bounds before arbitrary-integer formatting or
    // copying the payload/network. The source already bounds its native reads.
    if data.pin.epoch.bits() > 32768
        || data.pin.height.bits() > 32768
        || data.pin.block_hash.len() != 32
        || data.payload.len() > 65536
        || data.parent.network.len() > 4096
    {
        return Err(Response::unavailable(true));
    }
    let number = |n: &num_bigint::BigInt| {
        serde_json::from_str::<Value>(&n.to_string()).map_err(|_| Response::internal())
    };
    Ok(
        json!({"epoch":number(&data.pin.epoch)?,"height":number(&data.pin.height)?,
        "block_hash":api::encode(ApiType::KeyBlockHash,&data.pin.block_hash),
        "parent_payload":super::text::binary(&data.payload),
        "last_leader":api::encode(ApiType::AccountPubkey,data.last_leader.as_ref()),
        "parent_type": match data.parent.chain { parent_pins::Chain::Aeternity=>"aeternity",parent_pins::Chain::Bitcoin=>"btc",parent_pins::Chain::Dogecoin=>"doge" },
        "parent_network_id":super::text::binary(&data.parent.network)}),
    )
}
pub(super) fn finish(operation: Operation, body: Value) -> Response {
    if super::model::valid(operation.name(), &body, true) {
        Response::json(200, body)
    } else {
        Response::invalid_response()
    }
}
fn failure(error: parent::Error) -> Response {
    match error {
        parent::Error::LeaderUnavailable => {
            Response::json(404, json!({"reason":"No pin data available"}))
        }
        parent::Error::Source(e) => super::transport::failure(e),
        parent::Error::Closed => Response::unavailable(false),
        parent::Error::Parent(parent_pins::Error::Busy) => Response::unavailable(true),
        parent::Error::State("selected state changed") => Response::unavailable(true),
        parent::Error::Payload(ae_hyperchain::pin::Error::ResourceLimit) => {
            Response::unavailable(true)
        }
        _ => Response::internal(),
    }
}
pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    captured: Option<&Arc<chain::Importer>>,
    operation: Operation,
) -> Result<Retained<Response>, Response> {
    if !parent.status().ready {
        return Err(Response::unavailable(false));
    }
    let importer = captured.ok_or_else(|| Response::unavailable(false))?;
    // Both native operations enter http_read. Keep source reads, contract
    // execution, JSON conversion and response storage in a retained work job.
    let (permit, remaining) =
        super::transport::admit_read(parent, config, importer, || importer.service_work(64 << 20))
            .await?;
    let source = parent.hyperchain().and_then(|h| h.parent_utilities());
    let keys = parent.information.hyperchain_contracts;
    let ticket = permit
        .submit(move || {
            let body = match operation {
                Operation::Contracts => keys.map(contracts).ok_or_else(Response::internal),
                Operation::Pin => source
                    .ok_or_else(Response::internal)
                    .and_then(|source| source.pinning_data().map_err(failure))
                    .and_then(|data| pin(&data)),
            };
            match body {
                Ok(body) => finish(operation, body),
                Err(response) => response,
            }
        })
        .map_err(super::transport::failure)?;
    let reply = tokio::time::timeout(remaining, ticket.wait_retained())
        .await
        .map_err(|_| Response::internal())?
        .map_err(super::transport::failure)?;
    if !parent.status().ready
        || parent
            .importer()
            .is_none_or(|live| !Arc::ptr_eq(&live, importer))
    {
        return Err(Response::unavailable(false));
    }
    Ok(reply)
}

#[cfg(test)]
mod tests;
