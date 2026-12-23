use super::*;
use ae_channels::client::{Kind, Report};
use ae_codec::api::{self, ApiType};
use ae_tx::channels::Update;
use ae_types::Unsigned;
use serde_json::json;

pub(super) fn number(n: &Unsigned) -> Value {
    let n = num_bigint::BigUint::from_bytes_be(n.as_bytes());
    Value::Number(n.to_string().parse().expect("unsigned JSON integer"))
}
fn update(u: &Update) -> Result<Value, Error> {
    let ak = |key: &[u8]| api::encode(ApiType::AccountPubkey, key);
    let cb = |bytes: &[u8]| api::encode(ApiType::ContractBytearray, bytes);
    Ok(match u {
        Update::Transfer { from, to, amount } => {
            json!({"op":"OffChainTransfer","from":ak(&from.0),"to":ak(&to.0),"amount":number(amount)})
        }
        Update::Deposit { from, amount } => {
            json!({"op":"OffChainDeposit","from":ak(&from.0),"amount":number(amount)})
        }
        Update::Withdraw { to, amount } => {
            json!({"op":"OffChainWithdrawal","to":ak(&to.0),"amount":number(amount)})
        }
        Update::CreateContract {
            owner,
            version,
            code,
            deposit,
            call_data,
        } => {
            json!({"op":"OffChainNewContract","owner":ak(&owner.0),"vm_version":version.vm,"abi_version":version.abi,"code":cb(code),"deposit":number(deposit),"call_data":cb(call_data)})
        }
        Update::CallContract {
            caller,
            contract,
            abi_version,
            amount,
            gas,
            gas_price,
            call_data,
            call_stack,
        } => {
            json!({"op":"OffChainCallContract","caller_id":ak(&caller.0),"contract_id":api::encode(ApiType::ContractPubkey,contract),"abi_version":number(abi_version),"amount":number(amount),"gas":number(gas),"gas_price":number(gas_price),"call_data":cb(call_data),"call_stack":call_stack.iter().map(number).collect::<Vec<_>>()})
        }
        Update::Meta { data } => {
            json!({"op":"OffChainMeta","data":ae_codec::jsx::clean_string(data)})
        }
    })
}
pub(super) fn observed(
    report: &Report<client::Payload>,
    channel: Option<&str>,
    observer: &crate::channels::recording::Observer,
) -> Option<Value> {
    // sc_ws_api:process_from_fsm/3 runs even for suppressed reports.
    let trace=observer.report(|| {
        let kind=match report.kind {Kind::Sign => "sign",Kind::Report => "report"};
        json!({"kind":kind, "tag":observation::bounded(&report.tag), "has_channel":channel.is_some()})
    });
    let message = message(report).ok().flatten()?;
    observation::reply(
        trace.as_deref(),
        jsonrpc::ReplyStep::Notify {
            action: &message.action,
            tag: message.tag.as_deref(),
        },
    );
    Some(jsonrpc::notify(&message, channel))
}

pub(super) fn message(report: &Report<client::Payload>) -> Result<Option<jsonrpc::Message>, Error> {
    use client::Payload as P;
    let mut token = false;
    let (action, tag, mut payload) = match (&report.kind, report.tag.as_str(), &report.info) {
        (Kind::Sign, _, P::Sign(request)) => {
            let tag = match report.tag.as_str() {
                "create_tx" => "initiator_sign",
                "funding_created" => "responder_sign",
                "shutdown" => "shutdown_sign",
                "shutdown_ack" => "shutdown_sign_ack",
                "close_solo_tx" => "close_solo_sign",
                "settle_tx" => "settle_sign",
                "deposit_created" => "deposit_ack",
                "withdraw_created" => "withdraw_ack",
                tag => tag,
            };
            token = true;
            (
                "sign",
                Some(tag),
                json!({"signed_tx":api::encode(ApiType::Transaction,request.signed_bytes()),"updates":request.updates().iter().map(update).collect::<Result<Vec<_>,_>>()?}),
            )
        }
        (Kind::Report, "info", P::FsmUp(id)) => (
            "info",
            None,
            json!({"event":"fsm_up","fsm_id":id.for_client()}),
        ),
        (Kind::Report, "info", P::Died(_)) => ("info", None, json!({"event":"died"})),
        (Kind::Report, "info", P::Info(event)) => {
            token = true;
            ("info", None, json!({"event":event}))
        }
        // Snapshot confirmations pass through event_to_payload unchanged.
        // Only late assumed-depth reports get a tx_type and encoded hash.
        (
            Kind::Report,
            "info",
            P::MinimumDepth {
                event,
                transaction_type,
                transaction,
            },
        ) if event == "min_depth_achieved" => (
            "info",
            None,
            json!({"event":event, "type":transaction_type,
                "tx_hash":ae_codec::jsx::clean_string(&transaction.0)}),
        ),
        (
            Kind::Report,
            "info",
            P::MinimumDepth {
                event,
                transaction_type,
                transaction,
            },
        ) => {
            let mut payload = json!({"event":event,"tx_hash":api::encode(ApiType::TxHash,&transaction.0),"tx_type":transaction_type});
            if let Some(notice) = &report.notice {
                payload["notice"] = json!(notice);
            }
            ("info", None, payload)
        }
        (Kind::Report, "update" | "leave", P::Signed(raw)) => (
            report.tag.as_str(),
            None,
            json!({"state":api::encode(ApiType::Transaction,raw)}),
        ),
        (
            Kind::Report,
            "on_chain_tx",
            P::OnChain {
                transaction,
                transaction_type,
                info,
            },
        ) => (
            "on_chain_tx",
            None,
            json!({"tx":api::encode(ApiType::Transaction,transaction),"type":transaction_type,"info":info}),
        ),
        (
            Kind::Report,
            "conflict",
            P::Conflict {
                channel,
                round,
                code,
            },
        ) => {
            let msg = match code {
                1 => "validation error",
                2 => "conflict",
                3 => "timeout",
                4 => "abort",
                5 => "rejected on-chain",
                128.. => "user-defined",
                _ => "unknown",
            };
            (
                "conflict",
                None,
                json!({"channel_id":api::encode(ApiType::Channel,channel),"round":Value::Number(round.to_string().parse().map_err(|_| Error::Report)?),"error_code":code,"error_msg":msg}),
            )
        }
        (Kind::Report, "message", P::Message { from, to, info }) => {
            let channel = report.channel.ok_or(Error::Report)?;
            (
                "message",
                None,
                json!({"message":{"channel_id":api::encode(ApiType::Channel,&channel),"from":api::encode(ApiType::AccountPubkey,from),"to":api::encode(ApiType::AccountPubkey,to),"info":ae_codec::jsx::clean_string(info)}}),
            )
        }
        // Native unparsed reports and ordinary event_to_payload exceptions
        // disappear at the sc_ws_api catch boundary (including error/debug).
        _ => return Ok(None),
    };
    if token && let Some(id) = &report.fsm_id {
        payload["fsm_id"] = json!(id.for_client());
    }
    Ok(Some(jsonrpc::Message::new(action, tag, Some(payload))))
}

pub(super) fn query(reply: ae_channels::query::Reply) -> Result<(&'static str, Value), Error> {
    use ae_channels::query::Reply;
    Ok(match reply {
        Reply::Round(n) => ("round", number(&n)),
        Reply::Balances(values) => ("balances", json!(values.iter().map(|(key,n)|json!({"account":api::encode(ApiType::AccountPubkey,&key.0),"balance":number(n)})).collect::<Vec<_>>())),
        Reply::OffchainState(state) => ("offchain_state", json!(state)),
        Reply::Poi(raw) => ("poi", json!({"poi":api::encode(ApiType::Poi,&raw)})),
        Reply::Contract { contract: c, store } => ("contract", json!({
            "contract":{"id":api::encode(ApiType::ContractPubkey,&c.public_key),"owner_id":api::encode(ApiType::AccountPubkey,&c.owner.0),"vm_version":c.version.vm,"abi_version":c.version.abi,"active":c.active,"deposit":number(&c.deposit),"referrer_ids":c.referrers.iter().map(|k|api::encode(ApiType::ContractPubkey,k)).collect::<Vec<_>>()},
            "contract_state":store.iter().map(|(k,v)|(api::encode(ApiType::ContractStoreKey,k),Value::String(api::encode(ApiType::ContractStoreValue,v)))).collect::<serde_json::Map<_,_>>()
        })),
        Reply::ContractCall(c) => ("contract_call", json!({"caller_id":api::encode_id(c.caller),"caller_nonce":number(&c.nonce),"height":number(&c.height),"contract_id":api::encode(ApiType::ContractPubkey,&c.contract),"gas_price":number(&c.gas_price),"gas_used":number(&c.gas_used),"return_value":api::encode(ApiType::ContractBytearray,&c.return_value),"return_type":match c.return_type {ae_state::calls::ReturnType::Ok=>"ok",ae_state::calls::ReturnType::Error=>"error",ae_state::calls::ReturnType::Revert=>"revert"},"log":c.log.iter().map(|e|json!({"address":api::encode(ApiType::ContractPubkey,&e.address),"topics":e.topics.iter().filter(|t|t.len()==32).map(|t|Value::Number(num_bigint::BigUint::from_bytes_be(t).to_string().parse().expect("topic integer"))).collect::<Vec<_>>(),"data":api::encode(ApiType::ContractBytearray,&e.data)})).collect::<Vec<_>>()})),
    })
}

#[cfg(test)]
mod tests;
