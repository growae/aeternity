use super::{params::*, *};
use ae_codec::api::ApiType;

pub fn decode(request: &Map<String, Value>) -> Action {
    match decode_inner(request) {
        Ok(action) => action,
        Err(Failure::Error(error)) => Action::Error(error),
        Err(Failure::Silent) => Action::NoReply,
    }
}
fn invoke(method: Method, arguments: Vec<Argument>) -> Action {
    Action::Invoke(Invocation { method, arguments })
}
fn decode_inner(request: &Map<String, Value>) -> Result<Action> {
    let method = request.get("method").and_then(Value::as_str).unwrap_or("");
    let empty = Value::Object(Map::new());
    let params = request.get("params").unwrap_or(&empty);
    let p = params.as_object();
    let has = |fields: &[&str]| p.is_some_and(|p| fields.iter().all(|k| p.contains_key(*k)));
    let get = |name: &str| {
        p.and_then(|p| p.get(name))
            .expect("checked required parameter")
    };
    let opts = || options(method, params);
    let one_options = |method, options| invoke(method, vec![Argument::Options(options)]);
    use ApiType as K;
    use Method as M;
    Ok(match method {
        "channels.system" if has(&["action"]) && get("action") == "ping" => {
            Action::Reply(Message::new("system", Some("pong"), None))
        }
        "channels.system" if has(&["action"]) && get("action") == "stop" => invoke(M::Stop, vec![]),
        "channels.history.fetch" if request.contains_key("params") => {
            one_options(M::History, opts()?)
        }
        "channels.update.new" if has(&["from", "to", "amount"]) => {
            let amount = number(get("amount"))?;
            let (from, to) = match (
                hash(get("from"), K::AccountPubkey),
                hash(get("to"), K::AccountPubkey),
            ) {
                (Some(a), Some(b)) => (Argument::Binary(a), Argument::Binary(b)),
                _ => return Err(Error::broken(&["account"]).into()),
            };
            invoke(
                M::Transfer,
                vec![from, to, amount, Argument::Options(opts()?)],
            )
        }
        "channels.update.new_contract"
            if has(&["vm_version", "abi_version", "deposit", "code", "call_data"]) =>
        {
            let deposit = number(get("deposit"))?;
            let vm = number(get("vm_version"))?;
            let abi = number(get("abi_version"))?;
            let (code, data) = match (
                hash(get("code"), K::ContractBytearray),
                hash(get("call_data"), K::ContractBytearray),
            ) {
                (Some(a), Some(b)) => (Argument::Binary(a), Argument::Binary(b)),
                _ => return Err(Error::broken(&["bytearray"]).into()),
            };
            let mut o = opts()?;
            o.extend([
                ("deposit", deposit),
                ("vm_version", vm),
                ("abi_version", abi),
                ("code", code),
                ("call_data", data),
            ]);
            one_options(M::CreateContract, o)
        }
        "channels.update.call_contract" | "channels.dry_run.call_contract"
            if has(&["contract_id", "abi_version", "amount", "call_data"]) =>
        {
            let amount = number(get("amount"))?;
            let abi = number(get("abi_version"))?;
            let (contract, data) = pair(
                get("contract_id"),
                K::ContractPubkey,
                "contract",
                get("call_data"),
                K::ContractBytearray,
                "bytearray",
            )?;
            let mut o = opts()?;
            o.extend([
                ("amount", amount),
                ("abi_version", abi),
                ("contract", contract),
                ("call_data", data),
            ]);
            one_options(
                if method == "channels.dry_run.call_contract" {
                    M::DryRun
                } else {
                    M::CallContract
                },
                o,
            )
        }
        "channels.get.contract_call" if has(&["contract_id", "caller_id", "round"]) => {
            let round = number(get("round"))?;
            let (contract, caller) = pair(
                get("contract_id"),
                K::ContractPubkey,
                "contract",
                get("caller_id"),
                K::AccountPubkey,
                "account",
            )?;
            invoke(M::ContractCall, vec![contract, caller, round])
        }
        "channels.clean_contract_calls" => invoke(M::PruneCalls, vec![]),
        "channels.get.balances" if has(&["accounts"]) => invoke(
            M::Balances,
            vec![Argument::List(
                keys(get("accounts"), K::AccountPubkey)
                    .ok_or_else(|| Error::broken(&["account"]))?,
            )],
        ),
        "channels.get.offchain_state" if request.contains_key("params") && p.is_some() => {
            invoke(M::OffchainState, vec![])
        }
        "channels.get.contract" if has(&["pubkey"]) => invoke(
            M::Contract,
            vec![bytes(get("pubkey"), K::ContractPubkey, "contract")?],
        ),
        "channels.get.poi" if request.contains_key("params") => {
            let p = p.ok_or(Failure::Silent)?;
            let empty = Value::Array(vec![]);
            let accounts = keys(p.get("accounts").unwrap_or(&empty), K::AccountPubkey);
            let contracts = keys(p.get("contracts").unwrap_or(&empty), K::ContractPubkey);
            let (accounts, contracts) = match (accounts, contracts) {
                (Some(a), Some(b)) => (a, b),
                (None, Some(_)) => return Err(Error::broken(&["account"]).into()),
                (Some(_), None) => return Err(Error::broken(&["contract"]).into()),
                _ => return Err(Error::broken(&["account", "contract"]).into()),
            };
            let mut arguments: Vec<_> = accounts
                .into_iter()
                .chain(contracts.iter().cloned())
                .map(|key| Argument::Tuple(vec![Argument::Atom("account"), key]))
                .collect();
            arguments.extend(
                contracts
                    .into_iter()
                    .map(|key| Argument::Tuple(vec![Argument::Atom("contract"), key])),
            );
            invoke(M::Poi, vec![Argument::List(arguments)])
        }
        "channels.message" if has(&["to", "info"]) => {
            let to = bytes(get("to"), K::AccountPubkey, "account")?;
            let mut o = opts()?;
            let from = o.remove("from").unwrap_or(Argument::Atom("me"));
            invoke(
                M::Message,
                vec![from, to, Argument::Json(get("info").clone())],
            )
        }
        "channels.deposit" | "channels.withdraw" if has(&["amount"]) => {
            let amount = number(get("amount"))?;
            let mut o = opts()?;
            o.insert("amount", amount);
            one_options(
                if method == "channels.deposit" {
                    M::Deposit
                } else {
                    M::Withdraw
                },
                o,
            )
        }
        _ if signing_tag(method).is_some() && has(&["error"]) => {
            let tag = signing_tag(method).unwrap();
            let code = get("error");
            if !integer(code, true).is_some_and(|n| n >= 1.into() && n <= 65535.into()) {
                return Err(Error::atom("error_code").into());
            }
            // Validation accepts a numeric string but passes that original
            // string to the FSM; do not silently coerce it to an integer.
            invoke(
                M::Signature,
                vec![
                    Argument::Atom(tag),
                    Argument::Tuple(vec![Argument::Atom("error"), Argument::Json(code.clone())]),
                ],
            )
        }
        _ if signing_tag(method).is_some() && has(&["signed_tx"]) => {
            let raw = hash(get("signed_tx"), K::Transaction)
                .ok_or_else(|| Error::broken(&["transaction"]))?;
            let signed = Signed::decode(&raw).map_err(|_| Failure::Silent)?;
            invoke(
                M::Signature,
                vec![
                    Argument::Atom(signing_tag(method).unwrap()),
                    Argument::Signed(Box::new(signed)),
                ],
            )
        }
        "channels.leave" => invoke(M::Leave, vec![]),
        "channels.shutdown"
        | "channels.close_solo"
        | "channels.snapshot_solo"
        | "channels.slash"
        | "channels.settle" => {
            let m = match method {
                "channels.shutdown" => M::Shutdown,
                "channels.close_solo" => M::CloseSolo,
                "channels.snapshot_solo" => M::SnapshotSolo,
                "channels.slash" => M::Slash,
                _ => M::Settle,
            };
            one_options(m, opts()?)
        }
        "channels.force_progress"
            if has(&[
                "contract_id",
                "abi_version",
                "amount",
                "call_data",
                "gas_price",
            ]) =>
        {
            let amount = number(get("amount"))?;
            let abi = number(get("abi_version"))?;
            let price = number(get("gas_price"))?;
            let (contract, data) = match (
                hash(get("contract_id"), K::ContractPubkey),
                hash(get("call_data"), K::ContractBytearray),
            ) {
                (Some(a), Some(b)) => (Argument::Binary(a), Argument::Binary(b)),
                _ => return Err(Error::broken(&["account"]).into()),
            };
            let gas = p
                .unwrap()
                .get("gas")
                .cloned()
                .unwrap_or(Value::from(1_000_000));
            let mut o = opts()?;
            o.extend([
                ("amount", amount),
                ("abi_version", abi),
                ("gas_price", price),
                ("contract", contract),
                ("call_data", data),
                ("gas", Argument::Json(gas)),
            ]);
            one_options(M::ForceProgress, o)
        }
        "channels.assume_minimum_depth" if has(&["tx_hash"]) => invoke(
            M::AssumeMinimumDepth,
            vec![bytes(get("tx_hash"), K::TxHash, "tx_hash")?],
        ),
        _ => Action::Error(Error::atom("unhandled")),
    })
}
fn signing_tag(method: &str) -> Option<&'static str> {
    Some(match method {
        "channels.initiator_sign" => "create_tx",
        "channels.responder_sign" => "funding_created",
        "channels.deposit_tx" => "deposit_tx",
        "channels.deposit_ack" => "deposit_created",
        "channels.withdraw_tx" => "withdraw_tx",
        "channels.withdraw_ack" => "withdraw_created",
        "channels.snapshot_solo_tx" => "snapshot_tx",
        "channels.snapshot_solo_sign" => "snapshot_solo_tx",
        "channels.shutdown_sign" => "shutdown",
        "channels.shutdown_sign_ack" => "shutdown_ack",
        "channels.update" => "update",
        "channels.update_ack" => "update_ack",
        "channels.close_solo_tx" | "channels.close_solo_sign" => "close_solo_tx",
        "channels.slash_tx" | "channels.slash_sign" => "slash_tx",
        "channels.settle_tx" | "channels.settle_sign" => "settle_tx",
        "channels.force_progress_tx" | "channels.force_progress_sign" => "force_progress_tx",
        _ => return None,
    })
}
