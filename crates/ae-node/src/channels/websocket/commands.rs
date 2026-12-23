use super::*;
use crate::channels::{
    registry,
    update_service::{CommandError, Reply, Ticket},
    updates,
};
use ae_channels::{
    jsonrpc::{Action, Argument as A, Invocation, Method as M, Outcome},
    query, signing,
};
use ae_codec::api::{self, ApiType};
use ae_execution::channels::state::ProofKey;
use ae_tx::channels::Update;
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use num_bigint::Sign;
use serde_json::json;

pub(super) struct Session {
    actor: registry::Resident,
    pub client: client::Receiver,
    channel: Option<String>,
    maximum: usize,
    query_bytes: usize,
}
impl Session {
    pub fn new(started: startup::fresh::Started, maximum: usize, query_bytes: usize) -> Self {
        Self {
            actor: started.actor,
            client: started.client,
            channel: None,
            maximum,
            query_bytes,
        }
    }
    pub fn report(
        &mut self,
        report: &ae_channels::client::Report<client::Payload>,
        observer: &crate::channels::recording::Observer,
    ) -> Result<Option<Value>, Error> {
        if let Some(channel) = report.channel {
            let id = api::encode(ApiType::Channel, &channel);
            if self.channel.as_ref().is_some_and(|old| old != &id) {
                return Err(Error::ChannelChanged);
            }
            self.channel = Some(id);
        }
        // An ordinary formatter failure drops this report, as sc_ws_api does.
        Ok(reports::observed(report, self.channel.as_deref(), observer))
    }
    pub async fn frame(
        &mut self,
        bytes: &[u8],
        config: &Config,
        trace: Option<&dyn ae_channels::diagnostics::Output>,
    ) -> Result<Option<Value>, Error> {
        let requests = jsonrpc::unpack(
            bytes,
            ae_codec::jsx::Limits {
                bytes: config.input_bytes,
                string_bytes: config.input_bytes,
                ..Default::default()
            },
        )
        .map_err(|_| Error::Capacity)?;
        let Some(requests) = requests else {
            return Ok(None);
        };
        let mut results = Vec::with_capacity(requests.len());
        let mut used = 0usize;
        for (index, request) in requests.iter().enumerate() {
            // sc_ws_api_jsonrpc:process_request/2 runs once per unpacked item,
            // including errors and no_reply. Record entry before method dispatch.
            if let Some(trace) = trace
                && trace.enabled()
            {
                let method = request.get("method").and_then(Value::as_str);
                trace.observe(
                    "websocket",
                    "process_request",
                    &json!({
                        "index": index,
                        "batch_size": requests.len(),
                        "method": method.filter(|name| name.len() <= 64),
                        "method_bytes": method.map(str::len),
                        "has_id": request.contains_key("id"),
                    }),
                );
            }
            let result = match jsonrpc::decode(request) {
                Action::Reply(message) => Outcome::Reply(message),
                Action::Error(error) => Outcome::Error(error),
                Action::NoReply => Outcome::NoReply,
                Action::Invoke(invocation) => {
                    self.invoke(invocation, Instant::now() + config.operation_timeout)
                        .await?
                }
            };
            // Bound retained batch output before accumulating another query.
            if let Outcome::Reply(message) = &result {
                used = used.saturating_add(
                    serde_json::to_vec(&jsonrpc::notify(message, self.channel.as_deref()))
                        .map_err(|_| Error::Report)?
                        .len(),
                );
            }
            used = used.saturating_add(256);
            if used > self.maximum {
                return Err(Error::Capacity);
            }
            results.push(result);
        }
        Ok(jsonrpc::finish_observed(
            &requests,
            &results,
            self.channel.as_deref(),
            |step| observation::reply(trace, step),
        ))
    }
    async fn invoke(
        &mut self,
        invocation: Invocation,
        deadline: Instant,
    ) -> Result<Outcome, Error> {
        let method = invocation.method;
        let args = invocation.arguments;
        let commands = self.actor.handle().commands();
        let mut keys = None;
        let ticket = match (method, args.as_slice()) {
            (M::Stop, []) => {
                self.actor.stop();
                while matches!(
                    self.actor.status(),
                    registry::Status::Running | registry::Status::Handoff
                ) {
                    self.actor
                        .changed(deadline)
                        .await
                        .map_err(|_| Error::Timeout)?;
                }
                return Ok(Outcome::NoReply);
            }
            (M::History, [A::Options(options)]) => {
                commands.history(history_query(options)?, deadline)
            }
            (M::PruneCalls, []) => commands.prune_local_calls(deadline),
            (M::AssumeMinimumDepth, [hash]) => {
                commands.assume_minimum_depth(Hash256(key(hash)?), deadline)
            }
            (M::Message, [from, to, A::Json(info)]) => {
                let Ok(info) = ae_channels::inband::json_payload(info) else {
                    return Ok(rejected("invalid_request"));
                };
                let from = if matches!(from, A::Atom("me")) {
                    None
                } else {
                    Some(Arc::from(key(from)?.as_slice()))
                };
                commands.message(from, Arc::from(key(to)?.as_slice()), info.into(), deadline)
            }
            (M::Leave, []) => commands.leave(deadline),
            (M::Balances, [A::List(accounts)]) => {
                let accounts = accounts
                    .iter()
                    .map(key)
                    .map(|k| k.map(AccountPublicKey))
                    .collect::<Result<Vec<_>, _>>()?;
                keys = Some(accounts.clone());
                commands.query(
                    query::Request::Balances(accounts),
                    self.query_bytes,
                    deadline,
                )
            }
            (M::OffchainState, []) => {
                commands.query(query::Request::OffchainState, self.query_bytes, deadline)
            }
            (M::Contract, [contract]) => commands.query(
                query::Request::Contract(key(contract)?),
                self.query_bytes,
                deadline,
            ),
            (M::ContractCall, [contract, caller, round]) => {
                // aesc_fsm:get_contract_call/4 guards Round > 0 before the
                // FSM call. The frontend catches a failed guard as no_reply.
                let Some(round) = unsigned(round).filter(|n| *n != 0.into()) else {
                    return Ok(Outcome::NoReply);
                };
                commands.query(
                    query::Request::ContractCall {
                        contract: key(contract)?,
                        caller: AccountPublicKey(key(caller)?),
                        round,
                    },
                    self.query_bytes,
                    deadline,
                )
            }
            (M::Poi, [A::List(items)]) => {
                let items = items
                    .iter()
                    .map(|item| match item {
                        A::Tuple(pair) => match pair.as_slice() {
                            [A::Atom("account"), k] => {
                                Ok(ProofKey::Account(AccountPublicKey(key(k)?)))
                            }
                            [A::Atom("contract"), k] => Ok(ProofKey::Contract(key(k)?)),
                            _ => Err(Error::Report),
                        },
                        _ => Err(Error::Report),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                commands.query(query::Request::Poi(items), self.query_bytes, deadline)
            }
            (M::Signature, [A::Atom(name), signed]) => {
                let tag = signing::Tag::ALL
                    .into_iter()
                    .find(|tag| tag.name() == *name);
                match signed {
                    A::Signed(tx) => {
                        // Original signing_response casts signed transactions;
                        // only explicit signing aborts wait for an FSM reply.
                        // Once admitted, the actor owns the command and its
                        // byte credit even after this receipt is dropped.
                        return match commands.submit_signature(
                            tag.ok_or(Error::Unsupported(method))?,
                            *tx.clone(),
                            deadline,
                        ) {
                            Ok(_) | Err(CommandError::Closed) => Ok(Outcome::NoReply),
                            Err(CommandError::Capacity) => Err(Error::Capacity),
                            Err(CommandError::Timeout) => Err(Error::Timeout),
                            Err(error) => Ok(command_error(error)),
                        };
                    }
                    A::Tuple(parts) => match parts.as_slice() {
                        [A::Atom("error"), A::Json(Value::Number(code))] => {
                            let code = code
                                .as_u64()
                                .and_then(|n| u16::try_from(n).ok())
                                .ok_or(Error::Unsupported(method))?;
                            commands.abort_signature(
                                tag,
                                signing::abort::Code::Integer(code),
                                deadline,
                            )
                        }
                        [A::Atom("error"), A::Json(Value::String(code))] => commands
                            .abort_signature(
                                tag,
                                signing::abort::Code::Binary(Arc::from(code.as_bytes())),
                                deadline,
                            ),
                        _ => return Err(Error::Unsupported(method)),
                    },
                    _ => return Err(Error::Unsupported(method)),
                }
            }
            (M::Deposit | M::Withdraw, [A::Options(options)]) => {
                let Some(amount) = unsigned(options.get("amount").ok_or(Error::Report)?) else {
                    return Ok(rejected("negative_amount"));
                };
                let metadata = metadata(options)?
                    .into_iter()
                    .map(|update| match update {
                        Update::Meta { data } => data,
                        _ => unreachable!(),
                    })
                    .collect::<Vec<_>>()
                    .into();
                commands.adjustment_raw(
                    crate::channels::adjustment::Command {
                        kind: if method == M::Deposit {
                            ae_channels::adjustment::Kind::Deposit
                        } else {
                            ae_channels::adjustment::Kind::Withdraw
                        },
                        account: None,
                        amount,
                        metadata,
                        options: pricing(options)?,
                        block: self.block(options)?,
                    },
                    deadline,
                )
            }
            (M::Shutdown, [A::Options(options)]) => {
                commands.mutual_close_raw(pricing(options)?, self.block(options)?, deadline)
            }
            (M::ForceProgress, [A::Options(options)]) => {
                let get = |name| options.get(name).ok_or(Error::Report);
                let A::Json(Value::Number(gas)) = get("gas")? else {
                    return Ok(Outcome::NoReply);
                };
                let (Some(amount), Some(gas_price), Ok(gas)) = (
                    unsigned(get("amount")?),
                    unsigned(get("gas_price")?),
                    Unsigned::from_decimal(&gas.to_string()),
                ) else {
                    // Native public wrapper guards fail before calling the FSM.
                    return Ok(Outcome::NoReply);
                };
                let request = updates::Contract::ForceProgress {
                    contract: key(get("contract")?)?,
                    abi_version: integer(get("abi_version")?)?,
                    amount,
                    call_data: binary(get("call_data")?)?,
                    gas,
                    gas_price,
                };
                let pricing = pricing(options)?;
                commands.force_progress_raw(
                    crate::channels::force_progress::Call::Raw(Arc::new(request)),
                    crate::channels::force_progress::RawOptions {
                        nonce: pricing.pricing.nonce,
                        fee: pricing.pricing.fee,
                        ttl: None,
                        default_ttl: Default::default(),
                    },
                    self.block(options)?,
                    deadline,
                )
            }
            (M::CloseSolo | M::SnapshotSolo | M::Slash | M::Settle, [A::Options(options)]) => {
                use ae_channels::unilateral::Kind;
                let kind = match method {
                    M::CloseSolo => Kind::CloseSolo,
                    M::SnapshotSolo => Kind::SnapshotSolo,
                    M::Slash => Kind::Slash,
                    M::Settle => Kind::Settle,
                    _ => unreachable!(),
                };
                commands.unilateral_raw(kind, pricing(options)?, self.block(options)?, deadline)
            }
            (M::CreateContract | M::CallContract | M::DryRun, [A::Options(options)]) => {
                let get = |name| options.get(name).ok_or(Error::Report);
                let contract = if method == M::CreateContract {
                    let Some(deposit) = unsigned(get("deposit")?) else {
                        // The native public wrapper guard throws; JSON-RPC catches
                        // it as no_reply rather than submitting a mutation.
                        return Ok(Outcome::NoReply);
                    };
                    updates::Contract::Create {
                        vm_version: integer(get("vm_version")?)?,
                        abi_version: integer(get("abi_version")?)?,
                        code: binary(get("code")?)?,
                        deposit,
                        call_data: binary(get("call_data")?)?,
                    }
                } else {
                    let Some(amount) = unsigned(get("amount")?) else {
                        return Ok(Outcome::NoReply);
                    };
                    updates::Contract::Call {
                        contract: key(get("contract")?)?,
                        abi_version: integer(get("abi_version")?)?,
                        amount,
                        call_data: binary(get("call_data")?)?,
                    }
                };
                let metadata = metadata(options)?;
                commands.contract(
                    Arc::new(contract),
                    metadata.into(),
                    self.block(options)?,
                    method == M::DryRun,
                    deadline,
                )
            }
            (M::Transfer, [from, to, amount, A::Options(options)]) => {
                let Some(amount) = unsigned(amount) else {
                    return Ok(rejected("negative_amount"));
                };
                let mut updates = vec![Update::Transfer {
                    from: AccountPublicKey(key(from)?),
                    to: AccountPublicKey(key(to)?),
                    amount,
                }];
                updates.extend(metadata(options)?);
                let block = self.block(options)?;
                commands.update(updates.into(), block, deadline)
            }
            // These require the raw-default and recovery coordinators. Do not
            // acknowledge an unexecuted mutation with JSON-RPC's implicit ok.
            _ => return Err(Error::Unsupported(method)),
        };
        let reply = match wait(ticket, deadline).await {
            Ok(reply) => reply,
            Err(CommandError::Capacity) => return Err(Error::Capacity),
            Err(CommandError::Timeout) => return Err(Error::Timeout),
            // An original gen_statem:call after stop exits the request fold.
            // No part of the pending batch reaches the reply formatter.
            // Local pings, repeated stops and casts do not wait on this path.
            Err(CommandError::Closed) if self.actor.handle().stopping() => {
                return Err(Error::OwnerClosed);
            }
            Err(error @ CommandError::NativeException(_)) => {
                return Err(Error::Reconnect(Box::new(error)));
            }
            // sc_ws_api_jsonrpc ignores the leave result. The other three
            // clauses expect a list, ok, or {ok, State} respectively. Before
            // opening, not_ready fails those matches and becomes no_reply.
            Err(CommandError::NotReady)
                if matches!(
                    method,
                    M::Leave | M::History | M::PruneCalls | M::OffchainState
                ) =>
            {
                return Ok(Outcome::NoReply);
            }
            Err(CommandError::UnknownRequest) if method == M::Leave => {
                return Ok(Outcome::NoReply);
            }
            Err(error) => return Ok(command_error(error)),
        };
        Ok(match reply {
            Reply::Done if method == M::PruneCalls => {
                let mut message = jsonrpc::Message::new("calls_pruned", None, None);
                message.reply = true;
                Outcome::Reply(message)
            }
            Reply::Done | Reply::Prepared(_) => Outcome::NoReply,
            // Native race detection acknowledges the command, then reports
            // the conflict through the channel's retained notification stream.
            Reply::Conflict => Outcome::NoReply,
            Reply::DryRun(call) => {
                let (_, value) = reports::query(query::Reply::ContractCall(call))?;
                response("dry_run", "call_contract", value)
            }
            Reply::History(history) => {
                let bytes = match history.json(self.maximum) {
                    Ok(b) => b,
                    Err(_) => return Ok(Outcome::NoReply),
                };
                response(
                    "history",
                    "fetch",
                    serde_json::from_slice(&bytes).map_err(|_| Error::Report)?,
                )
            }
            Reply::Query(query::Reply::Balances(values)) => {
                // Original frontend joins requested keys against the returned
                // balance list, retaining its multiplicity and ordering.
                let mut output = Vec::new();
                for key in keys.unwrap_or_default() {
                    for (account, balance) in &values {
                        if key == *account {
                            if output.len() >= self.maximum / 256 {
                                return Err(Error::Capacity);
                            }
                            output.push(json!({"account":api::encode(ApiType::AccountPubkey,&key.0),"balance":reports::number(balance)}));
                        }
                    }
                }
                response("get", "balances", json!(output))
            }
            Reply::Query(reply) => {
                let (tag, value) = reports::query(reply)?;
                response("get", tag, value)
            }
        })
    }
    fn block(
        &self,
        options: &std::collections::BTreeMap<&'static str, A>,
    ) -> Result<updates::Block, Error> {
        Ok(match options.get("block_hash") {
            Some(value) => updates::Block::Hash(Hash256(key(value)?)),
            // A live reconnect replaces the client but keeps the FSM's
            // original block selection policy (aesc_fsm:pick_onchain_env/2).
            None => updates::Block::Policy(self.actor.handle().pin_policy().clone()),
        })
    }
}
fn pricing(
    options: &std::collections::BTreeMap<&'static str, A>,
) -> Result<ae_channels::unilateral::RawOptions, Error> {
    let get = |field| options.get(field).map(integer).transpose();
    Ok(ae_channels::unilateral::RawOptions {
        pricing: ae_channels::funding::RawOptions {
            nonce: get("nonce")?,
            fee: get("fee")?,
            gas_price: get("gas_price")?,
        },
        ttl: None,
        default_ttl: Default::default(),
    })
}
fn history_query(
    options: &std::collections::BTreeMap<&'static str, A>,
) -> Result<client::HistoryQuery, Error> {
    // The JSON-RPC decoder has already validated every atom and parsed the
    // entire decimal. The FSM returns the first match even for nonpositive n.
    let count = match options.get("n") {
        None => 10,
        Some(A::Integer(n)) if n.sign() != Sign::Plus => 1,
        Some(A::Integer(n)) => i64::try_from(n).unwrap_or(i64::MAX),
        _ => return Err(Error::Report),
    };
    let filter = |key: &str| {
        let Some(value) = options.get(key) else {
            return Ok(None);
        };
        let A::List(items) = value else {
            return Err(Error::Report);
        };
        // Filters test membership. Keep only distinct names, preserving the
        // difference between an absent filter and an explicit empty list.
        let mut names = Vec::<String>::new();
        for item in items {
            let A::Atom(name) = item else {
                return Err(Error::Report);
            };
            if !names.iter().any(|s| s == name) {
                names.push((*name).to_owned());
            }
        }
        Ok(Some(names))
    };
    client::HistoryQuery::new(count, filter("type")?, filter("tag")?).map_err(|_| Error::Capacity)
}
fn metadata(options: &std::collections::BTreeMap<&'static str, A>) -> Result<Vec<Update>, Error> {
    match options.get("meta") {
        None => Ok(vec![]),
        Some(A::List(meta)) => meta
            .iter()
            .map(|item| binary(item).map(|data| Update::Meta { data }))
            .collect(),
        _ => Err(Error::Report),
    }
}
fn binary(argument: &A) -> Result<Vec<u8>, Error> {
    match argument {
        A::Binary(b) => Ok(b.clone()),
        _ => Err(Error::Report),
    }
}
fn integer(argument: &A) -> Result<num_bigint::BigInt, Error> {
    match argument {
        A::Integer(n) => Ok(n.clone()),
        _ => Err(Error::Report),
    }
}
fn key(argument: &A) -> Result<[u8; 32], Error> {
    match argument {
        A::Binary(b) => b.as_slice().try_into().map_err(|_| Error::Report),
        _ => Err(Error::Report),
    }
}
fn unsigned(argument: &A) -> Option<Unsigned> {
    match argument {
        A::Integer(n) if n.sign() != Sign::Minus => Unsigned::from_decimal(&n.to_string()).ok(),
        _ => None,
    }
}
async fn wait(
    ticket: Result<Ticket, CommandError>,
    deadline: Instant,
) -> Result<Reply, CommandError> {
    ticket?.wait(deadline).await
}
fn rejected(reason: &str) -> Outcome {
    Outcome::Error(jsonrpc::Error::atom(reason))
}
fn response(action: &str, tag: &str, payload: Value) -> Outcome {
    let mut message = jsonrpc::Message::new(action, Some(tag), Some(payload));
    message.reply = true;
    Outcome::Reply(message)
}
fn command_error(error: CommandError) -> Outcome {
    if let CommandError::Round(error) = &error
        && let crate::channels::update_session::Error::Unilateral(error) = error.as_ref()
        && let crate::channels::unilateral::Error::Prepare(error) = error.as_ref()
    {
        match error {
            ae_channels::unilateral::Error::NotOffchain => return rejected("not_offchain_tx"),
            ae_channels::unilateral::Error::AlreadyOnchain => return rejected("already_onchain"),
            _ => (),
        }
    }
    let execution = if let CommandError::Round(error) = &error {
        match error.as_ref() {
            crate::channels::update_session::Error::InvalidPubkeys => {
                return rejected("invalid_pubkeys");
            }
            crate::channels::update_session::Error::Execution(error) => Some(error.as_ref()),
            crate::channels::update_session::Error::ForceProgress(error) => match error.as_ref() {
                crate::channels::force_progress::Error::Execution(error) => Some(error.as_ref()),
                _ => None,
            },
            _ => None,
        }
    } else {
        None
    };
    if let Some(updates::Error::Execution(crate::channels::execution::Error::Execution(error))) =
        execution
    {
        use ae_chain::channel::execution::Error as E;
        match error {
            E::Rejected(Some(reason)) if !reason.tuple => return rejected(reason.tag),
            E::State(error) => {
                if let ae_execution::channels::state::Error::Rejected(reason) = error.as_ref() {
                    return rejected(reason);
                }
            }
            _ => (),
        }
    }
    if let CommandError::Round(error) = &error
        && let crate::channels::update_session::Error::Mutual(error) = error.as_ref()
        && matches!(
            error.as_ref(),
            crate::channels::mutual::Error::Prepare(
                ae_channels::mutual::Error::InsufficientBalance
            )
        )
    {
        return rejected("insufficient_balance");
    }
    rejected(match error {
        CommandError::NotReady => "not_ready",
        CommandError::NotAllowedNow => "not_allowed_now",
        CommandError::UnknownRequest => "unknown_request",
        CommandError::Query(query::Error::NotFound) => "not_found",
        CommandError::Query(query::Error::CallNotFound) => "call_not_found",
        CommandError::Query(query::Error::InvalidArguments) => "invalid_arguments",
        _ => "internal_error",
    })
}
pub(super) fn startup_error(error: &startup::fresh::StartError) -> Option<jsonrpc::Error> {
    use ae_channels::startup::init::{CheckError, Error as Init};
    use startup::fresh::{AdmissionError, StartError};
    let reason = match error {
        StartError::Opening(ae_channels::opening::Error::Listener(
            ae_channels::listener::manager::Error::Listener(ae_channels::listener::Error::Io(_)),
        )) => "failed_noise_session_start",
        StartError::Admission(AdmissionError::Check(CheckError::Native(Init::Rejected(
            reason,
        )))) => match *reason {
            "initiator_not_found" | "responder_not_found" => "participant_not_found",
            "channel_reserve_too_low"
            | "push_amount_too_low"
            | "insufficient_initiator_amount"
            | "insufficient_responder_amount"
            | "insufficient_amounts"
            | "lock_period_too_low" => "value_too_low",
            "responder_port_not_allowed" => "responder_port_not_allowed",
            _ => return None,
        },
        StartError::Admission(AdmissionError::Admission(
            ae_channels::admission::Error::ChannelCountLimitExceeded,
        )) => "channel_count_limit_exceeded",
        _ => return None,
    };
    Some(jsonrpc::Error::atom(reason))
}
