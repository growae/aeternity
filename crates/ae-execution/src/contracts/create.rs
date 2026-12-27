// aeprimop:contract_create/prepare_init_call, fa2a6d7.
// Copyright (c) 2019, Aeternity Anstalt. ISC notice in repository LICENSE.
use super::*;
use ae_codec::{rlp, sophia::SophiaCode};
use ae_protocol::Protocol;
use ae_state::{
    accounts::Account,
    contracts::{Code as StoredCode, Contract, Nonce},
};
use ae_vm_fate::{
    abi,
    code::{Code, CodeError, NativeFailure},
    encoding,
    value::Value,
};

#[allow(clippy::too_many_arguments)]
pub fn execute_signed_create<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    signed: &ae_tx::SignedTransaction<ContractTransaction>,
    trees: &mut Trees<A, C>,
    network: &ae_protocol::NetworkProfile,
    context: &Context,
    vm: &fate::Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
) -> Result<Receipt, Error> {
    execute_signed_create_inner(
        signed,
        trees,
        network,
        context,
        vm,
        limits,
        maximum_steps,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn execute_signed_create_observed<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    signed: &ae_tx::SignedTransaction<ContractTransaction>,
    trees: &mut Trees<A, C>,
    network: &ae_protocol::NetworkProfile,
    context: &Context,
    vm: &fate::Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
) -> fate::resources::Observed<Receipt> {
    let mut usage = fate::resources::ResourceUsage::new(limits, maximum_steps);
    let result = execute_signed_create_inner(
        signed,
        trees,
        network,
        context,
        vm,
        limits,
        maximum_steps,
        Some(&mut usage),
    );
    fate::resources::Observed { result, usage }
}

#[allow(clippy::too_many_arguments)]
fn execute_signed_create_inner<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    signed: &ae_tx::SignedTransaction<ContractTransaction>,
    trees: &mut Trees<A, C>,
    network: &ae_protocol::NetworkProfile,
    context: &Context,
    vm: &fate::Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
    observation: Option<&mut fate::resources::ResourceUsage>,
) -> Result<Receipt, Error> {
    let caller = signed.transaction().signer();
    let signers = if context.ga_authenticated.contains(&caller) {
        vec![]
    } else {
        vec![caller]
    };
    signed
        .verify_signers(&signers, network, context.protocol, context.payer.is_some())
        .map_err(crate::Error::from)?;
    let mut receipt = process_create_observed(
        signed.transaction(),
        trees,
        context,
        vm,
        limits,
        maximum_steps,
        observation,
    )?;
    receipt.transaction_hash = Some(signed.hash());
    Ok(receipt)
}

pub fn process_create<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    tx: &ContractTransaction,
    trees: &mut Trees<A, C>,
    context: &Context,
    vm: &fate::Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
) -> Result<Receipt, Error> {
    process_create_observed(tx, trees, context, vm, limits, maximum_steps, None)
}

fn process_create_observed<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    tx: &ContractTransaction,
    trees: &mut Trees<A, C>,
    context: &Context,
    vm: &fate::Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
    observation: Option<&mut fate::resources::ResourceUsage>,
) -> Result<Receipt, Error> {
    vm.check()?;
    let input = fate::resources::operation_limits(limits);
    let (prepared, code) = prepare(
        tx,
        trees,
        context,
        rlp::DecodeLimits {
            max_input_bytes: input.max_bytes,
            max_items: input.max_nodes,
            max_depth: input.max_depth,
        },
        |v| v.is_fate(),
        |_, data| match abi::verify_init_calldata(data, input) {
            Ok(true) => Ok(()),
            Err(ae_vm_fate::Error::ResourceLimit) => Err(Error::ResourceLimit),
            _ => Err(Error::Rejected("bad_init_function")),
        },
    )?;
    run_prepared_observed(
        Invocation::Contract(tx),
        prepared,
        code,
        trees,
        context,
        vm,
        limits,
        maximum_steps,
        observation,
    )
}
#[allow(clippy::too_many_arguments)]
pub(super) fn run_prepared<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    tx: Invocation<'_>,
    prepared: PreparedCall<A, C>,
    code: SophiaCode,
    trees: &mut Trees<A, C>,
    context: &Context,
    vm: &fate::Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
) -> Result<Receipt, Error> {
    run_prepared_observed(
        tx,
        prepared,
        code,
        trees,
        context,
        vm,
        limits,
        maximum_steps,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_prepared_observed<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    tx: Invocation<'_>,
    prepared: PreparedCall<A, C>,
    mut code: SophiaCode,
    trees: &mut Trees<A, C>,
    context: &Context,
    vm: &fate::Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
    mut observation: Option<&mut fate::resources::ResourceUsage>,
) -> Result<Receipt, Error> {
    let PreparedCall {
        contract: init,
        call,
        trees: mut next,
        rollback,
        events,
    } = prepared;
    let version = init.version;
    let call_data = tx.call_data();
    let preparation = fate::resources::Window::new(limits);
    let (mut bytecode, mut remaining) =
        Code::decode_native_bounded(&code.byte_code, vm.order, preparation.limit)
            .map_err(preparation_error)?;
    if version.vm == 5 {
        remaining = bytecode
            .strip_init_native(remaining)
            .map_err(preparation_error)?;
    }
    (code.byte_code, remaining) = bytecode
        .encode_native_bounded(vm.order, remaining)
        .map_err(preparation_error)?;
    code.version = 3;
    if context.protocol <= Protocol::Lima {
        code.compiler_version = Some(b"unknown".to_vec());
    }
    let normalized = code
        .encode()
        .map_err(|e| Error::State(ae_state::contracts::Error::Object(e)))?;
    remaining.max_bytes = remaining
        .max_bytes
        .checked_sub(normalized.len())
        .ok_or(Error::ResourceLimit)?;
    let mut chain = init.clone();
    chain.code = StoredCode::Inline(normalized);
    let metadata = encoding::encode(&Value::Map(BTreeMap::new()), remaining)
        .map_err(|e| Error::Vm(ae_vm_fate::machine::Error::Data(e)))?;
    let writes = BTreeMap::from([(vec![0, 0], metadata)]);
    if next.contracts.is_contract(init.public_key)? {
        next.contracts.enter(&chain, &writes)?;
    } else {
        next.contracts
            .insert(&chain, &writes)
            .map_err(|e| match e {
                ae_state::contracts::Error::AlreadyPresent => {
                    Error::Exception(Exception::Native("already_present"))
                }
                e => e.into(),
            })?;
    }
    let remaining = preparation.carry(remaining)?;
    if let Some(usage) = observation.as_deref_mut() {
        usage.record(fate::resources::Stage::PreparedVmEntry, remaining);
    }
    let completed = fate::execute_observed(
        tx,
        call_data,
        &init,
        call,
        true,
        next,
        context,
        vm,
        remaining,
        maximum_steps,
        observation.as_deref_mut(),
    )?;
    let result = settle(
        tx,
        trees,
        rollback,
        context,
        completed,
        events,
        vm.control.as_ref(),
    );
    if let Some(usage) = observation {
        usage.settled = result.is_ok();
    }
    result
}

// Creation admission/accounting is shared; each VM supplies its init selector.
pub(super) fn prepare<A: NodeWriter + Clone, C: NodeWriter + Clone>(
    tx: &ContractTransaction,
    trees: &Trees<A, C>,
    context: &Context,
    limits: rlp::DecodeLimits,
    accepts: impl FnOnce(ae_protocol::contracts::Version) -> bool,
    mut verify: impl FnMut(&SophiaCode, &[u8]) -> Result<(), Error>,
) -> Result<(PreparedCall<A, C>, SophiaCode), Error> {
    let ContractOperation::Create {
        version,
        code: wrapped,
        deposit,
        call_data,
    } = tx.operation()
    else {
        return Err(Error::UnsupportedOperation);
    };
    check(tx, context)?;
    let owner = tx.signer();
    let mut next = trees.clone();
    let mut changes = BTreeMap::new();
    crate::prepare_sender(&next.accounts, &mut changes, owner, tx.nonce(), context)?;
    next.accounts
        .apply(&changes.into_values().collect::<Vec<_>>())?;
    let rollback = next.clone();
    let owner_value = tx.amount().add(deposit);
    let prepaid = tx.fee().add(&product(tx.gas(), tx.gas_price()));
    let mut events = Vec::new();
    let owner_amount = if let Some(payer) = context.payer.filter(|_| prepaid != 0.into()) {
        spend(&mut next.accounts, payer, &prepaid)?;
        delta(&mut events, payer, prepaid, true, "Chain.fee");
        owner_value
    } else {
        owner_value.add(&prepaid)
    };
    if account(&next.accounts, owner)?.balance() < &owner_amount {
        return Err(crate::Error::InsufficientFunds.into());
    }
    if !version.can_create(context.protocol) {
        return Err(Error::Rejected("illegal_vm_version"));
    }
    if !accepts(*version) {
        return Err(Error::UnsupportedVm(version.vm));
    }
    let code = SophiaCode::decode_with_limits(wrapped, limits).map_err(|e| match e {
        ae_codec::object::ObjectError::Rlp(rlp::DecodeError::ResourceLimit) => Error::ResourceLimit,
        _ => Error::Rejected("bad_sophia_code"),
    })?;
    if !ae_protocol::contracts::serialization_available(
        &u64::from(version.abi).into(),
        &u64::from(code.version).into(),
        context.protocol,
    )
    .map_err(|_| Error::Rejected("bad_sophia_code"))?
    {
        return Err(Error::Rejected("illegal_contract_compiler_version"));
    }
    verify(&code, call_data)?;
    spend(&mut next.accounts, owner, &owner_amount)?;
    delta(&mut events, owner, owner_amount, true, "Contract.amount");
    let nonce = match context.ga_nonces.get(&owner) {
        Some(n) => Nonce::Hash(
            n.as_slice()
                .try_into()
                .map_err(|_| Error::Exception(Exception::Native("function_clause")))?,
        ),
        None => Nonce::Number(tx.nonce()),
    };
    let init = Contract::new(
        owner,
        nonce,
        *version,
        StoredCode::Inline(wrapped.clone()),
        deposit.clone(),
    )?;
    let key = AccountPublicKey(init.public_key);
    let existing = next.accounts.lookup(key)?;
    let is_new = existing.is_none();
    let mut account = existing.unwrap_or_else(|| Account::new(key, 0.into()));
    if is_new || context.protocol > Protocol::Lima {
        account.set_flags(u64::from(!code.payable).into());
    }
    account.earn(tx.amount());
    next.accounts.enter(&account)?;
    delta(
        &mut events,
        key,
        tx.amount().clone(),
        false,
        "Contract.amount",
    );

    let call = Call::new(
        Id::new(IdTag::Account, owner.0),
        tx.nonce().clone(),
        init.public_key,
        None,
        context.height.into(),
        tx.gas_price().clone(),
    );
    Ok((
        PreparedCall {
            contract: init,
            call,
            trees: next,
            rollback,
            events,
        },
        code,
    ))
}

pub(super) fn preparation_error(failure: NativeFailure) -> Error {
    use ae_vm_fate::native::{Class, Term};
    match failure.exception {
        Some(exception) => match (&exception.class, &exception.reason) {
            (Class::Error, Term::Atom(reason)) => Error::Exception(Exception::Native(reason)),
            (Class::Exit, Term::Atom(reason)) => Error::Exception(Exception::Exit(reason)),
            _ => Error::NativeException(Box::new(exception)),
        },
        None => match failure.error {
            CodeError::Data(ae_vm_fate::Error::ResourceLimit) => Error::ResourceLimit,
            e => Error::BytecodePreparation(e),
        },
    }
}
