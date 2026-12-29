// aefa_gen_dispatch, aefa_fate and aefa_fate_op, fa2a6d7.
// Copyright (c) 2019, Aeternity Anstalt. ISC notice in repository LICENSE.
use crate::{
    Error as DataError, Limits,
    code::{Instruction, Operand},
    gas::{self, Meter},
    maps::{MapOrder, listing::Overrides},
    opcodes::Opcode,
    stack::{self, Accumulator},
    store::{Gas, RegisterRead, StoreError, Stores, read::CachedSubtreeBackend},
    types::Version as VmVersion,
    value::{self, Value},
};
use num_bigint::{BigInt, Sign};
use std::collections::BTreeMap;
mod binary;
mod bls;
mod compare;
mod crypto;
mod memory;
pub use memory::Memory;
mod numbers;
mod ops;
pub mod program;
pub mod resources;
use program::remote::StoreAccess;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Register {
    Argument(Value),
    Variable(Value),
}
#[derive(Debug, Clone)]
pub struct State<S> {
    pub accumulator: Accumulator,
    pub memory: Memory,
    pub meter: Meter,
    pub stores: Stores<S>,
}
// Reserved gas is the sum of gas_store entries in the caller's call stack.
// Authentication and chain mode must come from the VM invocation, not clients.
#[derive(Debug, Clone)]
pub struct Context {
    pub current_contract: [u8; 32],
    pub vm_version: VmVersion,
    pub in_auth: bool,
    pub on_chain: bool,
    pub reserved_gas: BigInt,
    // Pinned native integer capacity; never infer it from the Rust host.
    pub arithmetic_word_size: crate::maps::order::WordSize,
    pub unicode_profile: crate::unicode::Profile,
    pub bls_profile: ae_crypto::bls::Profile,
}
pub struct Executor<'a, S, O> {
    pub context: &'a Context,
    pub order: &'a O,
    pub overrides: &'a Overrides,
    // A fetched contract is inserted into the VM store only when the original
    // ensure_contract_store site is reached. Retrying a NeedContract result
    // with this source populated preserves all earlier failure checkpoints.
    pub contracts: &'a BTreeMap<[u8; 32], S>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reason {
    OutOfGas,
    EmptyStack(usize),
    MissingMapKey,
    HeadEmpty,
    TailEmpty,
    Arithmetic(&'static str),
    DivisionByZero,
    ModuloByZero,
    Undefined(Register),
    Type {
        operation: &'static str,
        arguments: Vec<Value>,
    },
    ValueType {
        value: Value,
        expected: &'static str,
    },
    BadMap {
        operation: &'static str,
        value: Value,
    },
    InvalidTupleSize(Value),
    ElementBounds(Value),
    BadVariantSize(usize),
    BadVariantTag(usize),
    Unavailable(&'static str),
    AuthTransactionType(&'static str),
    Disabled(Opcode),
    NotAllowedInAuth(Opcode),
    NotAllowedOffchain(Opcode),
    UserExit(Vec<u8>),
    MissingFunction(Value),
    MissingBlock(Value),
    InvalidInitCall,
    PrivateFunction(Value),
    NonPayableFunction(Value),
    FunctionArity {
        given: usize,
        expected: usize,
    },
    CallType {
        arguments: Vec<Value>,
        expected: Vec<crate::types::Type>,
    },
    MissingContract(Vec<u8>),
    ReentrantCall,
    RemoteTypeMismatch,
    BadGasCap(BigInt),
    CallError(&'static str),
    NameEncoding {
        operation: &'static str,
        error: ae_codec::idna::DetailedError,
    },
    Primop {
        operation: &'static str,
        reason: &'static str,
    },
    BadReturnType {
        value: Value,
        expected: crate::types::Type,
    },
    LogIllegalInt(BigInt),
    LogIllegalBits,
    NotImplemented(&'static str),
    DisabledName(&'static str),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Exception {
    Exit(&'static str),
    UnknownInstruction,
    Native(&'static str),
    DetachedDuplicateIndex,
    DetachedValueType {
        value: Value,
        expected: &'static str,
    },
    // Malformed lower-level stores retain structured data failures. Mapping
    // every such failure to exact Erlang reason text belongs to the adapter.
    StoreData,
    Host {
        operation: &'static str,
        detail: String,
    },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error<E> {
    Data(DataError),
    Backend(E),
    NeedContract([u8; 32]),
    ProtocolMismatch,
    Unsupported(Opcode),
    UnsupportedContractKey(Vec<u8>),
    NeedCode([u8; 32]),
    FinalizationRequiresReturn,
    // The original native code has undefined behavior for this input. Keep
    // this outside VM outcomes: it must not become block validity or an abort.
    UnresolvedNativeBehavior {
        opcode: Opcode,
        profile: ae_crypto::bls::Profile,
    },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Control {
    Next,
    Jump(Value),
}
#[derive(Debug, Clone)]
pub enum Outcome<S, C = Control> {
    Continue {
        state: State<S>,
        control: C,
        remaining_limits: Limits,
    },
    Abort {
        state: State<S>,
        reason: Reason,
        remaining_limits: Limits,
    },
    Revert {
        state: State<S>,
        value: Vec<u8>,
        remaining_limits: Limits,
    },
    Exception(Exception),
}
enum Fault<E> {
    Abort(Reason),
    Revert(Vec<u8>),
    Exception(Exception),
    Operational(Error<E>),
}
type ActionResult<S, H, C> = Result<(Outcome<S, C>, H), Error<<S as crate::store::Backend>::Error>>;
impl<E> From<DataError> for Fault<E> {
    fn from(e: DataError) -> Self {
        Self::Operational(Error::Data(e))
    }
}
struct Step<'a, 'b, S, O, H = ()> {
    host: H,
    entry_host: H,
    state: State<S>,
    // Dispatch only changes gas before the instruction reads its operands.
    // Borrow the rest of the input until an abort or APPEND needs a snapshot.
    entry: &'a State<S>,
    entry_gas: Option<BigInt>,
    executor: &'a Executor<'b, S, O>,
    remaining: Limits,
    reserved_gas: BigInt,
    context: Context,
    defer_program_jumps: bool,
    hold_pushed_list: bool,
    reset_debug_on_jump: bool,
}
impl<S: CachedSubtreeBackend, O: MapOrder> Executor<'_, S, O> {
    // An unimplemented opcode is an operational stop, never an invented VM
    // failure or successful no-op. The complete interpreter remains in scope.
    pub fn step(
        &self,
        state: &State<S>,
        instruction: &Instruction,
        limits: Limits,
    ) -> Result<Outcome<S>, Error<S::Error>> {
        self.step_with(
            state,
            instruction,
            limits,
            ops::supported(instruction.opcode),
            false,
            |step| step.eval(instruction),
        )
    }
    fn step_with<C>(
        &self,
        state: &State<S>,
        instruction: &Instruction,
        limits: Limits,
        supported: bool,
        debug_enabled: bool,
        eval: impl FnOnce(&mut Step<'_, '_, S, O>) -> Result<C, Fault<S::Error>>,
    ) -> Result<Outcome<S, C>, Error<S::Error>> {
        self.step_with_host(
            state,
            instruction,
            limits,
            supported,
            debug_enabled,
            (),
            eval,
        )
        .map(|(out, ())| out)
    }
    #[allow(clippy::too_many_arguments)]
    fn step_with_host<C, H: StoreAccess<S::Error>>(
        &self,
        state: &State<S>,
        instruction: &Instruction,
        limits: Limits,
        supported: bool,
        debug_enabled: bool,
        host: H,
        eval: impl FnOnce(&mut Step<'_, '_, S, O, H>) -> Result<C, Fault<S::Error>>,
    ) -> ActionResult<S, H, C> {
        let mut checkpoint = resources::Checkpoint::new(self.context.current_contract, limits);
        self.step_with_host_checkpoint(
            state,
            instruction,
            limits,
            supported,
            debug_enabled,
            host,
            &mut checkpoint,
            eval,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn step_with_host_checkpoint<C, H: StoreAccess<S::Error>>(
        &self,
        state: &State<S>,
        instruction: &Instruction,
        limits: Limits,
        supported: bool,
        debug_enabled: bool,
        host: H,
        checkpoint: &mut resources::Checkpoint,
        eval: impl FnOnce(&mut Step<'_, '_, S, O, H>) -> Result<C, Fault<S::Error>>,
    ) -> ActionResult<S, H, C> {
        checkpoint.location.opcode = Some(instruction.opcode);
        let info = instruction.opcode.info();
        if instruction.operands.len() != info.arity
            || info
                .literal_operands
                .iter()
                .any(|&i| !matches!(instruction.operands[i], Operand::Immediate(_)))
        {
            return Ok((Outcome::Exception(Exception::UnknownInstruction), host));
        }
        if program::debug::supported(instruction.opcode) && !debug_enabled {
            return Ok((Outcome::Exception(Exception::UnknownInstruction), host));
        }
        self.action_with_host_checkpoint(
            state,
            &instruction.operands,
            limits,
            host,
            checkpoint,
            |step| {
                if !info.offchain && !self.context.on_chain {
                    return Err(Fault::Abort(Reason::NotAllowedOffchain(instruction.opcode)));
                }
                if !info.in_auth && self.context.in_auth {
                    return Err(Fault::Abort(Reason::NotAllowedInAuth(instruction.opcode)));
                }
                if !supported {
                    return Err(Fault::Operational(Error::Unsupported(instruction.opcode)));
                }
                step.spend(
                    instruction
                        .opcode
                        .gas_at_protocol(state.meter.protocol)
                        .into(),
                )?;
                step.entry_gas = Some(step.state.meter.gas.clone());
                eval(step)
            },
        )
    }
    fn action<C>(
        &self,
        state: &State<S>,
        operands: &[Operand],
        limits: Limits,
        eval: impl FnOnce(&mut Step<'_, '_, S, O>) -> Result<C, Fault<S::Error>>,
    ) -> Result<Outcome<S, C>, Error<S::Error>> {
        self.action_with_host(state, operands, limits, (), eval)
            .map(|(out, ())| out)
    }
    fn action_with_host<C, H: StoreAccess<S::Error>>(
        &self,
        state: &State<S>,
        operands: &[Operand],
        limits: Limits,
        host: H,
        eval: impl FnOnce(&mut Step<'_, '_, S, O, H>) -> Result<C, Fault<S::Error>>,
    ) -> ActionResult<S, H, C> {
        let mut checkpoint = resources::Checkpoint::new(self.context.current_contract, limits);
        self.action_with_host_checkpoint(state, operands, limits, host, &mut checkpoint, eval)
    }
    #[allow(clippy::too_many_arguments)]
    fn action_with_host_checkpoint<C, H: StoreAccess<S::Error>>(
        &self,
        state: &State<S>,
        operands: &[Operand],
        limits: Limits,
        host: H,
        checkpoint: &mut resources::Checkpoint,
        eval: impl FnOnce(&mut Step<'_, '_, S, O, H>) -> Result<C, Fault<S::Error>>,
    ) -> ActionResult<S, H, C> {
        use resources::Phase;
        let mut remaining = match state.accumulator.shared_top() {
            Some(cell) => checkpoint.cached(Phase::Accumulator(0), cell, limits),
            None => checkpoint.value(Phase::Accumulator(0), &state.accumulator.top, limits),
        }
        .map_err(Error::Data)?;
        for (index, cell) in state.accumulator.rest.cells().enumerate() {
            remaining = checkpoint
                .cached(Phase::Accumulator(index + 1), cell, remaining)
                .map_err(Error::Data)?;
        }
        remaining = state
            .memory
            .charge(checkpoint, remaining)
            .map_err(Error::Data)?;
        for (index, operand) in operands.iter().enumerate() {
            if let Operand::Argument(v) | Operand::Variable(v) | Operand::Immediate(v) = operand {
                remaining = checkpoint
                    .value(Phase::Operand(index), v, remaining)
                    .map_err(Error::Data)?;
            }
        }
        checkpoint.phase(Phase::Instruction, remaining);
        let mut step = Step {
            entry_host: host.clone(),
            host,
            defer_program_jumps: false,
            hold_pushed_list: false,
            reset_debug_on_jump: true,
            context: self.context.clone(),
            state: state.clone(),
            entry: state,
            entry_gas: None,
            executor: self,
            remaining,
            reserved_gas: self.context.reserved_gas.clone(),
        };
        step.state
            .stores
            .vm_scope(state.meter.protocol, self.context.current_contract)
            .map_err(|_| Error::ProtocolMismatch)?;
        // Protected unwinding runs a separate action on the entry snapshot.
        // It must see the complete stack even when HD failed before its push.
        if operands.is_empty() {
            step.state.accumulator.restore_top();
        }
        let result = eval(&mut step);
        // Only a successful PUSH into an opaque continuation may defer
        // materialization. Every abort exposes the actual post-push top.
        if !step.hold_pushed_list || result.is_err() {
            step.state.accumulator.restore_top();
        }
        let outcome = match result {
            Ok(control) => Ok(Outcome::Continue {
                state: step.state,
                control,
                remaining_limits: step.remaining,
            }),
            Err(Fault::Abort(reason)) => {
                step.state.meter.gas = match step.native_integer(step.reserved_gas.clone()) {
                    Ok(gas) => gas,
                    Err(Fault::Exception(e)) => return Ok((Outcome::Exception(e), step.host)),
                    _ => unreachable!(),
                };
                Ok(Outcome::Abort {
                    state: step.state,
                    reason,
                    remaining_limits: step.remaining,
                })
            }
            Err(Fault::Exception(e)) => Ok(Outcome::Exception(e)),
            Err(Fault::Revert(value)) => {
                step.state.meter.gas =
                    match step.native_integer(&step.state.meter.gas + &step.reserved_gas) {
                        Ok(gas) => gas,
                        Err(Fault::Exception(e)) => return Ok((Outcome::Exception(e), step.host)),
                        _ => unreachable!(),
                    };
                Ok(Outcome::Revert {
                    state: step.state,
                    value,
                    remaining_limits: step.remaining,
                })
            }
            Err(Fault::Operational(e)) => Err(e),
        }?;
        Ok((outcome, step.host))
    }
}
impl<S: CachedSubtreeBackend, O: MapOrder, H: StoreAccess<S::Error>> Step<'_, '_, S, O, H> {
    fn host_fault(error: program::remote::HostFailure<S::Error>) -> Fault<S::Error> {
        match error {
            program::remote::HostFailure::Unavailable(op) => Fault::Abort(Reason::Unavailable(op)),
            program::remote::HostFailure::AuthTransactionType(kind) => {
                Fault::Abort(Reason::AuthTransactionType(kind))
            }
            program::remote::HostFailure::NameEncoding { operation, error } => {
                Fault::Abort(Reason::NameEncoding { operation, error })
            }
            program::remote::HostFailure::Backend(e) => Fault::Operational(Error::Backend(e)),
            program::remote::HostFailure::ResourceLimit => DataError::ResourceLimit.into(),
            program::remote::HostFailure::Exception(e) => Fault::Exception(e),
            program::remote::HostFailure::Call(s) => Fault::Abort(Reason::CallError(s)),
            program::remote::HostFailure::Primop { operation, reason } => {
                Fault::Abort(Reason::Primop { operation, reason })
            }
        }
    }
    fn check(&mut self, v: &Value) -> Result<(), Fault<S::Error>> {
        self.remaining = value::check_limits(v, self.remaining)?;
        Ok(())
    }
    fn gas_fault(e: gas::Error) -> Fault<S::Error> {
        match e {
            gas::Error::OutOfGas => Fault::Abort(Reason::OutOfGas),
            gas::Error::NativeIntegerLimit => Fault::Exception(Exception::Native("system_limit")),
            gas::Error::Data(e) => e.into(),
            _ => unreachable!(),
        }
    }
    fn spend(&mut self, n: BigInt) -> Result<(), Fault<S::Error>> {
        let left = self.native_integer(&self.state.meter.gas - n)?;
        if left.sign() == Sign::Minus {
            return Err(Fault::Abort(Reason::OutOfGas));
        }
        self.state.meter.gas = left;
        Ok(())
    }
    fn cells(&mut self, n: BigInt) -> Result<(), Fault<S::Error>> {
        let delta = self.native_integer(
            if n.sign() == Sign::Minus && self.state.meter.protocol >= 5 {
                -&n + 2
            } else {
                n
            },
        )?;
        let total = self.native_integer(&self.state.meter.created_cells + &delta)?;
        let cost = if total <= BigInt::from(1024) {
            delta
        } else {
            self.product(&delta, &self.native_integer((&total >> 10) + 1)?)?
        };
        self.state.meter.created_cells = total;
        self.spend(cost)
    }
    fn stack_fault(e: stack::Error) -> Fault<S::Error> {
        match e {
            stack::Error::Data(e) => e.into(),
            stack::Error::EmptyStack => Fault::Abort(Reason::EmptyStack(1)),
            stack::Error::OutOfGas => Fault::Abort(Reason::OutOfGas),
            stack::Error::InvalidDuplicateIndex => {
                Fault::Exception(Exception::DetachedDuplicateIndex)
            }
            stack::Error::ReferenceException(e) => Fault::Exception(Exception::Native(e)),
        }
    }
    fn store_fault(&self, e: StoreError<S::Error>) -> Fault<S::Error> {
        match e {
            StoreError::Data(DataError::ResourceLimit) => DataError::ResourceLimit.into(),
            StoreError::Data(DataError::InvalidOrderProfile) => {
                DataError::InvalidOrderProfile.into()
            }
            StoreError::InvalidOrder => {
                Fault::Operational(Error::Data(DataError::InvalidOrderProfile))
            }
            StoreError::Backend(e) => Fault::Operational(Error::Backend(e)),
            StoreError::ProtocolMismatch => Fault::Operational(Error::ProtocolMismatch),
            StoreError::MissingContract => {
                Fault::Operational(Error::NeedContract(self.context.current_contract))
            }
            StoreError::OutOfGas => Fault::Abort(Reason::OutOfGas),
            StoreError::NativeIntegerLimit => self.native("system_limit"),
            // deserialize/1 matches an empty remainder after decoding.
            StoreError::Data(DataError::TrailingBytes) => self.native("badmatch"),
            // Historical stores use maps:get(MapId, Meta) without a default.
            StoreError::MissingMap => self.native("badkey"),
            _ => Fault::Exception(Exception::StoreData),
        }
    }
    fn ensure_store(&mut self) -> Result<(), Fault<S::Error>> {
        let key = self.context.current_contract;
        if !self.state.stores.has_contract(&key) {
            let store = self
                .executor
                .contracts
                .get(&key)
                .ok_or(Fault::Operational(Error::NeedContract(key)))?;
            self.remaining = self
                .host
                .store_loaded(key, self.remaining)
                .map_err(Self::host_fault)?;
            self.state.stores.put_contract(key, store.clone());
        }
        Ok(())
    }
    fn read(&mut self, operand: &Operand) -> Result<Value, Fault<S::Error>> {
        self.read_operand(operand).map(std::borrow::Cow::into_owned)
    }

    // Preserve the full read charge even when an operation only inspects a
    // register. Stack pops and store reads still produce their owned values.
    fn read_operand<'s>(
        &'s mut self,
        operand: &'s Operand,
    ) -> Result<std::borrow::Cow<'s, Value>, Fault<S::Error>> {
        use std::borrow::Cow;
        match operand {
            Operand::Stack => {
                let result = self.state.accumulator.pop(&mut self.state.meter);
                self.native_meter()?;
                result.map(Cow::Owned).map_err(Self::stack_fault)
            }
            Operand::Immediate(v) => {
                self.check(v)?;
                Ok(Cow::Borrowed(v))
            }
            Operand::Variable(Value::Integer(n)) if n.sign() == Sign::Minus => {
                self.ensure_store()?;
                let position = -n;
                let mut stores = self.state.stores.clone();
                let result = stores
                    .find_value(
                        &self.context.current_contract,
                        &position,
                        Gas::Metered(self.state.meter.gas.clone()),
                        self.remaining,
                    )
                    .map_err(|e| self.store_fault(e))?;
                match result {
                    // Original abort/2 has no undefined_in_store clause.
                    RegisterRead::Missing => Err(self.native("function_clause")),
                    RegisterRead::Cached(v) => {
                        self.check(&v)?;
                        Ok(Cow::Owned(v))
                    }
                    RegisterRead::Loaded {
                        value,
                        bytes,
                        gas: Gas::Metered(gas),
                    } => {
                        self.state.meter.gas = gas;
                        if self.state.meter.protocol < 7 {
                            self.spend(
                                if self.state.meter.protocol >= 5 {
                                    2000
                                } else {
                                    0
                                }
                                .into(),
                            )?;
                            self.state.stores = stores;
                        } else {
                            self.state.stores = stores;
                            self.state
                                .meter
                                .store_read_floor(crate::store::read_gas_cost(bytes))
                                .map_err(Self::gas_fault)?;
                        }
                        self.check(&value)?;
                        Ok(Cow::Owned(value))
                    }
                    _ => unreachable!(),
                }
            }
            Operand::Argument(v) | Operand::Variable(v) => {
                let register = if matches!(operand, Operand::Argument(_)) {
                    Register::Argument(v.clone())
                } else {
                    Register::Variable(v.clone())
                };
                let v = self
                    .state
                    .memory
                    .read(&register, &mut self.remaining)?
                    .ok_or_else(|| Fault::Abort(Reason::Undefined(register)))?;
                Ok(Cow::Borrowed(v))
            }
        }
    }
    fn write(&mut self, to: &Operand, value: Value) -> Result<(), Fault<S::Error>> {
        match to {
            Operand::Stack => {
                self.check(&value)?;
                let result =
                    self.state
                        .accumulator
                        .push(value, &mut self.state.meter, self.remaining);
                self.native_meter()?;
                result.map_err(Self::stack_fault)
            }
            Operand::Immediate(_) => {
                self.check(&value)?;
                Err(Fault::Exception(Exception::Native("function_clause")))
            }
            Operand::Variable(Value::Integer(n)) if n.sign() == Sign::Minus => {
                self.check(&value)?;
                self.ensure_store()?;
                self.state
                    .stores
                    .put_value(&self.context.current_contract, -n, value)
                    .map_err(|e| self.store_fault(e))
            }
            Operand::Argument(v) | Operand::Variable(v) => {
                // Retain the cost of the write for subsequent instruction-entry
                // checks on this immutable register.
                let register = if matches!(to, Operand::Argument(_)) {
                    Register::Argument(v.clone())
                } else {
                    Register::Variable(v.clone())
                };
                self.write_local(register, value::CachedValue::new(value))
            }
        }
    }
    fn write_local(
        &mut self,
        register: Register,
        cell: value::CachedValue,
    ) -> Result<(), Fault<S::Error>> {
        self.remaining = cell
            .check(self.remaining)
            .map_err(|_| DataError::ResourceLimit)?;
        self.state.memory.insert_cell(register, cell);
        Ok(())
    }
    fn type_error(&self, operation: &'static str, arguments: Vec<Value>) -> Fault<S::Error> {
        Fault::Abort(Reason::Type {
            operation,
            arguments,
        })
    }
    fn native(&self, reason: &'static str) -> Fault<S::Error> {
        Fault::Exception(Exception::Native(reason))
    }
    fn entry_state(&self) -> State<S> {
        let mut state = self.entry.clone();
        if let Some(gas) = &self.entry_gas {
            state.meter.gas.clone_from(gas);
        }
        state
    }
    fn restore_entry(&mut self) {
        self.state = self.entry_state();
        self.host = self.entry_host.clone();
    }
    fn entry_abort(&mut self, reason: Reason) -> Fault<S::Error> {
        self.restore_entry();
        Fault::Abort(reason)
    }
}
