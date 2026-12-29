use super::*;
use crate::maps::{Map, MapError};
use num_traits::ToPrimitive;

pub(super) fn supported(op: Opcode) -> bool {
    use Opcode::*;
    super::binary::supported(op)
        || super::bls::supported(op)
        || super::crypto::supported(op)
        || super::compare::supported(op)
        || super::numbers::supported(op)
        || matches!(
            op,
            Push | Pop
                | Store
                | Dupa
                | Dup
                | Nop
                | Inca
                | Inc
                | Deca
                | Dec
                | And
                | Or
                | Not
                | Tuple
                | Element
                | Setelement
                | MapEmpty
                | MapLookup
                | MapLookupd
                | MapUpdate
                | MapDelete
                | MapMember
                | MapFromList
                | MapSize
                | MapToList
                | Nil
                | IsNil
                | Cons
                | Hd
                | Tl
                | Length
                | Append
                | Jump
                | Jumpif
                | SwitchV2
                | SwitchV3
                | SwitchVn
                | Abort
                | Exit
        )
}
impl<'entry, S: CachedSubtreeBackend, O: MapOrder, H: StoreAccess<S::Error>>
    Step<'entry, '_, S, O, H>
{
    pub(super) fn eval(&mut self, instruction: &Instruction) -> Result<Control, Fault<S::Error>> {
        use Opcode::*;
        let a = &instruction.operands;
        let op = instruction.opcode;
        match op {
            Nop => {}
            Push => {
                if let Some(cell) = self.state.memory.list_operand(&a[0]) {
                    // Keep both the operand read and destination write charges.
                    // The stack independently checks that the push fits.
                    for _ in 0..2 {
                        self.remaining = cell
                            .check(self.remaining)
                            .map_err(|_| DataError::ResourceLimit)?;
                    }
                    let result = self.state.accumulator.push_list(
                        &cell,
                        &mut self.state.meter,
                        self.remaining,
                        self.hold_pushed_list,
                    );
                    self.native_meter()?;
                    result.map_err(Self::stack_fault)?;
                } else {
                    let v = self.read(&a[0])?;
                    self.write(&Operand::Stack, v)?;
                }
            }
            Pop => {
                let v = self.read(&Operand::Stack)?;
                self.write(&a[0], v)?;
            }
            Store => {
                let v = self.read(&a[1])?;
                self.write(&a[0], v)?;
            }
            Dupa | Dup => {
                let n = if op == Dupa {
                    Value::Integer(0.into())
                } else {
                    self.read(&a[0])?
                };
                let result =
                    self.state
                        .accumulator
                        .duplicate(&n, &mut self.state.meter, self.remaining);
                self.native_meter()?;
                result.map_err(Self::stack_fault)?;
            }
            Inca | Inc | Deca | Dec => {
                let to = if matches!(op, Inca | Deca) {
                    &Operand::Stack
                } else {
                    &a[0]
                };
                let v = self.read(to)?;
                let Value::Integer(n) = v else {
                    return Err(if self.state.meter.protocol < 5 {
                        self.native("badarith")
                    } else {
                        Fault::Abort(Reason::ValueType {
                            value: v,
                            expected: "integer",
                        })
                    });
                };
                let n = self.native_integer(n + if matches!(op, Inca | Inc) { 1 } else { -1 })?;
                self.write(to, Value::Integer(n))?;
            }
            And | Or => {
                let x = self.read(&a[1])?;
                let y = self.read(&a[2])?;
                let (Value::Boolean(x), Value::Boolean(y)) = (&x, &y) else {
                    return Err(self.type_error(if op == And { "and" } else { "or" }, vec![x, y]));
                };
                self.write(
                    &a[0],
                    Value::Boolean(if op == And { *x && *y } else { *x || *y }),
                )?;
            }
            Not => {
                let v = self.read(&a[1])?;
                let Value::Boolean(b) = v else {
                    return Err(if self.state.meter.protocol < 5 {
                        self.native("badarg")
                    } else {
                        Fault::Abort(Reason::ValueType {
                            value: v,
                            expected: "boolean",
                        })
                    });
                };
                self.write(&a[0], Value::Boolean(!b))?;
            }
            Tuple => {
                let n = literal(&a[1]);
                let Value::Integer(n) = n else {
                    return Err(Fault::Abort(Reason::InvalidTupleSize(n.clone())));
                };
                if n.sign() == Sign::Minus {
                    return Err(Fault::Abort(Reason::InvalidTupleSize(Value::Integer(
                        n.clone(),
                    ))));
                }
                let size = n.to_usize().ok_or(DataError::ResourceLimit)?;
                let vs = self
                    .state
                    .accumulator
                    .pop_n(size, &mut self.state.meter, self.remaining);
                self.native_meter()?;
                let vs = vs.map_err(Self::stack_fault)?;
                self.cells(n + 2)?;
                self.write(&a[0], Value::Tuple(vs))?;
            }
            Element | Setelement => {
                use std::borrow::Cow;
                let index = self.read(&a[1])?;
                let tuple = self.entry_operand(&a[2])?;
                let replacement = if op == Setelement {
                    Some(self.read(&a[3])?)
                } else {
                    None
                };
                let (Value::Integer(n), Value::Tuple(values)) = (&index, tuple.as_ref()) else {
                    return Err(self.invalid_element(op, index, tuple));
                };
                if n.sign() == Sign::Minus {
                    return Err(self.invalid_element(op, index, tuple));
                }
                let Some(i) = n.to_usize().filter(|&i| i < values.len()) else {
                    return Err(if op == Element {
                        self.entry_abort(Reason::ElementBounds(index))
                    } else {
                        Fault::Abort(Reason::ElementBounds(index))
                    });
                };
                let result = if let Some(v) = replacement {
                    self.cells(BigInt::from(values.len()) + 2)?;
                    // Do not clone the field that is about to be discarded.
                    match tuple {
                        Cow::Borrowed(_) => {
                            let mut next = Vec::with_capacity(values.len());
                            next.extend_from_slice(&values[..i]);
                            next.push(v);
                            next.extend_from_slice(&values[i + 1..]);
                            Value::Tuple(next)
                        }
                        Cow::Owned(Value::Tuple(mut owned)) => {
                            owned[i] = v;
                            Value::Tuple(owned)
                        }
                        _ => unreachable!(),
                    }
                } else {
                    match tuple {
                        Cow::Borrowed(_) => values[i].clone(),
                        Cow::Owned(Value::Tuple(mut owned)) => owned.swap_remove(i),
                        _ => unreachable!(),
                    }
                };
                self.write(&a[0], result)?;
            }
            MapEmpty => {
                self.write(&a[0], Value::Map(Map::new()))?;
                self.cells(2.into())?;
            }
            MapLookup | MapLookupd | MapMember | MapSize | MapToList => {
                self.map_instruction(op, a)?
            }
            MapUpdate | MapDelete => {
                let map = self.read(&a[1])?;
                let key = self.read(&a[2])?;
                let value = if op == MapUpdate {
                    Some(self.read(&a[3])?)
                } else {
                    None
                };
                let result = match map {
                    Value::Map(mut map) if !matches!(key, Value::Map(_)) => {
                        if let Some(v) = value {
                            map.insert(key, v);
                        } else {
                            map.remove(&key);
                        }
                        Value::Map(map)
                    }
                    Value::StoreMap { id, mut cache } => {
                        cache.insert(key, value.unwrap_or(Value::Tombstone));
                        Value::StoreMap { id, cache }
                    }
                    map => {
                        let mut args = vec![map, key];
                        if let Some(v) = value {
                            args.push(v);
                        }
                        return Err(self.type_error(
                            if op == MapUpdate {
                                "map_update"
                            } else {
                                "map_delete"
                            },
                            args,
                        ));
                    }
                };
                self.write(&a[0], result)?;
                if op == MapUpdate {
                    self.cells(2.into())?;
                }
            }
            MapFromList => {
                let v = self.read(&a[1])?;
                let Value::List(vs) = v else {
                    return Err(self.type_error("map_from_list", vec![v]));
                };
                let mut map = Map::new();
                for v in vs {
                    if let Value::Tuple(mut pair) = v {
                        if pair.len() != 2 {
                            return Err(self.native("badarg"));
                        }
                        let v = pair.pop().unwrap();
                        map.insert(pair.pop().unwrap(), v);
                    }
                }
                let cells = BigInt::from(map.len()) + 2;
                self.write(&a[0], Value::Map(map))?;
                self.cells(cells)?;
            }
            Nil => self.write(&a[0], Value::List(vec![]))?,
            IsNil | Hd | Tl | Length => {
                let name = match op {
                    IsNil => "is_nil",
                    Hd => "hd",
                    Tl => "tl",
                    _ => "length",
                };
                if op == Length && self.context.vm_version >= VmVersion::Two {
                    return Err(Fault::Abort(Reason::Unavailable("length")));
                }
                use std::borrow::Cow;
                let local = self.state.memory.list_operand(&a[1]);
                let vs = if let Some(cell) = &local {
                    self.remaining = cell
                        .check(self.remaining)
                        .map_err(|_| DataError::ResourceLimit)?;
                    if op == Tl
                        && let Some(dst) = Memory::local_key(&a[0])
                    {
                        // The source and any saved frames keep their original view.
                        let tail = cell.tail().ok_or(Fault::Abort(Reason::TailEmpty))?;
                        self.write_local(dst, tail)?;
                        return Ok(Control::Next);
                    }
                    if op != Tl {
                        let (head, len) = cell.list_front();
                        let result = match op {
                            IsNil => Value::Boolean(len == 0),
                            Length => Value::Integer(len.into()),
                            Hd => head.ok_or(Fault::Abort(Reason::HeadEmpty))?.clone(),
                            _ => unreachable!(),
                        };
                        self.write(&a[0], result)?;
                        return Ok(Control::Next);
                    }
                    Cow::Borrowed(cell.list().unwrap())
                } else {
                    match self.read_operand(&a[1])? {
                        Cow::Borrowed(Value::List(vs)) => Cow::Borrowed(vs.as_slice()),
                        Cow::Owned(Value::List(vs)) => Cow::Owned(vs),
                        other => {
                            let v = other.into_owned();
                            return Err(self.type_error(name, vec![v]));
                        }
                    }
                };
                let result = match op {
                    IsNil => Value::Boolean(vs.is_empty()),
                    Length => Value::Integer(vs.len().into()),
                    Hd => {
                        if vs.is_empty() {
                            return Err(Fault::Abort(Reason::HeadEmpty));
                        }
                        match vs {
                            Cow::Borrowed(vs) => vs[0].clone(),
                            Cow::Owned(mut vs) => vs.swap_remove(0),
                        }
                    }
                    Tl => {
                        if vs.is_empty() {
                            return Err(Fault::Abort(Reason::TailEmpty));
                        }
                        match vs {
                            Cow::Borrowed(vs) => Value::List(vs[1..].to_vec()),
                            Cow::Owned(mut vs) => {
                                vs.remove(0);
                                Value::List(vs)
                            }
                        }
                    }
                    _ => unreachable!(),
                };
                self.write(&a[0], result)?;
            }
            Cons | Append => {
                if op == Cons
                    && a[1] == Operand::Stack
                    && a[2] == Operand::Stack
                    && let Some(key) = Memory::local_key(&a[0])
                    && let Some(tail) = self.state.accumulator.rest.pop_list_cell()
                {
                    // Both pops are known to be valid, even for a Void head:
                    // a list was immediately below it. Keep the two native
                    // meter checks, then publish the write before charging gas.
                    let acc = &mut self.state.accumulator;
                    let next = acc.rest.pop_front().unwrap_or(Value::Void);
                    let head = std::mem::replace(&mut acc.top, next);
                    for _ in 0..2 {
                        self.state.meter.created_cells -= 1;
                        self.native_meter()?;
                    }
                    self.write_local(key, value::CachedValue::cons(head, tail))?;
                    self.cells(2.into())?;
                    return Ok(Control::Next);
                }
                let x = self.read(&a[1])?;
                if op == Cons
                    && let Some(key) = Memory::local_key(&a[0])
                    && let Some(tail) = self.state.memory.list_operand(&a[2])
                    && tail.can_prepend()
                {
                    // Read the head first, including any stack or store effects.
                    // Charge the tail even when the destination aliases it.
                    self.remaining = tail
                        .check(self.remaining)
                        .map_err(|_| DataError::ResourceLimit)?;
                    self.write_local(key, value::CachedValue::cons(x, tail))?;
                    self.cells(2.into())?;
                    return Ok(Control::Next);
                }
                let y = self.read(&a[2])?;
                let result = match (op, x, y) {
                    (Cons, x, Value::List(mut ys)) => {
                        ys.insert(0, x);
                        Value::List(ys)
                    }
                    (Append, Value::List(mut xs), Value::List(ys)) => {
                        xs.extend(ys);
                        Value::List(xs)
                    }
                    (_, x, y) => {
                        return Err(
                            self.type_error(if op == Cons { "cons" } else { "append" }, vec![x, y])
                        );
                    }
                };
                self.write(&a[0], result)?;
                if op == Cons {
                    self.cells(2.into())?;
                } else {
                    // APPEND re-reads its first operand from the entry state
                    // solely to obtain its length; that read's effects vanish.
                    let mut probe = Step {
                        host: self.entry_host.clone(),
                        entry_host: self.entry_host.clone(),
                        defer_program_jumps: self.defer_program_jumps,
                        hold_pushed_list: false,
                        reset_debug_on_jump: self.reset_debug_on_jump,
                        context: self.context.clone(),
                        reserved_gas: self.reserved_gas.clone(),
                        state: self.entry_state(),
                        entry: self.entry,
                        entry_gas: self.entry_gas.clone(),
                        executor: self.executor,
                        remaining: self.remaining,
                    };
                    let Value::List(v) = probe.read(&a[1])? else {
                        return Err(self.native("badarg"));
                    };
                    self.remaining = probe.remaining;
                    self.cells(BigInt::from(v.len()) * 2)?;
                }
            }
            Jump => return Ok(Control::Jump(literal(&a[0]).clone())),
            Jumpif => {
                let v = self.read(&a[0])?;
                match v {
                    Value::Boolean(true) => return Ok(Control::Jump(literal(&a[1]).clone())),
                    Value::Boolean(false) => {}
                    _ => {
                        return Err(if self.state.meter.protocol < 5 {
                            self.native("case_clause")
                        } else {
                            Fault::Abort(Reason::ValueType {
                                value: v,
                                expected: "boolean",
                            })
                        });
                    }
                }
            }
            SwitchV2 | SwitchV3 | SwitchVn => {
                let branches = if op == SwitchVn {
                    let Value::List(v) = literal(&a[1]) else {
                        return Err(self.native("badarg"));
                    };
                    Some(v)
                } else {
                    None
                };
                let v = self.entry_operand(&a[0])?;
                let Value::Variant { arities, tag, .. } = v.as_ref() else {
                    return Err(Fault::Abort(Reason::ValueType {
                        value: v.into_owned(),
                        expected: "variant",
                    }));
                };
                if arities.len() != branches.map_or(a.len() - 1, Vec::len) {
                    return Err(Fault::Abort(if op == SwitchVn {
                        Reason::BadVariantTag(*tag)
                    } else {
                        Reason::BadVariantSize(arities.len())
                    }));
                }
                let target = match branches {
                    Some(list) => list.get(*tag),
                    None => a[1..].get(*tag).map(literal),
                };
                match target {
                    Some(v) => return Ok(Control::Jump(v.clone())),
                    None if op == SwitchVn => return Err(self.native("function_clause")),
                    None if self.state.meter.protocol < 5 => return Err(self.native("case_clause")),
                    None => return Err(Fault::Abort(Reason::BadVariantTag(*tag))),
                }
            }
            Abort | Exit => {
                let v = self.read(&a[0])?;
                let Value::String(bytes) = v else {
                    return Err(Fault::Abort(Reason::ValueType {
                        value: v,
                        expected: "string",
                    }));
                };
                return Err(if op == Abort {
                    Fault::Revert(bytes)
                } else {
                    Fault::Abort(Reason::UserExit(bytes))
                });
            }
            _ if super::binary::supported(op) => self.binary(op, a)?,
            _ if super::bls::supported(op) => self.bls(op, a)?,
            _ if super::crypto::supported(op) => self.crypto(op, a)?,
            _ if super::compare::supported(op) => self.compare(op, a)?,
            _ if super::numbers::supported(op) => self.numeric(op, a)?,
            _ => return Err(Fault::Operational(Error::Unsupported(op))),
        }
        Ok(Control::Next)
    }

    fn invalid_element(
        &mut self,
        op: Opcode,
        index: Value,
        tuple: std::borrow::Cow<'_, Value>,
    ) -> Fault<S::Error> {
        if op == Opcode::Element {
            self.entry_abort(Reason::Type {
                operation: "element",
                arguments: vec![index, tuple.into_owned()],
            })
        } else {
            // Original abort/2 has no bad_arguments_to_setelement clause.
            self.native("function_clause")
        }
    }
    // Use only for instructions that read all inputs before a write.
    // Borrow locals from that immutable entry even when a later argument
    // pops the stack, reads storage, or aliases the destination.
    pub(super) fn entry_operand<'v>(
        &mut self,
        operand: &'v Operand,
    ) -> Result<std::borrow::Cow<'v, Value>, Fault<S::Error>>
    where
        'entry: 'v,
    {
        use std::borrow::Cow;
        if let Some(register) = Memory::local_key(operand) {
            let value = self
                .entry
                .memory
                .read(&register, &mut self.remaining)?
                .ok_or_else(|| Fault::Abort(Reason::Undefined(register)))?;
            Ok(Cow::Borrowed(value))
        } else if let Operand::Immediate(value) = operand {
            self.check(value)?;
            Ok(Cow::Borrowed(value))
        } else {
            self.read(operand).map(Cow::Owned)
        }
    }
    fn map_instruction(&mut self, op: Opcode, a: &[Operand]) -> Result<(), Fault<S::Error>> {
        use Opcode::*;
        let map = self.entry_operand(&a[1])?;
        let key = if matches!(op, MapLookup | MapLookupd | MapMember) {
            Some(self.entry_operand(&a[2])?)
        } else {
            None
        };
        let default = if op == MapLookupd {
            Some(self.entry_operand(&a[3])?)
        } else {
            None
        };
        let name = match op {
            MapLookup => "map_lookup",
            MapLookupd => "map_lookupd",
            MapMember => "map_member",
            MapSize => "map_size",
            _ => "map_to_list",
        };
        if !matches!(map.as_ref(), Value::Map(_) | Value::StoreMap { .. })
            && self.state.meter.protocol >= 5
        {
            return Err(self.entry_abort(Reason::BadMap {
                operation: name,
                value: map.into_owned(),
            }));
        }
        let mut cells = None;
        let result = match (op, map.as_ref()) {
            (MapLookup | MapLookupd, Value::Map(map)) => map
                .get(key.as_deref().unwrap())
                .filter(|v| **v != Value::Void)
                .cloned()
                .or_else(|| default.map(std::borrow::Cow::into_owned))
                .ok_or(Fault::Abort(Reason::MissingMapKey))?,
            (MapMember, Value::Map(map)) => {
                Value::Boolean(map.contains_key(key.as_deref().unwrap()))
            }
            (MapSize, Value::Map(map)) => Value::Integer(map.len().into()),
            (MapToList, Value::Map(_)) => {
                let Value::Map(map) = map.into_owned() else {
                    unreachable!()
                };
                cells = Some(Some(map.len()));
                self.list(map)?
            }
            (_, Value::StoreMap { id, cache }) => {
                let needs_store = match op {
                    MapLookup | MapLookupd | MapMember => {
                        matches!(cache.get(key.as_deref().unwrap()), None | Some(Value::Void))
                    }
                    _ => true,
                };
                if needs_store {
                    self.ensure_store()?;
                }
                let mut scope = self
                    .state
                    .stores
                    .vm_scope(self.state.meter.protocol, self.context.current_contract)
                    .map_err(|_| Fault::Operational(Error::ProtocolMismatch))?;
                let gas = self.state.meter.gas.clone();
                match op {
                    MapLookup | MapLookupd => {
                        let out = scope
                            .map_lookup(cache, id, key.as_deref().unwrap(), gas, self.remaining)
                            .map_err(|e| self.store_fault(e))?;
                        self.state.meter.gas = out.gas;
                        out.value
                            .or_else(|| default.map(std::borrow::Cow::into_owned))
                            .ok_or(Fault::Abort(Reason::MissingMapKey))?
                    }
                    MapMember => {
                        let out = scope
                            .map_member(cache, id, key.as_deref().unwrap(), gas, self.remaining)
                            .map_err(|e| self.store_fault(e))?;
                        self.state.meter.gas = out.gas;
                        Value::Boolean(out.value)
                    }
                    MapSize => {
                        let out = scope
                            .map_size(cache, id, gas, self.executor.order, self.remaining)
                            .map_err(|e| self.store_fault(e))?;
                        self.state.meter.gas = out.gas;
                        out.value
                    }
                    MapToList => {
                        let out = scope
                            .map_get_clean(cache, id, gas, self.executor.order, self.remaining)
                            .map_err(|e| self.store_fault(e))?;
                        self.state.meter.gas = out.gas;
                        let list = self.list(out.value)?;
                        cells = Some(if let Value::List(v) = &list {
                            Some(v.len())
                        } else {
                            None
                        });
                        list
                    }
                    _ => unreachable!(),
                }
            }
            (MapLookup | MapLookupd, _) => return Err(self.native("map_lookup1")),
            _ => return Err(self.native("case_clause")),
        };
        self.write(&a[0], result)?;
        if let Some(size) = cells {
            self.cells(BigInt::from(size.ok_or_else(|| self.native("badarg"))?) * 2)?;
        }
        Ok(())
    }
    fn list(&mut self, map: Map) -> Result<Value, Fault<S::Error>> {
        let result = self
            .executor
            .overrides
            .list(
                map,
                self.state.meter.protocol,
                self.executor.order,
                self.remaining,
            )
            .map_err(|e| match e {
                MapError::Data(DataError::ResourceLimit) => DataError::ResourceLimit.into(),
                MapError::Data(DataError::InvalidOrderProfile) | MapError::InvalidOrder => {
                    Fault::Operational(Error::Data(DataError::InvalidOrderProfile))
                }
                MapError::Data(_) => self.native("function_clause"),
                MapError::Lookup(never) => match never {},
            })?;
        self.remaining = result.remaining_limits;
        Ok(result.value.into_owned())
    }
}
fn literal(operand: &Operand) -> &Value {
    let Operand::Immediate(value) = operand else {
        unreachable!("dispatch checked literal operands")
    };
    value
}
