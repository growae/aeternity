use ae_vm_aevm::{
    execution::{Limits, State},
    gas::FloatProfile,
    maps::{Maps, Store},
    opcode::Version,
    primops::{self, MapHost},
    runtime::Fault,
    runtime_heap::{self, Error, Heap, MapSerialization, Type},
    word::Word,
};
use std::{convert::Infallible, sync::Arc};

fn words(values: &[u64]) -> Vec<u8> {
    values.iter().flat_map(|&n| Word::from(n).0).collect()
}

#[test]
fn typerep_unknown_constructors_match_variant_errors_in_all_conversions() {
    let ty = Arc::new(Type::TypeRep);
    let limits = Limits::default();
    let mut cases = vec![
        words(&[32, 7]),
        words(&[32, 255]),
        words(&[32, 256]),
        words(&[32, 2, 96, 7]),
        words(&[32, 2, 96, 256]),
        words(&[32, 6, 128, 160, 0, 7]),
    ];
    let mut wide = words(&[32]);
    wide.extend([255; 32]);
    cases.push(wide);
    for input in cases {
        assert_eq!(
            runtime_heap::binary_to_binary(&ty, &input, limits),
            Err(Error::FunctionClause)
        );
        assert_eq!(
            runtime_heap::binary_to_heap(&ty, &input, 0u8.into(), 64u8.into(), limits),
            Err(Error::FunctionClause)
        );
        let heap = Heap {
            pointer: 32u8.into(),
            offset: 32u8.into(),
            memory: input[32..].to_vec(),
            maps: Maps::default(),
        };
        assert_eq!(
            runtime_heap::heap_to_heap(&ty, &heap, 64u8.into(), None, limits),
            Err(Error::FunctionClause)
        );
        for profile in [MapSerialization::Legacy, MapSerialization::Corrected] {
            assert_eq!(
                runtime_heap::heap_to_binary(&ty, &heap, &Store::new(), profile, None, limits),
                Err(Error::FunctionClause)
            );
        }
    }
}

#[test]
fn typerep_valid_constructors_and_pointer_errors_are_preserved() {
    let ty = Arc::new(Type::TypeRep);
    let convert = |input: &[u8]| runtime_heap::binary_to_binary(&ty, input, Limits::default());
    for input in [
        words(&[32, 0]),
        words(&[32, 1]),
        words(&[32, 2, 96, 0]),
        words(&[32, 5]),
        words(&[32, 6, 128, 160, 0, 1]),
    ] {
        assert_eq!(convert(&input), Ok(input));
    }
    for tag in [3, 4] {
        let mut input = words(&[32, tag]);
        input.extend([255; 32]);
        assert_eq!(convert(&input), Ok(input));
    }
    assert_eq!(
        convert(&words(&[32, 2, 0])),
        Err(Error::AddressBeforeOffset)
    );
    assert_eq!(
        convert(&words(&[32, 2, 32])),
        Err(Error::CircularReferences)
    );
    assert_eq!(convert(&words(&[32])), Err(Error::InvalidValue));
    assert_eq!(convert(&[]), Err(Error::NativeFunctionClause));
}

struct LocalMap;
impl MapHost for LocalMap {
    type Error = Infallible;
    fn get_store(&self) -> Result<Store, Fault<Self::Error>> {
        panic!("put into a local map must not read the backing store")
    }
}

#[test]
fn map_put_reports_typerep_constructor_failure_before_inserting() {
    let limits = Limits::default();
    let input = words(&[32, 302, 0, 11, 32]);
    for version in [
        Version::Sophia1,
        Version::Sophia2,
        Version::Sophia3,
        Version::Sophia4,
    ] {
        let mut state = State::new(
            version,
            Vec::new(),
            100_000u32.into(),
            FloatProfile::Otp26Word64,
        );
        let (id, maps) = state
            .maps
            .empty(Arc::new(Type::Word), Arc::new(Type::TypeRep), limits)
            .unwrap();
        assert_eq!(id, 0u8.into());
        state.maps = maps;
        for tag in [7, 255] {
            state.memory.store(&32u8.into(), Word::from(tag));
            let before = state.clone();
            assert_eq!(
                primops::call_map(&state, &input, &LocalMap, limits),
                Ok(primops::Outcome::Error(primops::Error::Heap(
                    Error::FunctionClause
                ))),
                "{version:?}, tag {tag}"
            );
            assert_eq!(state, before);
        }

        state.memory.store(&32u8.into(), Word::from(1));
        let primops::Outcome::Complete {
            data,
            gas_spent,
            state,
        } = primops::call_map(&state, &input, &LocalMap, limits).unwrap()
        else {
            panic!("expected a successful put for {version:?}");
        };
        assert_eq!(data, words(&[1]));
        assert_eq!(gas_spent, 6u8.into());
        let stored = state
            .maps
            .get(&1u8.into(), &words(&[11]), &state.map_store, limits)
            .unwrap()
            .unwrap();
        assert_eq!(stored.as_ref(), words(&[32, 1]).as_slice());
    }
}
