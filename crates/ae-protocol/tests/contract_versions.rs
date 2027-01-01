use ae_protocol::{
    Protocol,
    contracts::{SerializationError, Version, serialization_available},
    oracles::abi_available,
};
use ae_types::Unsigned;

const VMS: [u16; 11] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, u16::MAX];
const ABIS: [u16; 6] = [0, 1, 2, 3, 4, u16::MAX];

// Each row is an inclusive range with the same result from aect_contracts.
// Consume groups in order and require an unbroken sweep of the varying field.
fn sweep(
    rows: &mut std::str::Lines<'_>,
    kind: &str,
    first: u16,
    second: u16,
    evaluate: impl Fn(u16) -> u8,
) {
    let mut next = 0;
    loop {
        let row = rows.next().unwrap();
        let mut fields = row.split('\t');
        assert_eq!(fields.next(), Some(kind), "{row}");
        let mut numbers = fields.map(|field| field.parse::<u16>().unwrap());
        assert_eq!(numbers.next(), Some(first), "{row}");
        assert_eq!(numbers.next(), Some(second), "{row}");
        let start = numbers.next().unwrap();
        let end = numbers.next().unwrap();
        let expected = u8::try_from(numbers.next().unwrap()).unwrap();
        assert!(numbers.next().is_none());
        assert_eq!(start, next, "{row}");
        assert!(start <= end);
        for value in start..=end {
            assert_eq!(evaluate(value), expected, "{row} at {value}");
        }
        let Some(after) = end.checked_add(1) else {
            break;
        };
        next = after;
    }
}

#[test]
fn contract_and_oracle_version_ranges_match_erlang() {
    let mut rows = include_str!("fixtures/erlang_contract_versions.tsv").lines();
    for tag in 1..=8u16 {
        let protocol = Protocol::try_from(u32::from(tag)).unwrap();
        let gates = |vm, abi| {
            let version = Version { vm, abi };
            u8::from(version.can_create(protocol)) | (u8::from(version.can_call(protocol)) << 1)
        };
        for abi in ABIS {
            sweep(&mut rows, "vm", tag, abi, |vm| gates(vm, abi));
        }
        for vm in VMS {
            sweep(&mut rows, "abi", tag, vm, |abi| gates(vm, abi));
        }
        sweep(&mut rows, "oracle", tag, 0, |abi| {
            u8::from(abi_available(&u64::from(abi).into(), protocol))
        });
        for abi in ABIS {
            let interface = Unsigned::from(u64::from(abi));
            sweep(&mut rows, "serial", tag, abi, |version| {
                // Distinguish a protocol refusal from a missing function clause
                // in the ABI dispatcher or the Sophia version check.
                match serialization_available(&interface, &u64::from(version).into(), protocol) {
                    Ok(allowed) => u8::from(allowed),
                    Err(SerializationError::UnsupportedAbi) => 2,
                    Err(SerializationError::UnsupportedVersion) => 3,
                }
            });
        }
    }

    // Native is_legal_call/2 takes the caller first. Compare both matching
    // and unequal interfaces, including wraparound at the last ABI.
    for from in VMS {
        for to in VMS {
            sweep(&mut rows, "caller", from, to, |abi| {
                let caller = Version { vm: from, abi };
                let same = Version { vm: to, abi };
                let other = Version {
                    vm: to,
                    abi: abi.wrapping_add(1),
                };
                u8::from(same.can_call_from(caller)) | (u8::from(other.can_call_from(caller)) << 1)
            });
        }
    }
    assert!(rows.next().is_none());
}
