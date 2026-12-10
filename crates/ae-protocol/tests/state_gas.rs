use ae_protocol::{gas, oracles};
use ae_types::{TypeError, Unsigned};

#[test]
fn fractional_state_gas_matches_original_erlang_for_small_and_wide_integers() {
    let mut rows = 0;
    let mut invalid = 0;
    let mut wide = 0;
    let mut oracle = 0;
    for row in include_str!("fixtures/erlang_state_gas.tsv").lines() {
        let values: Vec<_> = row.split('\t').collect();
        assert_eq!(values.len(), 4);
        let part = Unsigned::from_decimal(values[0]).unwrap();
        let whole = Unsigned::from_decimal(values[1]).unwrap();
        let blocks = Unsigned::from_decimal(values[2]).unwrap();
        let actual = gas::state_gas(&part, &whole, &blocks);
        if values[3] == "function_clause" {
            assert_eq!(whole, 0.into());
            assert_eq!(actual, Err(TypeError::DivisionByZero));
            invalid += 1;
        } else {
            let expected = Unsigned::from_decimal(values[3]).unwrap();
            assert_eq!(actual.unwrap(), expected, "{row}");
            if part == oracles::STATE_GAS_PART.into() && whole == oracles::STATE_GAS_WHOLE.into() {
                assert_eq!(oracles::state_gas(&blocks), expected);
                oracle += 1;
            }
        }
        wide += usize::from(part.to_u64().is_err() || whole.to_u64().is_err());
        rows += 1;
    }
    assert_eq!(rows, 716);
    assert_eq!(invalid, 50);
    assert!(wide > 200 && oracle >= 7);
}
