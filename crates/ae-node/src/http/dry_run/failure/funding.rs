use super::{Budget, Cow, Error, Limits, Style, Term, diagnostic};
use num_bigint::{BigInt, Sign};

// Captured from unmodified aec_dry_run:crash_reason/1 at fa2a6d7, OTP 26.
// This is a compatibility rendering profile, not the Rust worker's stack.
// The native depth-10 printer hides file values; basename normalization was
// independently checked against native output before recording this profile.
const FRAMES: [(&str, &str, u32, &str, u32); 8] = [
    (
        "aeserialization",
        "encode_fields",
        2,
        "aeserialization.erl",
        81,
    ),
    (
        "aeserialization",
        "encode_fields",
        2,
        "aeserialization.erl",
        79,
    ),
    ("aeserialization", "serialize", 4, "aeserialization.erl", 50),
    (
        "aec_accounts_trees",
        "enter",
        2,
        "aec_accounts_trees.erl",
        102,
    ),
    ("lists", "foldl_1", 3, "lists.erl", 1599),
    ("aec_dry_run", "add_accounts", 2, "aec_dry_run.erl", 318),
    ("aec_dry_run", "setup_dry_run", 3, "aec_dry_run.erl", 156),
    ("aec_dry_run", "dry_run_unbounded", 5, "aec_dry_run.erl", 47),
];
fn atom(value: &'static str) -> Term<'static> {
    Term::Atom(Cow::Borrowed(value))
}
fn integer(value: u32) -> Term<'static> {
    Term::Integer(Cow::Owned(value.into()))
}
fn exception(balance: &BigInt) -> Term<'_> {
    Term::Tuple(vec![
        Term::Tuple(vec![
            atom("illegal_field"),
            atom("balance"),
            atom("int"),
            Term::Integer(Cow::Borrowed(balance)),
            atom("int"),
            Term::Integer(Cow::Borrowed(balance)),
        ]),
        Term::List(
            FRAMES
                .iter()
                .map(|&(module, function, arity, file, line)| {
                    Term::Tuple(vec![
                        atom(module),
                        atom(function),
                        integer(arity),
                        Term::List(vec![
                            Term::Tuple(vec![
                                atom("file"),
                                Term::List(file.bytes().map(|b| integer(b.into())).collect()),
                            ]),
                            Term::Tuple(vec![atom("line"), integer(line)]),
                        ]),
                    ])
                })
                .collect(),
        ),
    ])
}
pub fn negative_balance(balance: &BigInt, limits: Limits) -> Result<String, Error> {
    if balance.sign() != Sign::Minus {
        return Err(Error::Number);
    }
    // Bound profile construction before allocating. The only variable-sized
    // term borrows the actual resulting balance; the formatter budgets its
    // decimal conversion before allocating it, including both occurrences.
    let nodes = 9 + FRAMES.iter().map(|f| 11 + f.3.len()).sum::<usize>();
    if limits.max_nodes < nodes || limits.max_depth < 6 {
        return Err(Error::Capacity);
    }
    let mut budget = Budget { remaining: limits };
    budget.bytes(nodes * 64)?;
    let prefix = "dry-run failed: ";
    budget.bytes(prefix.len())?;
    let (bytes, _) = diagnostic::format_with_width(
        &exception(balance),
        Style::Pretty,
        10,
        prefix.len() + 1,
        120,
        budget.remaining,
    )
    .map_err(Error::Diagnostic)?;
    Ok(format!("{prefix}{}", crate::http::text::binary(&bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn term(value: &Value) -> Term<'_> {
        if let Some(a) = value["atom"].as_str() {
            Term::Atom(Cow::Borrowed(a))
        } else if let Some(i) = value["integer"].as_str() {
            Term::Integer(Cow::Owned(i.parse().unwrap()))
        } else if let Some(t) = value["tuple"].as_array() {
            Term::Tuple(t.iter().map(term).collect())
        } else {
            Term::List(value["list"].as_array().unwrap().iter().map(term).collect())
        }
    }
    #[test]
    fn funding_exceptions_match_captured_terms_and_native_http_bodies() {
        let v: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/erlang_dry_run_funding.json"
        ))
        .unwrap();
        let v = super::super::tests::unpack(&v["root"], v["values"].as_array().unwrap());
        let rows = v["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 192);
        let mut count = 0;
        for row in rows {
            let Some(native) = row["portable_exceptions"].as_array().unwrap().first() else {
                continue;
            };
            let balance: BigInt = native["tuple"][0]["tuple"][3]["integer"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            assert_eq!(exception(&balance), term(native));
            let reason = negative_balance(&balance, Limits::default()).unwrap();
            assert_eq!(reason, row["result"]["reason"]);
            assert_eq!(
                super::super::body(&reason, 1 << 20).unwrap(),
                (400, row["result"]["body"].clone())
            );
            count += 1;
        }
        assert_eq!(count, 136);
    }
    #[test]
    fn invalid_balances_and_rendering_limits_are_local_failures() {
        for n in [0, 1] {
            assert!(matches!(
                negative_balance(&n.into(), Limits::default()),
                Err(Error::Number)
            ));
        }
        for limits in [
            Limits {
                max_bytes: 0,
                ..Default::default()
            },
            Limits {
                max_nodes: 1,
                ..Default::default()
            },
            Limits {
                max_depth: 0,
                ..Default::default()
            },
        ] {
            assert!(
                negative_balance(&(-1).into(), limits)
                    .unwrap_err()
                    .is_capacity()
            );
        }
        let large = -(BigInt::from(1) << 100_000usize);
        assert!(
            negative_balance(
                &large,
                Limits {
                    max_bytes: 32_768,
                    ..Default::default()
                }
            )
            .unwrap_err()
            .is_capacity()
        );
    }
}
