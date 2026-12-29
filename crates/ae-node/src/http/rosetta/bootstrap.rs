// aehttp_dispatch_rosetta:convert_bootstrap_accounts/2, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice in THIRD_PARTY_NOTICES.
use ae_codec::jsx;
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Read},
    path::Path,
};

const MAX_BYTES: usize = 64 << 20;

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid Rosetta bootstrap accounts",
    )
}

fn render(input: &[u8]) -> io::Result<String> {
    let accounts = jsx::decode_pairs(
        input,
        jsx::Limits {
            bytes: MAX_BYTES,
            values: 65536,
            string_bytes: MAX_BYTES,
            depth: 1,
            ..Default::default()
        },
    )
    .map_err(|_| invalid())?;
    let mut output = Vec::with_capacity(accounts.len());
    for (address, amount) in accounts {
        let Value::Number(amount) = amount else {
            return Err(invalid());
        };
        // Erlang compares numerically with zero before integer_to_binary/1.
        // Never round an integer balance through a float.
        let value = amount.as_str();
        if value == "0" {
            continue;
        }
        if value.contains(['.', 'e', 'E']) {
            if amount.as_f64() == Some(0.0) {
                continue;
            }
            return Err(invalid());
        }
        output.push(json!({
            "account_identifier": {"address": address},
            "currency": {"decimals": 18, "symbol": "AE"},
            "value": value
        }));
    }
    Ok(super::super::response::escape_separators(
        serde_json::to_string_pretty(&output)?,
    ))
}

// Complete conversion before opening the destination. Input and output
// may refer to the same file, as in the original exported function.
pub fn convert_bootstrap_accounts(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
) -> io::Result<()> {
    let mut bytes = Vec::new();
    fs::File::open(input)?
        .take(MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    fs::write(output, render(&bytes)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootstrap_preserves_each_nonzero_allocation_in_source_order() {
        let input = br#"{"z":3,"a":0,"z":-5,"a":123456789012345678901234567890,"b":-0.0}"#;
        let output = render(input).unwrap();
        let value: Value = serde_json::from_str(&output).unwrap();
        let accounts = value.as_array().unwrap();
        assert_eq!(accounts.len(), 3);
        for (row, (address, amount)) in accounts.iter().zip([
            ("z", "3"),
            ("z", "-5"),
            ("a", "123456789012345678901234567890"),
        ]) {
            assert_eq!(
                row,
                &json!({"account_identifier":{"address":address},"currency":{"decimals":18,"symbol":"AE"},"value":amount})
            );
        }
        assert_eq!(render(b"[]").unwrap(), "[]");
        assert_eq!(render(br#"{"x":0}"#).unwrap(), "[]");
        assert!(
            render(br#"{"\u2028\u2029":1}"#)
                .unwrap()
                .contains(r"\u2028\u2029")
        );
        for invalid in [
            b"{}".as_slice(),
            b"null",
            br#"{"x":"1"}"#,
            br#"{"x":1.5}"#,
            br#"{"x":0} []"#,
        ] {
            assert_eq!(
                render(invalid).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
    }

    #[test]
    fn mainnet_genesis_matches_original_rosetta_file_byte_for_byte() {
        let output = render(include_bytes!(
            "../../../../ae-state/data/mainnet_accounts.json"
        ))
        .unwrap();
        let accounts: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(accounts.as_array().unwrap().len(), 714);
        assert_eq!(
            hex::encode(ae_crypto::sha256(output.as_bytes()).0),
            "2f9bb4a427caf2f9a1c975dd0a74fdb7c5f56f36b5d917542bec3bc4b83f036b"
        );
    }

    #[cfg(unix)]
    #[test]
    fn file_conversion_reads_before_writing_and_preserves_output_on_invalid_input() {
        let dir = crate::test_socket::Directory::new();
        let input = dir.path().with_file_name("accounts.json");
        let output = dir.path().with_file_name("bootstrap.json");
        fs::write(&output, "previous").unwrap();
        fs::write(&input, br#"{"a":1,"b":null}"#).unwrap();
        assert!(crate::http::convert_bootstrap_accounts(&input, &output).is_err());
        assert_eq!(fs::read(&output).unwrap(), b"previous");
        fs::write(&input, br#"{"a":1}"#).unwrap();
        crate::http::convert_bootstrap_accounts(&input, &input).unwrap();
        assert_eq!(
            fs::read_to_string(&input).unwrap(),
            render(br#"{"a":1}"#).unwrap()
        );
    }
}
