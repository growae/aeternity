use super::*;
use serde_json::{Value as Json, json};

fn key_hash(height: u64) -> Hash256 {
    let mut key = [0; 32];
    key[24..].copy_from_slice(&height.to_be_bytes());
    Hash256(key)
}
fn height(hash: Hash256) -> u64 {
    assert_eq!(&hash.0[..24], &[0; 24]);
    u64::from_be_bytes(hash.0[24..].try_into().unwrap())
}
fn unsigned(value: &str) -> Unsigned {
    Unsigned::from_field_bytes(
        &num_bigint::BigUint::parse_bytes(value.as_bytes(), 10)
            .unwrap()
            .to_bytes_be(),
    )
    .unwrap()
}
fn integer(value: impl ToString) -> Json {
    json!({"integer":value.to_string()})
}
fn binary(value: &[u8]) -> Json {
    json!({"binary":hex::encode(value)})
}
struct NativeInputs<'a> {
    input: &'a Json,
    trace: Vec<Json>,
    coinbase_consulted: bool,
}
impl NativeInputs<'_> {
    fn record(&mut self, operation: &str, arguments: Vec<Json>) {
        self.trace
            .push(json!({"operation":operation,"arguments":{"list":arguments}}));
    }
    fn backend(reason: &str) -> Error {
        Error::Backend(repo::Error::Backend(reason.into()))
    }
}
impl Source for NativeInputs<'_> {
    type State = Hash256;
    fn check(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn fortuna_height(&mut self) -> Result<Option<u64>, Error> {
        self.record("protocols", vec![]);
        Ok(self.input["fortuna"].as_u64())
    }
    fn reward_delay(&mut self) -> Result<u64, Error> {
        self.record(
            "delay_selection",
            vec![
                json!({"list":[binary(b"mining"),binary(b"beneficiary_reward_delay")]}),
                json!({"atom":"aecore"}),
                json!({"atom":"beneficiary_reward_delay"}),
                integer(180),
            ],
        );
        if self.input["delay_exception"].is_string() {
            return Err(Self::backend("captured_delay_failure"));
        }
        Ok(self.input["delay"].as_u64().unwrap_or(180))
    }
    fn selected_previous(&mut self, at: i128) -> Result<Option<Hash256>, Error> {
        self.record("selected_header", vec![integer(at)]);
        if self.input["selected_next"] == "missing"
            && at == i128::from(self.input["height"].as_u64().unwrap()) + 1
        {
            return Ok(None);
        }
        if self.input.get("selected_height_h").is_some()
            && Some(at as u64) == self.input["height"].as_u64()
        {
            return Ok(Some(key_hash(99)));
        }
        if let Some(key) = self.input["selected_next"]
            .get(at.to_string())
            .and_then(Json::as_str)
        {
            return Ok(Some(key_hash(
                key.strip_prefix("key").unwrap().parse().unwrap(),
            )));
        }
        Ok((1..=6).contains(&at).then(|| key_hash(at as u64 - 1)))
    }
    fn state(&mut self, hash: Hash256) -> Result<Option<Hash256>, Error> {
        self.record("state", vec![binary(&hash.0)]);
        if self.input.get("state_exception").is_some() {
            return Err(Self::backend("captured_state_failure"));
        }
        Ok((self.input["state"] != "missing").then_some(hash))
    }
    fn account(&mut self, state: Hash256, key: &[u8]) -> Result<Option<Unsigned>, Error> {
        let main = api::decode(MAINNET_ACCOUNT).unwrap().1;
        if height(state) == 99 {
            return Ok((key == main).then(|| 999.into()));
        }
        let name = if key == main {
            "mainnet"
        } else if key == api::decode(TESTNET_ACCOUNT).unwrap().1 {
            "testnet"
        } else {
            return Ok(None);
        };
        Ok(self.input["accounts"][name].as_str().map(unsigned))
    }
    fn fees(&mut self, hash: Hash256) -> Result<Option<Unsigned>, Error> {
        self.record("fees", vec![binary(&hash.0)]);
        if self.input.get("fees_exception").is_some() {
            return Err(Self::backend("captured_fees_failure"));
        }
        if self.input["fees"] == "missing" {
            return Ok(None);
        }
        Ok(Some(self.input["fees"].as_array().map_or_else(
            || 20.into(),
            |fees| unsigned(fees[height(hash) as usize - 1].as_str().unwrap()),
        )))
    }
    fn coinbase(&mut self, at: u64) -> Result<Unsigned, Error> {
        let first = !self.coinbase_consulted;
        self.coinbase_consulted = true;
        if self.input["consensus"] == "pos" {
            if first {
                self.record("fixed_coinbase_selection", vec![json!({"list":[binary(b"chain"),binary(b"consensus"),binary(b"0"),binary(b"config"),binary(b"fixed_coinbase") ]})]);
            }
            Ok(unsigned(
                self.input["fixed_coinbase"].as_str().unwrap_or("0"),
            ))
        } else {
            Ok(ae_protocol::coinbase::mining_reward(&at.into()))
        }
    }
    fn fraud(&mut self, hash: Hash256) -> Result<Option<bool>, Error> {
        self.record("fraud", vec![binary(&hash.0)]);
        let key = if height(hash) == 0 {
            "previous_fraud"
        } else {
            "current_fraud"
        };
        let value = self.input.get(key).or_else(|| self.input.get("fraud"));
        Ok(match value {
            None => Some(false),
            Some(value) => value.as_bool(),
        })
    }
    fn previous_key(&mut self, hash: Hash256) -> Result<Option<Hash256>, Error> {
        self.record("previous_header", vec![binary(&hash.0)]);
        Ok((self.input["previous_header"] != "missing")
            .then(|| key_hash(height(hash).saturating_sub(1))))
    }
}
fn observed(row: &Json) -> Result<Reply, Error> {
    let outcome = &row["outcome"];
    if outcome["kind"] == "returned" {
        return Ok(if let Some(amount) = outcome["value"]["integer"].as_str() {
            Reply::Amount(unsigned(amount))
        } else {
            Reply::Matches(match outcome["value"]["atom"].as_str().unwrap() {
                "true" => true,
                "false" => false,
                _ => panic!("nonboolean result"),
            })
        });
    }
    let trace = row["trace"].as_array().unwrap();
    let last = trace.last().unwrap();
    let reason = &outcome["reason"];
    let operation = last["operation"].as_str().unwrap();
    let key = || {
        Hash256(
            hex::decode(last["arguments"]["list"][0]["binary"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        )
    };
    let error = if reason == &json!({"atom":"function_clause"}) {
        assert_eq!(operation, "delay_selection");
        Error::InvalidRange
    } else if reason["tuple"][0]["atom"] == "not_present" {
        Error::AccountNotFound
    } else if reason["atom"] == "missing_prefix"
        || (operation == "state" && reason["tuple"][1].get("binary").is_some())
    {
        Error::InvalidIdentifier
    } else if let Some(reason) = reason["atom"].as_str() {
        assert!(matches!(
            reason,
            "captured_state_failure" | "captured_fees_failure"
        ));
        NativeInputs::backend(reason)
    } else {
        assert_eq!(reason["tuple"][0]["atom"], "badmatch");
        match operation {
            "protocols" => Error::MissingFortuna,
            "selected_header" => Error::MissingSelected(
                last["arguments"]["list"][0]["integer"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap(),
            ),
            "state" => Error::MissingState(key()),
            "fees" => Error::MissingFees(key()),
            "previous_header" => Error::MissingHeader(key()),
            "fraud" => Error::Fraud {
                key: key(),
                value: if reason["tuple"][1] == json!({"atom":"none"}) {
                    None
                } else {
                    assert_eq!(reason["tuple"][1]["tuple"][1]["atom"], "true");
                    Some(true)
                },
            },
            other => panic!("unmapped original failure {other}: {reason}"),
        }
    };
    assert_eq!(
        outcome["class"],
        if reason["atom"] == "captured_fees_failure" {
            "exit"
        } else {
            "error"
        }
    );
    Err(error)
}

#[test]
fn native_diagnostic_results_and_ordered_query_boundaries_match() {
    let fixture: Json = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/split_check_native.json"
    )))
    .unwrap();
    let rows = fixture["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 51);
    let mut count = 0;
    for row in rows
        .iter()
        .filter(|r| r["operation"] != "beneficiary_reward_delay")
    {
        let operation = match row["operation"].as_str().unwrap() {
            "balance" => Operation::Balance(
                String::from_utf8(hex::decode(row["account_hex"].as_str().unwrap()).unwrap())
                    .unwrap(),
            ),
            "balance_mainnet" => Operation::BalanceMainnet,
            "balance_testnet" => Operation::BalanceTestnet,
            "run_for_mainnet" => Operation::RunMainnet,
            "run_for_testnet" => Operation::RunTestnet,
            "rewards" => Operation::Rewards,
            _ => panic!("unmapped diagnostic"),
        };
        let mut source = NativeInputs {
            input: &row["inputs"],
            trace: vec![],
            coinbase_consulted: false,
        };
        let result = evaluate(
            &mut source,
            &Request {
                height: row["inputs"]["height"].as_i64().unwrap().into(),
                operation,
            },
            Limits::default(),
        );
        assert_eq!(result, observed(row), "{}", row["id"]);
        assert_eq!(json!(source.trace), row["trace"], "{}", row["id"]);
        let family = if !source.coinbase_consulted {
            "not_consulted"
        } else if row["inputs"]["consensus"] == "pos" {
            "pos"
        } else {
            "pow"
        };
        assert_eq!(
            json!({"atom":family}),
            row["observed_consensus_type"],
            "{}",
            row["id"]
        );
        count += 1;
    }
    assert_eq!(count, 42);
}
