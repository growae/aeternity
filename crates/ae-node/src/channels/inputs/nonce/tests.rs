use super::*;
use serde_json::{Value, json};
use std::collections::VecDeque;

struct Script<'a> {
    accounts: VecDeque<&'a str>,
    pool: &'a str,
    events: Vec<&'static str>,
}
fn wide(first: u8) -> Unsigned {
    Unsigned::from_field_bytes(&[vec![first], vec![0; 15]].concat()).unwrap()
}
impl Source for Script<'_> {
    async fn account(&mut self) -> Result<Account, Error> {
        self.events.push("account");
        tokio::task::yield_now().await;
        let mut account = Account::new(AccountPublicKey([1; 32]), 1000.into());
        match self
            .accounts
            .pop_front()
            .expect("at most two account reads")
        {
            "missing" => {
                return Err(Error::Read(preparation::Error::Account(
                    ae_chain::account::Error::AccountNotFound,
                )));
            }
            "ga" => account
                .attach_authorization(
                    ae_types::Id::new(ae_types::IdTag::Contract, [7; 32]),
                    [8; 32],
                )
                .unwrap(),
            "zero" => (),
            "seven" => account.set_nonce(7.into()),
            "wide" => account.set_nonce(wide(1)),
            other => panic!("{other}"),
        }
        Ok(account)
    }
    async fn pool(&mut self, state: Unsigned) -> Result<Unsigned, Error> {
        self.events.push("pool");
        // The existing node worker accepts the selected state nonce and applies
        // max(pool, state)+1. Script that boundary here; live adapters remain
        // covered by the real funding/on-chain integration tests.
        let pool = match self.pool {
            "undefined" | "zero" => 0.into(),
            "nine" => 9.into(),
            "wide" => wide(2),
            "error" => return Err(Error::Pool(worker::Error::RequestTooLarge)),
            other => panic!("{other}"),
        };
        Ok(state.max(pool).add(&1.into()))
    }
}
#[tokio::test]
async fn original_nonce_helper_rereads_accounts_and_preserves_transition_failures() {
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_nonce_reads.json"
    ))
    .unwrap();
    assert_eq!(cases.len(), 125);
    for row in cases {
        let mut source = Script {
            accounts: [
                row["first"].as_str().unwrap(),
                row["second"].as_str().unwrap(),
            ]
            .into(),
            pool: row["pool"].as_str().unwrap(),
            events: vec![],
        };
        let result = match select(&mut source).await {
            Ok(funding::NextNonce::Generalized) => json!({"ok":true,"nonce":"0"}),
            Ok(funding::NextNonce::Basic(n)) => {
                json!({"ok":true,"nonce":num_bigint::BigUint::from_bytes_be(n.as_bytes()).to_string()})
            }
            Err(e) => {
                let reason = match e {
                    Error::Read(preparation::Error::Account(
                        ae_chain::account::Error::AccountNotFound,
                    )) => json!(["badmatch", "none"]),
                    Error::NonceAccountNotFound => {
                        json!(["badmatch", ["error", "account_not_found"]])
                    }
                    Error::Pool(_) => json!(["case_clause", ["error", "unavailable"]]),
                    e => panic!("{e:?}"),
                };
                json!({"ok":false,"class":"error","reason":reason})
            }
        };
        assert_eq!(result, row["result"], "{row}");
        assert_eq!(json!(source.events), row["events"], "{row}");
    }
}
