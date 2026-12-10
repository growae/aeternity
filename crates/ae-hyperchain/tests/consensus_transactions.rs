use ae_codec::api::SafeDecodeError;
use ae_hyperchain::{
    consensus_contract::{Contract, Contracts, transaction::*},
    eoe::finalization,
};
use ae_state::{Trees, accounts::Account, contracts};
use ae_trie::NodeReader;
use ae_tx::{CanonicalTransaction, Transaction};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use serde_json::{Value as Json, json};
use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

fn fixture() -> Json {
    serde_json::from_str(include_str!(
        "fixtures/erlang_hc_consensus_transactions.json"
    ))
    .unwrap()
}
fn bytes(value: &Json) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn key(n: u8) -> [u8; 32] {
    let mut result = [0; 32];
    result[31] = n;
    result
}
fn uint(value: &Json) -> Unsigned {
    Unsigned::from_decimal(value.as_str().unwrap()).unwrap()
}
fn trees(row: &Json) -> Trees {
    let mut trees = Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    if !matches!(row["state"].as_str().unwrap(), "no_account" | "neither") {
        let account = Account::deserialize(
            AccountPublicKey(bytes(&row["owner"]).try_into().unwrap()),
            &bytes(&row["account"]),
        )
        .unwrap();
        trees.accounts.enter(&account).unwrap();
    }
    if !matches!(row["state"].as_str().unwrap(), "no_contract" | "neither") {
        let contract = contracts::Contract::deserialize(
            bytes(&row["contract_key"]).try_into().unwrap(),
            &bytes(&row["contract"]),
        )
        .unwrap();
        trees
            .contracts
            .insert(&contract, &Default::default())
            .unwrap();
    }
    trees
}
fn request<'a>(row: &Json, calldata: Calldata<'a>, offset: &'a Unsigned) -> Request<'a> {
    let configured = Contracts {
        owner: AccountPublicKey(key(9)), // The caller need not be the configured owner.
        election: key(101),
        staking: key(102),
        rewards: key(103),
    };
    let role = match row["role"].as_str().unwrap() {
        "election" => Contract::Election,
        "staking" => Contract::Staking,
        "rewards" => Contract::Rewards,
        _ => unreachable!(),
    };
    Request {
        owner: AccountPublicKey(bytes(&row["owner"]).try_into().unwrap()),
        contract: configured.public_key(role),
        calldata,
        amount: uint(&row["amount"]),
        nonce_offset: offset,
    }
}
fn encoded(value: &str) -> Calldata<'_> {
    Calldata::Encoded {
        value,
        maximum_bytes: value.len(),
    }
}
fn outcome(result: Result<Transaction, Error>) -> Json {
    let reason = match result {
        Ok(tx) => return json!({"kind":"transaction", "bytes":hex::encode(tx.encode())}),
        Err(Error::MissingContract(key) | Error::MissingAccount(AccountPublicKey(key))) => {
            json!([
                "tuple",
                [["atom", "not_present"], ["binary", hex::encode(key)]]
            ])
        }
        Err(Error::Calldata(error)) => {
            let name = match error {
                SafeDecodeError::InvalidEncoding => "invalid_encoding",
                SafeDecodeError::InvalidPrefix => "invalid_prefix",
            };
            json!([
                "tuple",
                [
                    ["atom", "badmatch"],
                    ["tuple", [["atom", "error"], ["atom", name]]]
                ]
            ])
        }
        Err(error) => panic!("unexpected constructor failure: {error:?}"),
    };
    json!({"kind":"exception", "class":"error", "reason":reason})
}
#[test]
fn original_constructors_match_unsigned_bytes_amounts_abis_nonces_and_lookup_errors() {
    let native = fixture();
    let rows = native["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 78);
    let mut zero_election = 0;
    for row in rows {
        let trees = trees(row);
        let before = trees.roots();
        let input = String::from_utf8(bytes(&row["encoded_hex"])).unwrap();
        let offset = uint(&row["offset"]);
        let actual = outcome(create(&trees, request(row, encoded(&input), &offset)));
        assert_eq!(actual, row["result"], "{row}");
        if row["role"] == "election" {
            assert_eq!(actual, row["chain_result"]);
        }
        if actual["kind"] == "transaction" {
            let decoded = request(row, Calldata::Decoded(bytes(&row["calldata"])), &offset);
            assert_eq!(outcome(create(&trees, decoded)), actual);
            if row["role"] == "election" && row["amount"] == "0" {
                let tx = finalization::transaction(
                    &trees,
                    AccountPublicKey(key(1)),
                    key(101),
                    bytes(&row["calldata"]),
                    &offset,
                );
                assert_eq!(outcome(tx), actual);
                zero_election += 1;
            }
        }
        assert_eq!(trees.roots(), before);
    }
    assert_eq!(zero_election, 8);
}
#[test]
fn encoded_budget_retry_and_selected_nonce_preserve_unfunded_input_states() {
    let native = fixture();
    let row = native["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "ordinary" && r["vm"] == 8 && r["role"] == "election")
        .unwrap();
    let trees = trees(row);
    let before = trees.roots();
    let input = String::from_utf8(bytes(&row["encoded_hex"])).unwrap();
    let offset = uint(&row["offset"]);
    let limited = Calldata::Encoded {
        value: &input,
        maximum_bytes: input.len() - 1,
    };
    assert!(matches!(
        create(&trees, request(row, limited, &offset)),
        Err(Error::ResourceLimit)
    ));
    assert_eq!(
        outcome(create(&trees, request(row, encoded(&input), &offset))),
        row["result"]
    );
    let mut next = trees.clone();
    let mut account = next
        .accounts
        .lookup(AccountPublicKey(key(1)))
        .unwrap()
        .unwrap();
    assert_eq!(account.balance(), &0.into());
    account.set_nonce(uint(&row["nonce"]).add(&1.into()));
    next.accounts.enter(&account).unwrap();
    let next_roots = next.roots();
    assert_ne!(
        outcome(create(&next, request(row, encoded(&input), &offset))),
        row["result"]
    );
    assert_eq!(
        outcome(create(&trees, request(row, encoded(&input), &offset))),
        row["result"]
    );
    assert_eq!(trees.roots(), before);
    assert_eq!(next.roots(), next_roots);
}
#[derive(Clone)]
struct Reads {
    nodes: BTreeMap<Hash256, Vec<u8>>,
    calls: Rc<RefCell<Vec<Hash256>>>,
    fail_after: Option<usize>,
}
impl NodeReader for Reads {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        let mut calls = self.calls.borrow_mut();
        let fail = self.fail_after == Some(calls.len());
        calls.push(*hash);
        if fail {
            return Err(ae_trie::Error::Backend("test read failure".into()));
        }
        Ok(self.nodes.get(hash).cloned())
    }
}
#[test]
fn contract_and_account_reads_precede_decoding_and_backend_failures_remain_retryable() {
    let native = fixture();
    let row = native["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "ordinary" && r["vm"] == 8 && r["role"] == "election")
        .unwrap();
    let original = trees(row);
    let roots = original.roots();
    let nodes: BTreeMap<_, _> = original
        .accounts
        .tree()
        .store()
        .nodes()
        .iter()
        .chain(original.contracts.tree().store().nodes())
        .map(|(k, v)| (*k, v.clone()))
        .collect();
    let input = String::from_utf8(bytes(&row["encoded_hex"])).unwrap();
    let offset = uint(&row["offset"]);
    let reads = Reads {
        nodes,
        calls: Default::default(),
        fail_after: None,
    };
    let clean = Trees::from_roots_lazy(&roots, None, None, reads.clone());
    assert_eq!(
        outcome(create(&clean, request(row, encoded(&input), &offset))),
        row["result"]
    );
    let calls = reads.calls.borrow().clone();
    assert_eq!(calls.first(), roots.contracts.as_ref());
    assert_eq!(calls.last(), roots.accounts.as_ref());
    assert!(calls.len() >= 3); // Contract record, store, account.
    for prefix in 0..calls.len() {
        reads.calls.borrow_mut().clear();
        let failing = Trees::from_roots_lazy(
            &roots,
            None,
            None,
            Reads {
                fail_after: Some(prefix),
                ..reads.clone()
            },
        );
        let result = create(
            &failing,
            request(
                row,
                Calldata::Encoded {
                    value: "unencoded",
                    maximum_bytes: 0,
                },
                &offset,
            ),
        );
        assert!(
            matches!(result, Err(Error::Contract(_) | Error::Account(_))),
            "{prefix}: {result:?}"
        );
        assert_eq!(*reads.calls.borrow(), calls[..=prefix]);
        assert_eq!(failing.roots(), roots);
        reads.calls.borrow_mut().clear();
        assert_eq!(
            outcome(create(&clean, request(row, encoded(&input), &offset))),
            row["result"]
        );
        assert_eq!(*reads.calls.borrow(), calls);
    }
}
