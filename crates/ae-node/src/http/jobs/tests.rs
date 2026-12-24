use super::*;
use crate::configuration::{
    Configuration,
    resolution::{Context, Directories},
};
use crate::http::{Target, response};
use serde_json::json;

fn context() -> Context {
    Context::new(Directories {
        home: "/release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap()
}

#[test]
fn http_read_policy_uses_its_own_defaults_effective_environment_and_zero_rules() {
    let context = context();
    let empty = Configuration::empty();
    let default = resolve(&empty.resolve(&context).unwrap()).unwrap();
    assert_eq!(
        default,
        Policy {
            counter: Some(5.into()),
            rate: None,
            max_size: Some(100.into()),
            max_time_ms: None,
        }
    );
    let configuration = Configuration::from_value(json!({"regulators":{"http_read":{
        "counter":2,"rate":3,"max_size":4,"max_time":5
    }}}))
    .unwrap();
    let effective = configuration
        .with_environment(
            &[
                ("AE__REGULATORS__HTTP_READ__COUNTER".into(), "1".into()),
                ("AE__REGULATORS__HTTP_READ__MAX_TIME".into(), "7".into()),
            ]
            .into(),
        )
        .unwrap();
    assert_eq!(
        resolve(&effective.resolve(&context).unwrap()).unwrap(),
        Policy {
            counter: Some(1.into()),
            rate: Some(3.into()),
            max_size: Some(4.into()),
            max_time_ms: Some(7.into()),
        }
    );
    assert_eq!(
        configuration.get(&["regulators", "http_read", "counter"]),
        Some(&json!(2))
    );
    let zero = Configuration::from_value(json!({"regulators":{"http_read":{
        "counter":0,"rate":0,"max_size":0,"max_time":0
    }}}))
    .unwrap();
    assert_eq!(
        resolve(&zero.resolve(&context).unwrap()).unwrap(),
        Policy {
            counter: None,
            rate: Some(10.into()),
            max_size: None,
            max_time_ms: None,
        }
    );
    // The existing frontend still resolves its distinct 10/5 defaults.
    assert_eq!(
        Policy::resolve(&effective.resolve(&context).unwrap()).unwrap(),
        Policy::default()
    );
}

#[test]
fn http_read_classification_preserves_native_operation_queues_and_error_projection() {
    for operation in crate::http::internal::Operation::ALL {
        assert_eq!(
            is_read(&Operation::Internal {
                operation,
                v3: true
            }),
            ["GetNetworkStatus", "GetChannelsFsmCount"].contains(&operation.id())
        );
    }
    const ROSETTA_READ: [&str; 12] = [
        "networkList",
        "networkOptions",
        "networkStatus",
        "accountBalance",
        "accountCoins",
        "block",
        "blockTransaction",
        "mempool",
        "mempoolTransaction",
        "call",
        "eventsBlocks",
        "searchTransactions",
    ];
    for operation in crate::http::rosetta::Operation::ALL {
        assert_eq!(
            is_read(&Operation::Rosetta(operation)),
            ROSETTA_READ.contains(&operation.id())
        );
    }
    let config = Config {
        target: Target::External,
        groups: ["external".into()].into(),
        ..Default::default()
    };
    for path in [
        "/v2/blocks/top",
        "/v3/headers/top",
        "/v3/key-blocks/current",
        "/v3/key-blocks/current/hash",
        "/v3/key-blocks/current/height",
        "/v3/key-blocks/pending",
        "/v3/key-blocks/hash/x",
        "/v3/key-blocks/height/1",
        "/v3/micro-blocks/hash/x/header",
        "/v3/micro-blocks/hash/x/transactions/count",
        "/v3/generations/current",
        "/v3/generations/hash/x",
        "/v3/generations/height/1",
        "/v3/status",
        "/v3/sync-status",
        "/v3/peers/pubkey",
        "/v3/status/chain-ends",
        "/v3/recent-gas-prices",
        "/v3/protocol-parameters",
        "/v3/node-settings",
        "/v3/hyperchain/pin-tx",
        "/v3/hyperchain/contracts",
    ] {
        assert!(
            is_read(&response::route(path, &config).unwrap().1),
            "{path}"
        );
    }
    for version in ["v2", "v3"] {
        for (suffix, read) in [
            ("", true),
            ("/height/0", true),
            ("/hash/x", false),
            ("/transactions/pending", true),
            ("/next-nonce", true),
        ] {
            let path = format!("/{version}/accounts/x{suffix}");
            let (_, operation) = response::route(&path, &config).unwrap();
            assert_eq!(is_read(&operation), read, "{path}");
            assert_eq!(update::in_transport(&operation), !read, "{path}");
        }
    }
    // GET is not sufficient: the original catch-all sends Currency to update.
    for path in ["/v3/currency", "/v3/transactions", "/v3/dry-run"] {
        assert!(
            !is_read(&response::route(path, &config).unwrap().1),
            "{path}"
        );
    }
    for error in [Error::Rejected, Error::Timeout, Error::Capacity] {
        let response = failure(error);
        assert_eq!(response.status, 503);
        assert_eq!(response.headers["retry-after"], "3");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&response.body).unwrap(),
            json!({"reason":"Temporary overload"})
        );
    }
    assert_eq!(failure(Error::Closed).headers["retry-after"], "30");
}
