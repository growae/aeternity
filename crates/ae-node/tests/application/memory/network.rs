use super::*;
use ae_codec::api::{self, ApiType};
use ae_tx::CanonicalTransaction;

struct LogsOnFailure(Vec<PathBuf>);
impl Drop for LogsOnFailure {
    fn drop(&mut self) {
        if !thread::panicking() {
            return;
        }
        for directory in &self.0 {
            let Ok(entries) = std::fs::read_dir(directory) else {
                continue;
            };
            for entry in entries.flatten() {
                if entry.path().extension().is_some_and(|s| s == "log") {
                    let Ok(text) = std::fs::read_to_string(entry.path()) else {
                        continue;
                    };
                    let tail = text.lines().rev().take(64).collect::<Vec<_>>();
                    eprintln!(
                        "node log {:?}:\n{}",
                        entry.path(),
                        tail.into_iter().rev().collect::<Vec<_>>().join("\n")
                    );
                }
            }
        }
    }
}

fn get(address: SocketAddr, path: &str) -> (u16, Value) {
    request(
        address,
        &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    )
}
fn await_value(address: SocketAddr, path: &str, predicate: impl Fn(&Value) -> bool) -> Value {
    // A colliding native v2 ping falls back after its 30-second timeout.
    let end = Instant::now() + Duration::from_secs(45);
    loop {
        let (code, value) = get(address, path);
        if code == 200 && predicate(&value) {
            return value;
        }
        assert!(
            Instant::now() < end,
            "{address} {path} did not converge: {code} {value}; status {:?}",
            get(address, "/v3/status")
        );
        thread::sleep(Duration::from_millis(20));
    }
}
fn read(address: SocketAddr, path: &str) -> Value {
    await_value(address, path, |_| true)
}
fn peer(ready: &Value) -> String {
    let pubkey = read(addresses(ready)[0], "/v3/peers/pubkey");
    format!(
        "aenode://{}@{}",
        pubkey["pubkey"].as_str().unwrap(),
        ready["sync"].as_str().unwrap()
    )
}
fn configuration(lab: &Lab, payer: &ae_crypto::Ed25519SecretKey) -> Value {
    let account = api::encode(ApiType::AccountPubkey, &payer.public_key().0);
    lab.write("alloc.json", &json!({account:1_000_000_000_000_000_000u64}));
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["sync"]["ping_interval"] = json!(100);
    config["sync"]["max_outbound"] = json!(1);
    config
}
fn transaction(
    payer: &ae_crypto::Ed25519SecretKey,
    nonce: u64,
) -> ae_tx::SignedTransaction<ae_tx::Transaction> {
    let mut spend = ae_tx::Spend::new(
        payer.public_key(),
        ae_types::Id::new(ae_types::IdTag::Account, [43; 32]),
    )
    .unwrap();
    spend.set_nonce(nonce.into());
    spend.set_amount(7.into());
    spend.set_fee(100_000_000_000_000u64.into());
    let mut bytes = b"ae_application_tests".to_vec();
    bytes.extend(spend.encode());
    ae_tx::SignedTransaction::new(
        ae_tx::Transaction::new(ae_tx::TransactionLeaf::Spend(spend)),
        vec![payer.sign(&bytes)],
    )
}
fn post(address: SocketAddr, tx: &ae_tx::SignedTransaction<ae_tx::Transaction>) -> String {
    let hash = api::encode(ApiType::TxHash, tx.hash().as_ref());
    let body = json!({"tx":api::encode(ApiType::Transaction, &tx.encode())}).to_string();
    let result = request(
        address,
        &format!(
            "POST /v3/transactions HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    );
    if result.0 != 200 {
        eprintln!(
            "submission {hash} at {address}: {result:?}; transaction {:?}; status {:?}",
            get(address, &format!("/v3/transactions/{hash}")),
            get(address, "/v3/status")
        );
    }
    assert_eq!(result, (200, json!({"tx_hash":hash})));
    hash
}
fn included(address: SocketAddr, hash: &str) -> Value {
    await_value(address, &format!("/v3/transactions/{hash}"), |v| {
        v["block_height"].as_i64().is_some_and(|h| h > 0)
    })
}
fn connected(address: SocketAddr) {
    await_value(address, "/v3/status", |v| {
        v["peer_connections"]["inbound"].as_u64().unwrap_or(0)
            + v["peer_connections"]["outbound"].as_u64().unwrap_or(0)
            > 0
    });
}
fn same_transaction(source: SocketAddr, follower: SocketAddr, hash: &str, depth: u64) -> Value {
    let end = Instant::now() + Duration::from_secs(45);
    let accepted = loop {
        let left = included(source, hash);
        let right = included(follower, hash);
        let height = left["block_height"].as_u64().unwrap();
        if left == right
            && (depth == 0
                || (read(source, "/v3/key-blocks/current/height")["height"]
                    .as_u64()
                    .unwrap()
                    >= height + depth
                    && read(follower, "/v3/key-blocks/current/height")["height"]
                        .as_u64()
                        .unwrap()
                        >= height + depth))
        {
            break left;
        }
        assert!(
            Instant::now() < end,
            "canonical inclusion did not converge: {left} {right}; source {:?}; follower {:?}",
            get(source, "/v3/status"),
            get(follower, "/v3/status")
        );
        thread::sleep(Duration::from_millis(20));
    };
    let block = accepted["block_hash"].as_str().unwrap();
    let path = format!("/v3/micro-blocks/hash/{block}/header");
    assert_eq!(read(source, &path), read(follower, &path));
    accepted
}

#[test]
fn foreground_memory_peers_relay_funded_transactions_and_resync_after_both_process_restarts() {
    peers(false);
}
#[test]
fn foreground_memory_strict_peers_relay_funded_transactions_and_resync_after_both_process_restarts()
{
    peers(true);
}
fn peers(strict: bool) {
    let source = Lab::new("on_demand", true);
    let follower = Lab::new("on_demand", true);
    let payer = ae_crypto::Ed25519SecretKey::from_seed(&[93; 32]);
    let mut source_config = configuration(&source, &payer);
    source_config["mining"]["strictly_follow_top"] = json!(strict);
    autostart(&mut source_config);
    source.write("node.json", &source_config);
    let mut producer = Process::spawn(&source, source.command(), "memory-producer");
    let source_ready = producer.event("ready");
    let source_http = addresses(&source_ready)[0];
    let source_peer = peer(&source_ready);
    let source_sync: SocketAddr = source_ready["sync"].as_str().unwrap().parse().unwrap();
    advance(&source_ready);
    let mut follower_config = configuration(&follower, &payer);
    follower_config["peers"] = json!([source_peer]);
    follower.write("node.json", &follower_config);
    let mut observer = Process::spawn(&follower, follower.command(), "memory-observer");
    let mut follower_ready = observer.event("ready");
    let _logs = LogsOnFailure(vec![source.0.clone(), follower.0.clone()]);
    assert_eq!(source_ready["genesis"], follower_ready["genesis"]);
    let mut accepted: Vec<(String, Value)> = Vec::new();
    for round in 0..2 {
        let follower_http = addresses(&follower_ready)[0];
        connected(follower_http);
        connected(source_http);
        if let Some((hash, value)) = accepted.last() {
            assert_eq!(&included(follower_http, hash)["encoded_tx"], value);
        }
        for index in 1..=12 {
            let nonce = round * 12 + index;
            let tx = transaction(&payer, nonce);
            eprintln!(
                "relay strict={strict} round={round} nonce={nonce} source={source_http} follower={follower_http} hash={}",
                api::encode(ApiType::TxHash, tx.hash().as_ref())
            );
            // Only the follower receives HTTP submission. The producer must
            // learn the signed bytes over its normal encrypted peer connection.
            let hash = post(follower_http, &tx);
            let result = same_transaction(source_http, follower_http, &hash, 4);
            assert_eq!(result["tx"]["nonce"], nonce);
            let expected = json!(api::encode(ApiType::Transaction, &tx.encode()));
            assert_eq!(result["encoded_tx"], expected);
            accepted.push((hash, expected));
        }
        assert!(!source.0.join("chain").exists() && !follower.0.join("chain").exists());
        if round == 0 {
            let prior_peer = read(follower_http, "/v3/peers/pubkey");
            observer.signal(rustix::process::Signal::KILL);
            observer.wait(false);
            observer = Process::spawn(&follower, follower.command(), "memory-observer-resync");
            follower_ready = observer.event("ready");
            assert_eq!(
                read(addresses(&follower_ready)[0], "/v3/peers/pubkey"),
                prior_peer
            );
        }
    }
    let follower_http = addresses(&follower_ready)[0];
    let follower_peer = peer(&follower_ready);
    producer.signal(rustix::process::Signal::KILL);
    producer.wait(false);
    let selected = read(follower_http, "/v3/headers/top");
    source_config["mining"]["autostart"] = json!(false);
    source_config["sync"]["port"] = json!(source_sync.port());
    source_config["peers"] = json!([follower_peer]);
    source.write("node.json", &source_config);
    let mut producer = Process::spawn(&source, source.command(), "memory-producer-resync");
    let ready = producer.event("ready");
    let source_http = addresses(&ready)[0];
    connected(source_http);
    await_value(source_http, "/v3/headers/top", |value| value == &selected);
    assert_eq!(read(follower_http, "/v3/headers/top"), selected);
    for (hash, value) in &accepted {
        assert_eq!(
            &same_transaction(source_http, follower_http, hash, 0)["encoded_tx"],
            value
        );
    }
    let account = api::encode(ApiType::AccountPubkey, &payer.public_key().0);
    let path = format!("/v3/accounts/{account}");
    let balance = read(source_http, &path);
    assert_eq!(read(follower_http, &path), balance);
    assert_eq!(balance["nonce"], 24);
    assert_eq!(
        balance["balance"],
        1_000_000_000_000_000_000u64 - 24 * (100_000_000_000_000u64 + 7)
    );
    let recipient = api::encode(ApiType::AccountPubkey, &[43; 32]);
    let path = format!("/v3/accounts/{recipient}");
    assert_eq!(read(source_http, &path), read(follower_http, &path));
    assert_eq!(read(source_http, &path)["balance"], 24 * 7);
    stop(&mut producer);
    stop(&mut observer);
    assert!(!source.0.join("chain").exists() && !follower.0.join("chain").exists());
}
