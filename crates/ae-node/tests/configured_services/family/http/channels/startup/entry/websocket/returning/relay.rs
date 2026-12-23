use super::onchain::{notice, request};
use super::*;
use crate::family::http::channels::watcher::mine;
use ae_execution::channels::state::Signed;
use ae_protocol::NetworkProfile;
use ae_tx::{TransactionLeaf, channels::Operation};

struct Owner {
    socket: Client,
    report: bool,
    account: String,
    channel: String,
}
struct Pair {
    owners: [Owner; 2],
    id: [u8; 32],
    create: Signed,
}
fn account(key: &Ed25519SecretKey) -> String {
    api::encode(ApiType::AccountPubkey, key.public_key().as_ref())
}
async fn approve(
    socket: &mut Client,
    method: &str,
    keys: &[&Ed25519SecretKey],
    network: &NetworkProfile,
    proposal: Option<&Signed>,
) -> Signed {
    let expected = format!("channels.sign.{method}");
    let report = if let Some(proposal) = proposal {
        let frame = next(socket).await;
        assert_eq!(frame["method"], expected, "{frame}");
        assert_eq!(
            frame["params"]["data"]["signed_tx"],
            api::encode(ApiType::Transaction, &proposal.encode())
        );
        frame
    } else {
        event(socket, &expected).await
    };
    let signed = Signed::decode(
        &api::decode_as(
            ApiType::Transaction,
            report["params"]["data"]["signed_tx"].as_str().unwrap(),
        )
        .unwrap(),
    )
    .unwrap();
    let tx = signed.transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(tx.encode());
    let signed = Signed::new(tx, keys.iter().map(|k| k.sign(&bytes)).collect());
    let reply = request(
        socket,
        &format!("channels.{method}"),
        json!({"signed_tx":api::encode(ApiType::Transaction,&signed.encode())}),
    )
    .await;
    assert_eq!(reply["result"], "ok", "{reply}");
    signed
}
impl Owner {
    async fn on_chain(&mut self, info: &str, tx: &Signed) {
        let report = event(&mut self.socket, "channels.on_chain_tx").await;
        assert_eq!(report["params"]["channel_id"], self.channel);
        let data = &report["params"]["data"];
        assert_eq!(data["info"], info, "{data}");
        assert_eq!(data["tx"], api::encode(ApiType::Transaction, &tx.encode()));
    }
    async fn lock(&mut self, create: &Signed) {
        let hash = api::encode(ApiType::TxHash, &create.hash().0);
        let reply = request(
            &mut self.socket,
            "channels.assume_minimum_depth",
            json!({"tx_hash":hash}),
        )
        .await;
        assert_eq!(reply["result"], "ok", "{reply}");
        notice(&mut self.socket, "own_funding_locked").await;
    }
    async fn message(&mut self, body: Value) {
        let reply = request(&mut self.socket, "channels.message", body).await;
        assert_eq!(reply["channel_id"], self.channel, "{reply}");
        assert_eq!(reply["result"], "ok", "{reply}");
    }
    async fn receive(&mut self, mut message: Value) -> Value {
        let frame = next(&mut self.socket).await;
        message["channel_id"] = json!(self.channel);
        assert_eq!(
            frame,
            json!({
                "jsonrpc":"2.0","version":1,"method":"channels.message",
                "params":{"channel_id":self.channel,"data":{"message":message}}
            })
        );
        let mut received = frame["params"]["data"]["message"].clone();
        received.as_object_mut().unwrap().remove("channel_id");
        received
    }
    async fn check_history(&mut self, expected: &Value) {
        // Even a client suppressing messages can query the received frame.
        // The next reply must arrive without extra message notifications.
        let entry = json!({
            "channel_id":api::encode(ApiType::Channel,self.channel.as_bytes()),
            "from":api::encode(ApiType::AccountPubkey,expected["from"].as_str().unwrap().as_bytes()),
            "to":api::encode(ApiType::AccountPubkey,expected["to"].as_str().unwrap().as_bytes()),
            "info":expected["info"]
        });
        timeout_at(deadline(), async {
            loop {
                let reply = request(
                    &mut self.socket,
                    "channels.history.fetch",
                    json!({"n":64,"type":["rcv"]}),
                )
                .await;
                let latest = reply["result"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|m| m["tag"] == "inband_msg");
                if latest.is_some_and(|v| v["info"] == entry) {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("missing message in receive history");
    }
    async fn terminal(&mut self) {
        for name in ["closed_confirmed", "died"] {
            let report = next(&mut self.socket).await;
            assert_eq!(report["method"], "channels.info", "{report}");
            assert_eq!(report["params"]["channel_id"], self.channel);
            assert_eq!(report["params"]["data"]["event"], name, "{report}");
        }
        let frame = timeout_at(deadline(), self.socket.next()).await.unwrap();
        let Some(Ok(Message::Close(Some(close)))) = frame else {
            panic!("expected a closing status, got {frame:?}");
        };
        assert_eq!(u16::from(close.code), 1000);
        assert!(close.reason.is_empty());
    }
}
async fn relay(
    origin: &mut Owner,
    via: &mut Owner,
    other: &mut Owner,
    target: &mut Owner,
    label: &str,
) {
    assert_eq!(via.account, other.account);
    assert_ne!(via.channel, other.channel);
    let body = json!({"from":origin.account,"to":target.account,"info":label});
    origin.message(body.clone()).await;
    // The middle client explicitly bridges the two channels.
    let delivered = via.receive(body.clone()).await;
    other.message(delivered).await;
    if target.report {
        target.receive(body.clone()).await;
    }
    target.check_history(&body).await;
}
async fn fund(
    address: std::net::SocketAddr,
    keys: [&Ed25519SecretKey; 2],
    report: [bool; 2],
    network: &NetworkProfile,
) -> Pair {
    let guard = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = guard.local_addr().unwrap().port();
    drop(guard);
    let [left, right] = keys.map(account);
    let query = |role: &str, report: bool| {
        format!(
            "protocol=json-rpc&role={role}&host=127.0.0.1&port={port}&initiator_id={left}&responder_id={right}&lock_period=5&channel_reserve=2&initiator_amount=1000000000000000&responder_amount=2000000000000000&push_amount=10&minimum_depth_strategy=plain&minimum_depth=1&fee=100000000000000&ttl=0&log_keep=64&keep_running=false&msg_forwarding=true&report_message={report}&report_update={report}"
        )
    };
    let mut b = connect(address, &query("responder", report[1])).await;
    token(&next(&mut b).await);
    let mut a = connect(address, &query("initiator", report[0])).await;
    token(&next(&mut a).await);
    let proposal = approve(&mut a, "initiator_sign", &keys[..1], network, None).await;
    let create = approve(&mut b, "responder_sign", &keys, network, None).await;
    assert_eq!(
        proposal.transaction().encode(),
        create.transaction().encode()
    );
    let id = ae_execution::channels::channel_key(&create).unwrap();
    let channel = api::encode(ApiType::Channel, &id);
    let owner = |socket, i: usize| Owner {
        socket,
        account: account(keys[i]),
        report: report[i],
        channel: channel.clone(),
    };
    let mut owners = [owner(a, 0), owner(b, 1)];
    owners[0].on_chain("funding_signed", &create).await;
    owners[1].on_chain("funding_created", &create).await;
    Pair { owners, id, create }
}
impl Pair {
    async fn first_lock(&mut self, first: usize) {
        for owner in &mut self.owners {
            owner.on_chain("channel_changed", &self.create).await;
        }
        let side = &mut self.owners[first];
        side.lock(&self.create).await;
        let reply = request(&mut side.socket, "channels.shutdown", json!({})).await;
        assert_eq!(reply["error"]["code"], -32603, "{reply}");
        assert_eq!(reply["channel_id"], side.channel);
    }
    async fn open(&mut self, first: usize) {
        self.owners[1 - first].lock(&self.create).await;
        for side in &mut self.owners {
            notice(&mut side.socket, "funding_locked").await;
            notice(&mut side.socket, "open").await;
            if side.report {
                let update = next(&mut side.socket).await;
                assert_eq!(update["method"], "channels.update", "{update}");
                assert_eq!(update["params"]["channel_id"], side.channel);
            }
            ping(&mut side.socket).await;
        }
    }
    async fn close(
        &mut self,
        keys: [&Ed25519SecretKey; 2],
        proposer: usize,
        network: &NetworkProfile,
    ) -> Signed {
        let from = &mut self.owners[proposer].socket;
        let reply = request(from, "channels.shutdown", json!({})).await;
        assert_eq!(reply["result"], "ok", "{reply}");
        let proposed = approve(from, "shutdown_sign", &[keys[proposer]], network, None).await;
        let peer = &mut self.owners[1 - proposer];
        let shutdown = next(&mut peer.socket).await;
        assert_eq!(shutdown["method"], "channels.info", "{shutdown}");
        assert_eq!(shutdown["params"]["channel_id"], peer.channel);
        assert_eq!(shutdown["params"]["data"]["event"], "shutdown");
        let ack = approve(
            &mut peer.socket,
            "shutdown_sign_ack",
            &keys,
            network,
            Some(&proposed),
        )
        .await;
        assert_eq!(proposed.transaction().encode(), ack.transaction().encode());
        let TransactionLeaf::Channel(tx) = ack.transaction().leaf() else {
            panic!()
        };
        let Operation::CloseMutual {
            channel,
            from,
            initiator_amount,
            responder_amount,
        } = tx.operation()
        else {
            panic!()
        };
        assert_eq!(channel, &self.id);
        assert_eq!(from.value, keys[proposer].public_key().0);
        assert_eq!(
            initiator_amount.add(responder_amount).add(tx.fee()),
            3_000_000_000_000_000u64.into()
        );
        for owner in &mut self.owners {
            owner.on_chain("close_mutual", &ack).await;
            notice(&mut owner.socket, "closing").await;
        }
        ack
    }
}
async fn scenario(hub_first: bool) {
    let lab = Lab::new();
    let keys = [payer(), responder(), Ed25519SecretKey::from_seed(&[45; 32])];
    let mut alloc = json!({});
    for key in &keys {
        alloc[account(key)] = json!(1_000_000_000_000_000_000u64);
    }
    lab.write("alloc.json", serde_json::to_vec(&alloc).unwrap());
    use crate::family::http::startup;
    let prepared = startup::prepared(&lab, startup::settings(), false).0;
    let db = prepared.configured().chain().database().clone();
    let network = prepared.configured().chain().settings().profile().clone();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    mine(&h, Kind::Key).await;
    let listeners = running
        .listen_configured_http(Default::default(), None)
        .await
        .unwrap();
    let address = listeners[4].status().address;
    let [a, b, c] = keys.each_ref();
    let mut ab = Box::pin(fund(address, [a, b], [hub_first, true], &network)).await;
    let mut bc = Box::pin(fund(address, [b, c], [true, !hub_first], &network)).await;
    assert_eq!(h.channels().unwrap().admitted, 4);
    let first = usize::from(hub_first);
    mine(&h, Kind::Micro).await;
    ab.first_lock(first).await;
    bc.first_lock(1 - first).await;
    let exchange = async |ab: &mut Pair, bc: &mut Pair, phase: &str| {
        let [left, via] = &mut ab.owners;
        let [other, right] = &mut bc.owners;
        relay(left, via, other, right, &format!("{phase} A to C")).await;
        relay(right, other, via, left, &format!("{phase} C to A")).await;
    };
    Box::pin(exchange(&mut ab, &mut bc, "signed")).await;
    ab.open(first).await;
    bc.open(1 - first).await;
    Box::pin(exchange(&mut ab, &mut bc, "open")).await;
    mine(&h, Kind::Key).await;
    for side in ab.owners.iter_mut().chain(&mut bc.owners) {
        notice(&mut side.socket, "minimum_depth_achieved").await;
    }
    let ids = [ab.id, bc.id];
    let balances = |active| {
        let view = db.view().unwrap();
        let trees = view
            .trees(view.status().tip.unwrap(), Default::default())
            .unwrap();
        for id in ids {
            assert_eq!(trees.channels.lookup(id).unwrap().is_some(), active);
        }
        keys.each_ref().map(|k| {
            trees
                .accounts
                .lookup(k.public_key())
                .unwrap()
                .unwrap()
                .balance()
                .clone()
        })
    };
    let mut expected = balances(true);
    // The two endpoints initiate from opposite roles. The shared account
    // receives a credit from each close in the same microblock.
    let left = ab.close([a, b], 0, &network).await;
    let right = bc.close([b, c], 1, &network).await;
    mine(&h, Kind::Micro).await;
    for (i, tx) in [&left, &right].into_iter().enumerate() {
        let TransactionLeaf::Channel(close) = tx.transaction().leaf() else {
            panic!()
        };
        let Operation::CloseMutual {
            initiator_amount,
            responder_amount,
            ..
        } = close.operation()
        else {
            panic!()
        };
        expected[i] = expected[i].add(initiator_amount);
        expected[i + 1] = expected[i + 1].add(responder_amount);
        let view = db.view().unwrap();
        assert_eq!(view.location(tx.hash()).unwrap(), view.status().tip);
    }
    assert_eq!(balances(false), expected);
    for (link, tx) in [(&mut ab, &left), (&mut bc, &right)] {
        for side in &mut link.owners {
            side.on_chain("channel_closed", tx).await;
        }
    }
    mine(&h, Kind::Key).await;
    for side in ab.owners.iter_mut().chain(&mut bc.owners) {
        side.terminal().await;
    }
    until(|| h.channels().unwrap().admitted == 0).await;
    assert!(running.shutdown().await.unwrap().status().joined);
    assert!(listeners.iter().all(|x| x.status().joined));
    assert!(TcpStream::connect(address).await.is_err());
}
#[tokio::test]
async fn websocket_relay_hub_locks_first_then_both_channels_close() {
    Box::pin(scenario(true)).await;
}
#[tokio::test]
async fn websocket_relay_endpoints_lock_first_then_both_channels_close() {
    Box::pin(scenario(false)).await;
}
