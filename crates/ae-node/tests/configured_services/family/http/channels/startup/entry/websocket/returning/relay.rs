use super::onchain::request;
use super::solo::wait_for_pool;
use super::*;
use crate::family::http::channels::watcher::mine;
use ae_execution::channels::state::Signed;
use ae_protocol::NetworkProfile;
use ae_tx::{TransactionLeaf, channels::Operation};

#[path = "relay/policy.rs"]
mod policy;
#[path = "relay/wire.rs"]
mod wire;
use policy::Policy;

struct Owner {
    socket: Client,
    policy: Policy,
    account: String,
    channel: String,
    received: Vec<Value>,
}
struct Pair {
    owners: [Owner; 2],
    id: [u8; 32],
    create: Signed,
}
fn account(key: &Ed25519SecretKey) -> String {
    api::encode(ApiType::AccountPubkey, key.public_key().as_ref())
}

async fn approve_funding(
    socket: &mut Client,
    method: &str,
    keys: &[&Ed25519SecretKey],
    network: &NetworkProfile,
) -> Signed {
    let report = next(socket).await;
    assert_eq!(
        report["method"],
        format!("channels.sign.{method}"),
        "{report}"
    );
    let signed = wire::signed(&wire::decode(&report), keys, network);
    let reply = request(
        socket,
        &format!("channels.{method}"),
        json!({"signed_tx":wire::encoded(&signed)}),
    )
    .await;
    assert_eq!(reply["result"], "ok", "{reply}");
    signed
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
    let id = Some(json!("channels.message"));
    origin
        .call("message", body.clone(), id.clone(), false)
        .await;
    // The middle client explicitly bridges the two channels.
    let delivered = via.receive(body.clone()).await;
    other.call("message", delivered, id, false).await;
    if target.policy.message {
        target.receive(body.clone()).await;
    }
    target.check_history(&body).await;
}

async fn fund(
    handle: &node::Handle,
    address: std::net::SocketAddr,
    keys: [&Ed25519SecretKey; 2],
    policies: [Policy; 2],
    network: &NetworkProfile,
) -> Pair {
    let [left, right] = keys.map(account);
    let query = |role: &str, policy: Policy, port: u16| {
        format!(
            "protocol=json-rpc&role={role}&host=127.0.0.1&port={port}&initiator_id={left}&responder_id={right}&lock_period=5&channel_reserve=2&initiator_amount=1000000000000000&responder_amount=2000000000000000&push_amount=10&minimum_depth_strategy=plain&minimum_depth=1&fee=100000000000000&ttl=0&log_keep=64&keep_running=false&{}",
            policy.query()
        )
    };
    // Let the responder keep the port it binds. The first link can still
    // own a listener while the second link starts.
    let previous = handle.channels().unwrap().listeners.bindings;
    let mut b = connect(address, &query("responder", policies[1], 0)).await;
    let b_token = if policies[1].info {
        Some(token(&next(&mut b).await))
    } else {
        ping(&mut b).await;
        None
    };
    let mut bindings = handle.channels().unwrap().listeners.bindings;
    bindings.retain(|b| !previous.iter().any(|old| old.address == b.address));
    assert_eq!(bindings.len(), 1, "{bindings:?}");
    let binding = bindings[0];
    assert_eq!(
        binding.status,
        ae_channels::listener::manager::Status::Listening
    );
    assert_eq!(binding.owners, 1);
    let port = binding.address.port();
    assert_ne!(port, 0);
    let mut a = connect(address, &query("initiator", policies[0], port)).await;
    let a_token = if policies[0].info {
        let id = token(&next(&mut a).await);
        assert_eq!(
            next(&mut a).await["params"]["data"],
            json!({"event":"channel_accept"})
        );
        Some(id)
    } else {
        None
    };
    let proposal = approve_funding(&mut a, "initiator_sign", &keys[..1], network).await;
    let id = ae_execution::channels::channel_key(&proposal).unwrap();
    let channel = api::encode(ApiType::Channel, &id);
    let owner = |socket, i: usize| Owner {
        socket,
        account: account(keys[i]),
        policy: policies[i],
        channel: channel.clone(),
        received: Vec::new(),
    };
    let mut owners = [owner(a, 0), owner(b, 1)];
    if let Some(token) = b_token {
        assert_eq!(
            next(&mut owners[1].socket).await["params"]["data"],
            json!({"event":"channel_open"})
        );
        owners[1]
            .expect("info", json!({"event":"funding_created","fsm_id":token}))
            .await;
    }
    let create = approve_funding(&mut owners[1].socket, "responder_sign", &keys, network).await;
    assert_eq!(
        proposal.transaction().encode(),
        create.transaction().encode()
    );
    assert_eq!(ae_execution::channels::channel_key(&create).unwrap(), id);
    if let Some(token) = a_token {
        owners[0]
            .expect("info", json!({"event":"funding_signed","fsm_id":token}))
            .await;
    }
    owners[0].on_chain("funding_signed", &create).await;
    owners[1].on_chain("funding_created", &create).await;
    let mut pair = Pair { owners, id, create };
    policy::ready_channel(&mut pair).await;
    pair
}

impl Pair {
    async fn first_lock(&mut self, first: usize) {
        for owner in &mut self.owners {
            owner.on_chain("channel_changed", &self.create).await;
            if !owner.policy.on_chain {
                owner.wait_received("channel_changed").await;
            }
        }
        let side = &mut self.owners[first];
        side.lock(&self.create).await;
        side.call(
            "shutdown",
            json!({}),
            Some(json!("channels.shutdown")),
            true,
        )
        .await;
    }
    async fn open(&mut self, first: usize) {
        self.owners[1 - first].lock(&self.create).await;
        for i in [1 - first, first] {
            let side = &mut self.owners[i];
            side.info("funding_locked").await;
            side.info("open").await;
            if side.policy.update {
                side.expect("update", json!({"state":wire::encoded(&self.create)}))
                    .await;
            } else if !side.policy.info {
                side.wait_received("funding_locked").await;
            }
            ping(&mut side.socket).await;
        }
    }
    async fn close(
        &mut self,
        keys: [&Ed25519SecretKey; 2],
        proposer: usize,
        network: &NetworkProfile,
        options: Option<(u64, Option<Value>)>,
    ) -> Signed {
        const FEE: u64 = 100_000_000_000_000;
        let (params, id, sign_id, ack_id) = match &options {
            Some((nonce, id)) => (
                json!({"nonce":nonce,"fee":FEE}),
                id.clone(),
                Some(json!(0)),
                id.clone(),
            ),
            None => (
                json!({}),
                Some(json!("channels.shutdown")),
                Some(json!("channels.shutdown_sign")),
                Some(json!("channels.shutdown_sign_ack")),
            ),
        };
        let from = &mut self.owners[proposer];
        from.call("shutdown", params, id, false).await;
        let proposed = from
            .approve_close(&[keys[proposer]], network, None, sign_id)
            .await;
        let peer = &mut self.owners[1 - proposer];
        peer.info("shutdown").await;
        let ack = peer
            .approve_close(&keys, network, Some(&proposed), ack_id)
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
        if let Some((nonce, _)) = options {
            assert_eq!(tx.nonce(), &nonce.into());
            assert_eq!(tx.fee(), &FEE.into());
        }
        assert_eq!(
            initiator_amount.add(responder_amount).add(tx.fee()),
            3_000_000_000_000_000u64.into()
        );
        for i in [1 - proposer, proposer] {
            let owner = &mut self.owners[i];
            owner.on_chain("close_mutual", &ack).await;
            owner.info("closing").await;
        }
        ack
    }
    async fn observed(&mut self, tx: &Signed) {
        for owner in &mut self.owners {
            owner.on_chain("channel_closed", tx).await;
        }
    }
    async fn terminal(&mut self) {
        for owner in &mut self.owners {
            owner.terminal().await;
        }
    }
}
async fn scenario(hub_first: bool, profile: Option<[Policy; 4]>) {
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
    let mixed = profile.is_some();
    let [left, via, other, right] =
        profile.unwrap_or_else(|| [hub_first, true, true, !hub_first].map(Policy::coupled));
    let mut ab = Box::pin(fund(&h, address, [a, b], [left, via], &network)).await;
    let mut bc = Box::pin(fund(&h, address, [b, c], [other, right], &network)).await;
    assert_eq!(h.channels().unwrap().admitted, 4);
    let first = usize::from(hub_first);
    for link in [&ab, &bc] {
        wait_for_pool(&h, link.create.hash()).await;
    }
    mine(&h, Kind::Micro).await;
    ab.first_lock(first).await;
    bc.first_lock(1 - first).await;
    let exchange = async |ab: &mut Pair, bc: &mut Pair, phase: &str| {
        if mixed {
            return policy::traffic(ab, bc).await;
        }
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
    for pair in [&mut ab, &mut bc] {
        for owner in &mut pair.owners {
            owner.confirmed(&pair.create).await;
        }
    }
    let ids = [ab.id, bc.id];
    let balances = |active: [bool; 2]| {
        let view = db.view().unwrap();
        let trees = view
            .trees(view.status().tip.unwrap(), Default::default())
            .unwrap();
        for (id, present) in ids.into_iter().zip(active) {
            assert_eq!(trees.channels.lookup(id).unwrap().is_some(), present);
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
    let mut expected = balances([true, true]);
    let credit = |i: usize, tx: &Signed, expected: &mut [ae_types::Unsigned; 3]| {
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
    };
    // In each matrix row the first locker proposes shutdown. AB settles
    // completely before BC and the hub may be the proposer on both links.
    // The coupled cases keep the two endpoint closes in one microblock.
    let proposer = if mixed { first } else { 0 };
    let left = Box::pin(ab.close(
        [a, b],
        proposer,
        &network,
        mixed.then_some((2, Some(json!("closing")))),
    ))
    .await;
    wait_for_pool(&h, left.hash()).await;
    if mixed {
        mine(&h, Kind::Micro).await;
        credit(0, &left, &mut expected);
        assert_eq!(balances([false, true]), expected);
        ab.observed(&left).await;
        mine(&h, Kind::Key).await;
        ab.terminal().await;
        until(|| h.channels().unwrap().admitted == 2).await;
    }
    // B has already signed create BC and, when proposing, close AB.
    let nonce = if hub_first { 3 } else { 1 };
    let right = Box::pin(bc.close(
        [b, c],
        1 - proposer,
        &network,
        mixed.then_some((nonce, None)),
    ))
    .await;
    wait_for_pool(&h, right.hash()).await;
    mine(&h, Kind::Micro).await;
    if !mixed {
        credit(0, &left, &mut expected);
        ab.observed(&left).await;
    }
    credit(1, &right, &mut expected);
    assert_eq!(balances([false, false]), expected);
    bc.observed(&right).await;
    mine(&h, Kind::Key).await;
    if !mixed {
        ab.terminal().await;
    }
    bc.terminal().await;
    until(|| h.channels().unwrap().admitted == 0).await;
    assert!(running.shutdown().await.unwrap().status().joined);
    assert!(listeners.iter().all(|x| x.status().joined));
    assert!(TcpStream::connect(address).await.is_err());
}
#[tokio::test]
async fn websocket_relay_hub_locks_first_then_both_channels_close() {
    Box::pin(scenario(true, None)).await;
}
#[tokio::test]
async fn websocket_relay_endpoints_lock_first_then_both_channels_close() {
    Box::pin(scenario(false, None)).await;
}
