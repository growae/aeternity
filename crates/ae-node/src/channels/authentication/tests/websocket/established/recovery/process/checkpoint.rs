use super::*;

pub(super) async fn restore(
    root: &Path,
    saved: &J,
    abi: u64,
    responder_abi: u64,
    dual: bool,
) -> Established {
    restore_with_history(root, saved, abi, responder_abi, dual, &[]).await
}

pub(super) async fn restored_token(socket: &mut Socket, replay: &[Signed], role: &str) -> String {
    for signed in replay {
        let report = next(socket).await;
        assert_eq!(report["method"], "channels.on_chain_tx", "{report}");
        assert_eq!(
            report["params"]["data"]["info"], "channel_changed",
            "{report}"
        );
        assert_eq!(
            report["params"]["data"]["tx"],
            api::encode(ApiType::Transaction, &signed.encode())
        );
        println!(
            "GA closing recovery history: role {role}, transaction {:?}",
            signed.hash()
        );
    }
    token(&next(socket).await)
}

pub(super) async fn restore_with_history(
    root: &Path,
    saved: &J,
    abi: u64,
    responder_abi: u64,
    dual: bool,
    replay: &[Signed],
) -> Established {
    restore_with_history_checked(root, saved, abi, responder_abi, dual, replay, None).await
}

pub(super) async fn restore_with_history_checked(
    root: &Path,
    saved: &J,
    abi: u64,
    responder_abi: u64,
    dual: bool,
    replay: &[Signed],
    linger: Option<(u64, bool)>,
) -> Established {
    restore_checked(
        root,
        saved,
        [abi, responder_abi],
        dual,
        replay,
        Checks {
            linger,
            inspect: None,
            open_client: None,
        },
    )
    .await
}

pub(super) type Inspect =
    for<'a> fn(
        &'a crate::runtime::Handle,
        &'a J,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'a>>;

pub(super) async fn restore_with_inspection(
    root: &Path,
    saved: &J,
    abis: [u64; 2],
    dual: bool,
    replay: &[Signed],
    inspect: Inspect,
) -> Established {
    restore_checked(
        root,
        saved,
        abis,
        dual,
        replay,
        Checks {
            linger: None,
            inspect: Some(inspect),
            open_client: None,
        },
    )
    .await
}

pub(super) async fn restore_forced(
    root: &Path,
    saved: &J,
    abis: [u64; 2],
    replay: &[Signed],
    client: &J,
) -> Established {
    restore_checked(
        root,
        saved,
        abis,
        true,
        replay,
        Checks {
            linger: None,
            inspect: None,
            open_client: Some(client),
        },
    )
    .await
}

struct Checks<'a> {
    open_client: Option<&'a J>,
    linger: Option<(u64, bool)>,
    inspect: Option<Inspect>,
}

async fn restore_checked(
    root: &Path,
    saved: &J,
    abis: [u64; 2],
    dual: bool,
    replay: &[Signed],
    checks: Checks<'_>,
) -> Established {
    let [abi, responder_abi] = abis;
    let linger = checks.linger;
    let path = PathBuf::from(saved["directory"].as_str().unwrap());
    assert!(path.starts_with(root));
    let clock = Arc::new(Clock(AtomicU64::new(saved["clock"].as_u64().unwrap())));
    let node = Node::reopen(
        path,
        Fixture::initial(&Established::row_for_pair(abi, responder_abi, dual)),
        clock.clone(),
    )
    .await;
    let fixture = Fixture {
        node,
        clock,
        signed: Arc::new(transaction(&saved["fixture"]["signed"])),
        channel: raw(&saved["fixture"]["channel"]).try_into().unwrap(),
        creation: saved["fixture"]["creation"].as_bool().unwrap(),
        key: Hash256(raw(&saved["fixture"]["key"]).try_into().unwrap()),
    };
    assert_eq!(fixture.record(), raw(&saved["record"]));
    assert_eq!(
        format!("{:?}", fixture.database().view().unwrap().status()),
        saved["chain_status"].as_str().unwrap()
    );
    let mut node = fixture.node;
    let handle = node.handle.clone();
    let channel = saved["channel"].as_str().unwrap().to_owned();
    let channel_key = api::decode_as(ApiType::Channel, &channel)
        .unwrap()
        .try_into()
        .unwrap();
    let cache = handle
        .channel_cache_status(channel_key, deadline())
        .await
        .unwrap();
    assert!(cache.state.in_ram.is_empty());
    assert_eq!(cache.state.on_disk.len(), 2);
    assert_eq!(handle.channels().unwrap().admitted, 0);
    if let Some(inspect) = checks.inspect {
        inspect(&handle, saved).await;
    }
    let saved_port = if let Some((value, _)) = linger {
        Some(enabled_linger::inspect(&handle, saved, value).await)
    } else {
        None
    };
    let address = node
        .running
        .as_mut()
        .unwrap()
        .listen_configured_http(
            crate::http::ConfiguredLimits {
                timeout: Duration::from_secs(10),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap()[4]
        .status()
        .address;
    let (mut a, a_token, mut b, b_token) = if linger.is_some_and(|(_, delayed)| delayed) {
        let (a, a_token) =
            enabled_linger::delayed_initiator(&handle, address, saved, replay, saved_port.unwrap())
                .await;
        let mut b = connect_returning(
            address,
            &channel,
            "responder",
            saved["b_token"].as_str().unwrap(),
        )
        .await;
        let b_token = restored_token(&mut b, replay, "responder").await;
        assert_ne!(b_token, saved["b_token"].as_str().unwrap());
        (a, a_token, b, b_token)
    } else {
        let mut b = connect_returning(
            address,
            &channel,
            "responder",
            saved["b_token"].as_str().unwrap(),
        )
        .await;
        let b_token = restored_token(&mut b, replay, "responder").await;
        assert_ne!(b_token, saved["b_token"].as_str().unwrap());
        let mut a = connect_returning(
            address,
            &channel,
            "initiator",
            saved["a_token"].as_str().unwrap(),
        )
        .await;
        let a_token = restored_token(&mut a, replay, "initiator").await;
        assert_ne!(a_token, saved["a_token"].as_str().unwrap());
        (a, a_token, b, b_token)
    };
    use super::super::super::force_progress::same_height::reconnect::restored_update_in_phase;
    // A forced transaction while offline supersedes the saved client state.
    let client = checks.open_client.unwrap_or(&saved["state"]);
    // The closing fixtures persist the on-chain lock or an in-flight wait
    // for unlock. Both roles can settle, but only the initiator announces
    // closing on restart. Check each frame before querying the live state.
    let closing = saved["lock"].as_u64().is_some_and(|height| height > 0)
        || saved["waiting_unlock_before_restart"] == true;
    let phase = if closing { "closing" } else { "open" };
    let update_a = restored_update_in_phase(&mut a, client, phase).await;
    let update_b = restored_update_in_phase(&mut b, client, "open").await;
    assert_eq!(update_a["params"]["data"], update_b["params"]["data"]);
    for socket in [&mut a, &mut b] {
        assert_eq!(
            request(socket, "channels.get.offchain_state", json!({})).await["result"],
            *client
        );
    }
    assert!(
        handle
            .channel_by_role(channel_key, Role::Initiator)
            .unwrap()
            .is_none()
    );
    assert!(
        handle
            .channel_by_account(channel_key, account(&saved["initiator"]).0)
            .unwrap()
            .is_none()
    );
    let initiator = handle
        .channel_owner_by_role(channel_key, Role::Initiator)
        .unwrap()
        .unwrap();
    assert_eq!(
        handle
            .channel_owner_by_account(channel_key, account(&saved["initiator"]).0)
            .unwrap()
            .unwrap()
            .id,
        initiator.id
    );
    let responder = handle
        .channel_by_role(channel_key, Role::Responder)
        .unwrap()
        .unwrap();
    let mut owners = handle
        .information
        .channel_registry
        .retained_residents()
        .unwrap();
    assert_eq!(owners.len(), 2);
    owners.retain(|owner| {
        owner.id() != responder.id && matches!(owner.status(), registry::Status::Running)
    });
    assert_eq!(owners.len(), 1);
    let owner = owners.pop().unwrap();
    assert_eq!(owner.id(), initiator.id);
    assert_eq!(owner.handle().phase(), service::Phase::Updates);
    let status = owner.handle().updates().unwrap().status();
    assert!(status.connected && status.peer_connected);
    let fixture = Fixture { node, ..fixture };
    Established {
        world: World {
            fixture,
            a,
            b,
            pending: transaction(&saved["pending"]),
            owner,
            address,
            a_token,
            b_token,
        },
        channel,
        initiator: account(&saved["initiator"]),
        responder: account(&saved["responder"]),
    }
}

pub(super) async fn preserve(
    world: Established,
    state: J,
    abi: u64,
    stage: u64,
    retired: bool,
) -> J {
    let Established {
        world,
        channel,
        initiator,
        responder,
    } = world;
    let World {
        fixture,
        a,
        b,
        pending,
        owner,
        a_token,
        b_token,
        ..
    } = world;
    let record = hex::encode(fixture.record());
    let chain_status = format!("{:?}", fixture.database().view().unwrap().status());
    let clock = fixture.clock.0.load(Ordering::Acquire);
    let saved_fixture = json!({
        "signed":api::encode(ApiType::Transaction, &fixture.signed.encode()),
        "channel":hex::encode(fixture.channel), "creation":fixture.creation, "key":hex::encode(fixture.key.0)
    });
    let status = fixture.node.handle.channels().unwrap();
    assert_eq!(status.admitted, if retired { 0 } else { 2 });
    // Keep live WebSockets and the resident handle until shutdown has joined
    // the node; dropping clients first would test a different retirement path.
    let directory = fixture.node.preserve((a, b, owner)).await;
    json!({
        "abi":abi,"stage":stage,"pid":std::process::id(),"retired":retired,"joined":true,
        "directory":directory,"channel":channel,"initiator":hex::encode(initiator.0),"responder":hex::encode(responder.0),
        "a_token":a_token,"b_token":b_token,"state":state,"record":record,"chain_status":chain_status,"clock":clock,
        "pending":api::encode(ApiType::Transaction, &pending.encode()),"fixture":saved_fixture
    })
}
