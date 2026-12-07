use super::*;
use ae_node::application::{self, Plan};
use ae_p2p::{
    connection_policy::{Error as PolicyError, Source, Timeout},
    noise,
    registry::{Command, Outcome},
    runtime as net,
};
use ae_sync::{observe, runtime::connection};
use std::future::Future;

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .unwrap()
}
fn plan(lab: &Hc, persist: bool, sync: Value, unblock: i32) -> Plan {
    let (config, options) = application_inputs(lab, persist);
    let config = config
        .update(
            Configuration::from_value(json!({"sync":sync})).unwrap(),
            false,
        )
        .unwrap()
        .into_configuration();
    let mut context = lab.temp.context();
    context
        .set(
            "aecore".into(),
            "peer_unblock_interval".into(),
            json!(unblock),
        )
        .unwrap();
    Plan::load(&config, Arc::new(context), &lab.profile, options).unwrap()
}
async fn start(prepared: application::Prepared) -> application::Running {
    let mut running = prepared.launch().unwrap();
    within(running.start_http()).await.unwrap();
    assert!(running.handle().status().ready);
    running
}
async fn stop(running: application::Running) {
    let exit = within(running.shutdown()).await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
}
fn patch(running: &application::Running, sync: Value) {
    running
        .storage()
        .configuration()
        .update(
            Configuration::from_value(json!({"sync":sync})).unwrap(),
            false,
            None,
            || true,
        )
        .unwrap();
}
async fn identity(running: &application::Running) -> Arc<noise::Identity> {
    within(
        running
            .handle()
            .hyperchain()
            .unwrap()
            .workers()
            .unwrap()
            .bindings()
            .keys
            .unwrap()
            .current()
            .unwrap()
            .peer_identity()
            .unwrap(),
    )
    .await
    .unwrap()
}
async fn connect(
    running: &application::Running,
    secret: u8,
) -> Result<(net::Client, net::Events, tokio::task::JoinHandle<net::Exit>), net::Error> {
    let generation = running.handle().connections().unwrap().current().unwrap();
    let identity = identity(running).await;
    let binding = running
        .storage()
        .database()
        .view()
        .unwrap()
        .identity()
        .clone();
    let network = noise::Network::new(1, binding.genesis, &binding.network).unwrap();
    let stream = within(tokio::net::TcpStream::connect(
        generation.network.status().listening.unwrap(),
    ))
    .await
    .unwrap();
    let (client, events, driver) = within(net::establish(
        stream,
        &noise::Identity::from_secret([secret; 32]),
        &network,
        noise::Role::Initiator(identity.public_key()),
        Default::default(),
    ))
    .await?;
    Ok((client, events, tokio::spawn(driver.run())))
}
async fn samples(observer: &mut observe::Handle, minimum: u64) {
    within(async {
        while observer.status().peer_count_samples < minimum {
            assert!(observer.status().running, "{:?}", observer.status());
            observer.changed().await.unwrap();
        }
    })
    .await;
}
async fn fast_samples(observer: &mut observe::Handle) {
    // The first callback may still use an already-armed 500 ms deadline.
    let first = observer.status().peer_count_samples + 1;
    samples(observer, first).await;
    let next = observer.status().peer_count_samples + 2;
    // Two more callbacks cannot fit this window if the old 500 ms policy
    // was captured once at startup instead of read again after each record.
    tokio::time::timeout(Duration::from_millis(400), samples(observer, next))
        .await
        .unwrap();
}
async fn replacement(handle: &mut connection::Handle, old: u64) -> connection::Generation {
    within(async {
        loop {
            if handle.status().ready
                && let Some(generation) = handle.current()
                && generation.number > old
            {
                break generation;
            }
            handle.changed().await.unwrap();
        }
    })
    .await
}
async fn blocked(network: &ae_sync::network::Handle, expected: bool) {
    let id = ae_types::PeerPublicKey([97; 32]);
    within(
        network
            .command(Command::BlockAddress(ae_p2p::address::Address {
                id,
                host: "127.0.0.1".into(),
                port: Some(3015.into()),
            }))
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    assert_eq!(
        within(network.command(Command::IsBlocked(id)).unwrap().wait())
            .await
            .unwrap(),
        Outcome::Bool(expected)
    );
    within(network.command(Command::Unblock(id)).unwrap().wait())
        .await
        .unwrap();
}

#[tokio::test]
async fn configured_hyperchain_consumes_live_connection_and_log_policy_across_replacement() {
    let parent = Parent::start();
    for persist in [false, true] {
        let lab = Hc::new(8, json!({}), &parent);
        let original = plan(
            &lab,
            persist,
            json!({"first_ping_timeout":10000,"log_peer_connection_count_interval":500,"max_outbound":0}),
            900000,
        );
        let running = start(original.open().unwrap()).await;
        let source = running.storage().configuration();
        let before = running.storage().database().view().unwrap().status();
        let key = identity(&running).await.public_key();
        let bindings = running
            .handle()
            .hyperchain()
            .unwrap()
            .workers()
            .unwrap()
            .bindings();
        let admission = bindings.admission.current().unwrap().client;
        let mut connections = running.handle().connections().unwrap();
        let old = connections.current().unwrap();
        let mut observer = old.observer.clone();
        let first = observer.status().peer_count_samples + 1;
        samples(&mut observer, first).await;
        let (client, _events, driver) = connect(&running, 111).await.unwrap();
        let request = ae_p2p::message::Message::new(
            ae_p2p::message::Kind::GetNodeInfo,
            1,
            Default::default(),
            Default::default(),
        )
        .unwrap();
        within(client.request(&request, None).unwrap())
            .await
            .unwrap();
        patch(
            &running,
            json!({"first_ping_timeout":50,"log_peer_connection_count_interval":0,"max_inbound":23,"gossiped_peers_count":7,"ping":{"peer_percentage":40}}),
        );
        let (short, _events, short_driver) = connect(&running, 112).await.unwrap();
        within(short_driver).await.unwrap();
        assert!(short.is_closed() && !client.is_closed());
        fast_samples(&mut observer).await;
        assert_eq!(connections.current().unwrap().number, old.number);
        assert_eq!(
            within(old.network.metrics().unwrap().wait())
                .await
                .unwrap()
                .maximum_inbound,
            23
        );
        assert_eq!(source.share().unwrap(), 7.into());
        assert_eq!(source.connected_percent(), Ok(40));
        patch(&running, json!({"noise_hs_timeout":-1}));
        assert!(connect(&running, 113).await.is_err());
        within(client.request(&request, None).unwrap())
            .await
            .unwrap();
        assert_eq!(connections.current().unwrap().number, old.number);
        patch(
            &running,
            json!({"noise_hs_timeout":5000,"log_peer_connection_count_interval":30}),
        );
        client.shutdown();
        within(driver).await.unwrap();
        old.peer.shutdown();
        let next = replacement(&mut connections, old.number).await;
        let mut observer = next.observer.clone();
        samples(&mut observer, 2).await;
        assert_eq!(
            within(next.network.metrics().unwrap().wait())
                .await
                .unwrap()
                .maximum_inbound,
            23
        );
        assert_eq!(identity(&running).await.public_key(), key);
        assert!(admission.info().running);
        let (client, _events, driver) = connect(&running, 114).await.unwrap();
        within(driver).await.unwrap();
        assert!(client.is_closed());
        assert_eq!(
            running.storage().database().view().unwrap().status(),
            before
        );
        stop(running).await;
        assert_eq!(
            source.timeout(Timeout::PeerCount),
            Err(PolicyError::Unavailable)
        );
    }
}

#[tokio::test]
async fn configured_hyperchain_reload_rollback_and_rebind_preserve_live_peer_sources() {
    let parent = Parent::start();
    for persist in [false, true] {
        let lab = Hc::new(8, json!({}), &parent);
        let original = plan(
            &lab,
            persist,
            json!({"first_ping_timeout":9000,"log_peer_connection_count_interval":500,"max_outbound":0}),
            900000,
        );
        let running = start(original.clone().open().unwrap()).await;
        let storage = running.storage().clone();
        let source = storage.configuration();
        let key = identity(&running).await.public_key();
        let before = storage.database().view().unwrap().status();
        patch(
            &running,
            json!({"first_ping_timeout":50,"log_peer_connection_count_interval":500,"gossiped_peers_count":7}),
        );
        let candidate = plan(
            &lab,
            persist,
            json!({"first_ping_timeout":9000,"log_peer_connection_count_interval":10,"max_outbound":0}),
            -1,
        );
        let mut transition = source.begin_transition().unwrap();
        let bound = candidate
            .clone()
            .bind_reload(&storage, &transition)
            .unwrap();
        stop(running).await;
        let running = start(bound.activate().unwrap()).await;
        assert_eq!(
            source.timeout(Timeout::PeerCount),
            Ok(Duration::from_millis(500))
        );
        within(running.apply_reload(&original, &candidate, &mut transition))
            .await
            .unwrap();
        assert_eq!(
            source.timeout(Timeout::PeerCount),
            Ok(Duration::from_millis(10))
        );
        assert_eq!(
            source.timeout(Timeout::FirstPing),
            Ok(Duration::from_millis(50))
        );
        assert_eq!(source.share().unwrap(), 7.into());
        let generation = running.handle().connections().unwrap().current().unwrap();
        blocked(&generation.network, false).await;
        let mut observer = generation.observer;
        fast_samples(&mut observer).await;
        let (client, _events, driver) = connect(&running, 115).await.unwrap();
        within(driver).await.unwrap();
        assert!(client.is_closed());
        stop(running).await;
        transition.prepare_rollback().unwrap();
        let running = start(
            original
                .clone()
                .bind_reload(&storage, &transition)
                .unwrap()
                .activate()
                .unwrap(),
        )
        .await;
        within(running.recover_reload(&mut transition))
            .await
            .unwrap();
        transition.commit().unwrap();
        assert_eq!(
            source.timeout(Timeout::PeerCount),
            Ok(Duration::from_millis(500))
        );
        let generation = running.handle().connections().unwrap().current().unwrap();
        blocked(&generation.network, true).await;
        stop(running).await;
        let running = start(original.bind(&storage).unwrap().activate().unwrap()).await;
        assert_eq!(
            source.timeout(Timeout::PeerCount),
            Ok(Duration::from_millis(500))
        );
        assert_eq!(
            source.timeout(Timeout::FirstPing),
            Ok(Duration::from_millis(50))
        );
        assert_eq!(source.share().unwrap(), 7.into());
        let mut observer = running
            .handle()
            .connections()
            .unwrap()
            .current()
            .unwrap()
            .observer;
        samples(&mut observer, 2).await;
        assert_eq!(identity(&running).await.public_key(), key);
        assert_eq!(storage.database().view().unwrap().status(), before);
        stop(running).await;
        drop(storage);
        assert_eq!(
            source.timeout(Timeout::PeerCount),
            Err(PolicyError::Unavailable)
        );
    }
}

#[tokio::test]
async fn configured_hyperchain_disabled_modes_retain_policy_until_network_activation() {
    let parent = Parent::start();
    for persist in [false, true] {
        for mode in [
            json!({"dev_mode":false,"offline_mode":true}),
            json!({"offline_mode":true}),
            json!({"maintenance_mode":true}),
        ] {
            let lab = Hc::new(8, mode, &parent);
            let original = plan(&lab, persist, json!({"max_outbound":0}), 900000);
            let running = start(original.open().unwrap()).await;
            let storage = running.storage().clone();
            let source = storage.configuration();
            let key = identity(&running).await.public_key();
            let before = storage.database().view().unwrap().status();
            assert!(running.handle().connections().is_none());
            assert!(
                running
                    .handle()
                    .hyperchain()
                    .unwrap()
                    .status()
                    .connections
                    .is_none()
            );
            // These fields are unused while the mode excludes networking.
            patch(
                &running,
                json!({"noise_hs_timeout":-1,"log_peer_connection_count_interval":-1,"first_ping_timeout":50,"gossiped_peers_count":7}),
            );
            within(running.settle_configuration()).await.unwrap();
            assert_eq!(source.timeout(Timeout::PeerCount), Err(PolicyError::Value));
            assert_eq!(source.timeout(Timeout::Handshake), Err(PolicyError::Value));
            assert!(running.handle().status().ready && running.handle().connections().is_none());
            patch(&running, json!({"log_peer_connection_count_interval":30}));
            let (configuration, options) = application_inputs(&lab, persist);
            let mut raw = configuration.user_map().clone();
            raw["system"] = json!({});
            raw["sync"]["max_outbound"] = json!(0);
            let candidate = Plan::load(
                &Configuration::from_value(raw).unwrap(),
                Arc::new(lab.temp.context()),
                &lab.profile,
                options,
            )
            .unwrap();
            let bound = candidate.bind(&storage).unwrap();
            stop(running).await;
            let running = start(bound.activate().unwrap()).await;
            let generation = running.handle().connections().unwrap().current().unwrap();
            let mut observer = generation.observer;
            samples(&mut observer, 2).await;
            assert_eq!(
                source.timeout(Timeout::PeerCount),
                Ok(Duration::from_millis(30))
            );
            assert_eq!(source.timeout(Timeout::Handshake), Err(PolicyError::Value));
            assert!(connect(&running, 116).await.is_err());
            patch(&running, json!({"noise_hs_timeout":5000}));
            let (client, _events, driver) = connect(&running, 117).await.unwrap();
            within(driver).await.unwrap();
            assert!(client.is_closed());
            assert_eq!(source.share().unwrap(), 7.into());
            assert_eq!(identity(&running).await.public_key(), key);
            assert_eq!(storage.database().view().unwrap().status(), before);
            stop(running).await;
            drop(storage);
            assert_eq!(
                source.timeout(Timeout::PeerCount),
                Err(PolicyError::Unavailable)
            );
        }
    }
}
