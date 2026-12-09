use super::staging::{stage, stop};
use super::*;
use ae_node::{application, configuration::Configuration};
use ae_p2p::{
    connection_policy::{Error as PolicyError, Source, Timeout},
    noise, runtime as net,
};

async fn launch(plan: &application::Plan) -> application::Running {
    let mut running = plan.clone().open().unwrap().launch().unwrap();
    running.start_http().await.unwrap();
    running
}
fn patch(running: &application::Running, value: Value) {
    running
        .storage()
        .configuration()
        .update(
            Configuration::from_value(value).unwrap(),
            false,
            None,
            || true,
        )
        .unwrap();
}
async fn connect(
    running: &application::Running,
) -> (net::Client, net::Events, tokio::task::JoinHandle<net::Exit>) {
    let handle = running.handle();
    let identity = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .keys
        .unwrap()
        .current()
        .unwrap()
        .peer_identity()
        .unwrap()
        .await
        .unwrap();
    let generation = handle
        .pow()
        .unwrap()
        .connections()
        .unwrap()
        .current()
        .unwrap();
    let binding = running
        .storage()
        .database()
        .view()
        .unwrap()
        .identity()
        .clone();
    let network = noise::Network::new(1, binding.genesis, &binding.network).unwrap();
    let socket = tokio::net::TcpStream::connect(generation.network.status().listening.unwrap())
        .await
        .unwrap();
    let (client, events, driver) = net::establish(
        socket,
        &noise::Identity::from_secret([98; 32]),
        &network,
        noise::Role::Initiator(identity.public_key()),
        Default::default(),
    )
    .await
    .unwrap();
    (client, events, tokio::spawn(driver.run()))
}

#[tokio::test]
async fn live_connection_policy_reaches_running_sockets_without_replacing_identity_or_generation() {
    for kind in ["on_demand", "pow_cuckoo"] {
        let lab = Lab::new(kind, true);
        let mut config = lab.config();
        config["sync"]["first_ping_timeout"] = json!(10000);
        lab.write("node.json", &config);
        let running = launch(&stage(&lab).unwrap()).await;
        let source = running.storage().configuration();
        let connection = running.handle().pow().unwrap().connections().unwrap();
        let number = connection.current().unwrap().number;
        let before = running.storage().database().view().unwrap().status();
        let (old, _events, old_task) = connect(&running).await;
        // Ensure the server has consumed FirstPing, by sending a pre-ping request.
        let request = ae_p2p::message::Message::new(
            ae_p2p::message::Kind::GetNodeInfo,
            1,
            Default::default(),
            Default::default(),
        )
        .unwrap();
        old.request(&request, None).unwrap().await.unwrap();
        patch(
            &running,
            json!({"sync":{"first_ping_timeout":50,"close_timeout":0,"gossiped_peers_count":2,"ping":{"peer_percentage":70}}}),
        );
        assert_eq!(
            source.timeout(Timeout::FirstPing),
            Ok(Duration::from_millis(50))
        );
        assert_eq!(source.share().unwrap(), 2.into());
        assert_eq!(source.connected_percent(), Ok(70));
        let (new, _new_events, task) = connect(&running).await;
        assert_eq!(new.peer(), old.peer());
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert!(new.is_closed());
        assert!(
            !old.is_closed(),
            "already armed first-ping deadline must remain unchanged"
        );
        patch(&running, serde_json::from_str("{\"sync\":{\"connect_timeout\":-1,\"noise_hs_timeout\":1208925819614629174706176}}").unwrap());
        assert_eq!(source.timeout(Timeout::Connect), Err(PolicyError::Value));
        assert_eq!(source.timeout(Timeout::Handshake), Err(PolicyError::Value));
        // Unused invalid settings do not disturb an established connection.
        old.request(&request, None).unwrap().await.unwrap();
        assert_eq!(connection.current().unwrap().number, number);
        assert_eq!(
            running.storage().database().view().unwrap().status(),
            before
        );
        old.shutdown();
        old_task.await.unwrap();
        stop(running).await;
        assert_eq!(
            source.timeout(Timeout::Close),
            Err(PolicyError::Unavailable)
        );
    }
}

#[tokio::test]
async fn connection_policy_file_changes_rollback_and_rebind_preserve_live_overrides() {
    for persist in [false, true] {
        for changed in [false, true] {
            let lab = Lab::new("pow_cuckoo", true);
            let mut config = lab.config();
            config["chain"]["persist"] = json!(persist);
            config["sync"]["close_timeout"] = json!(100);
            config["sync"]["log_peer_connection_count_interval"] = json!(123456);
            lab.write("node.json", &config);
            let original = stage(&lab).unwrap();
            let running = launch(&original).await;
            let storage = running.storage().clone();
            let source = storage.configuration();
            patch(
                &running,
                json!({"sync":{"log_peer_connection_count_interval":234567,"close_timeout":0,"connect_timeout":23,"first_ping_timeout":29,"noise_hs_timeout":31,"gossiped_peers_count":7,"ping":{"peer_percentage":42}}}),
            );
            let mut guard = source.begin_transition().unwrap();
            config["mempool"] = json!({"tx_ttl":40});
            if changed {
                config["sync"]
                    .as_object_mut()
                    .unwrap()
                    .remove("close_timeout");
                config["sync"]
                    .as_object_mut()
                    .unwrap()
                    .remove("log_peer_connection_count_interval");
            }
            lab.write("node.json", &config);
            let candidate = stage(&lab).unwrap();
            let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
            stop(running).await;
            let mut running = bound.activate().unwrap().launch().unwrap();
            running.start_http().await.unwrap();
            assert_eq!(source.timeout(Timeout::Close), Ok(Duration::ZERO));
            assert_eq!(
                source.timeout(Timeout::PeerCount),
                Ok(Duration::from_millis(234567))
            );
            running
                .apply_reload(&original, &candidate, &mut guard)
                .await
                .unwrap();
            assert_eq!(
                source.timeout(Timeout::Close),
                Ok(Duration::from_millis(if changed { 3000 } else { 0 }))
            );
            assert_eq!(
                source.timeout(Timeout::Connect),
                Ok(Duration::from_millis(23))
            );
            assert_eq!(
                source.timeout(Timeout::FirstPing),
                Ok(Duration::from_millis(29))
            );
            assert_eq!(
                source.timeout(Timeout::Handshake),
                Ok(Duration::from_millis(31))
            );
            assert_eq!(source.share().unwrap(), 7.into());
            assert_eq!(
                source.timeout(Timeout::PeerCount),
                Ok(Duration::from_millis(if changed { 300000 } else { 234567 }))
            );
            assert_eq!(source.connected_percent(), Ok(42));
            stop(running).await;
            guard.prepare_rollback().unwrap();
            assert_eq!(source.timeout(Timeout::Close), Ok(Duration::ZERO));
            assert_eq!(
                source.timeout(Timeout::PeerCount),
                Ok(Duration::from_millis(234567))
            );
            let mut recovered = original
                .clone()
                .bind_reload(&storage, &guard)
                .unwrap()
                .activate()
                .unwrap()
                .launch()
                .unwrap();
            recovered.start_http().await.unwrap();
            recovered.recover_reload(&mut guard).await.unwrap();
            guard.commit().unwrap();
            stop(recovered).await;
            let mut rebound = original
                .clone()
                .bind(&storage)
                .unwrap()
                .activate()
                .unwrap()
                .launch()
                .unwrap();
            rebound.start_http().await.unwrap();
            assert_eq!(source.timeout(Timeout::Close), Ok(Duration::ZERO));
            assert_eq!(
                source.timeout(Timeout::PeerCount),
                Ok(Duration::from_millis(234567))
            );
            assert_eq!(source.share().unwrap(), 7.into());
            assert_eq!(source.connected_percent(), Ok(42));
            stop(rebound).await;
            drop(storage);
            assert_eq!(source.share(), Err(PolicyError::Unavailable));
        }
    }
}

#[tokio::test]
async fn configured_peer_count_timer_consumes_updates_without_restarting_connections() {
    for kind in ["on_demand", "pow_cuckoo"] {
        let lab = Lab::new(kind, true);
        let mut config = lab.config();
        config["sync"]["log_peer_connection_count_interval"] = json!(1000);
        lab.write("node.json", &config);
        let running = launch(&stage(&lab).unwrap()).await;
        let connection = running.handle().pow().unwrap().connections().unwrap();
        let generation = connection.current().unwrap();
        let mut observer = generation.observer.clone();
        let before = observer.status().peer_count_samples;
        patch(
            &running,
            json!({"sync":{"log_peer_connection_count_interval":0}}),
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while observer.status().peer_count_samples < before + 3 {
                observer.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(connection.current().unwrap().number, generation.number);
        assert_eq!(observer.status().peer_count_errors, 0);
        assert_eq!(
            running
                .storage()
                .configuration()
                .timeout(Timeout::PeerCount),
            Ok(Duration::ZERO)
        );
        stop(running).await;
    }
}

#[path = "connection_configuration/operator.rs"]
mod operator;

#[path = "connection_configuration/infinity.rs"]
mod infinity;
