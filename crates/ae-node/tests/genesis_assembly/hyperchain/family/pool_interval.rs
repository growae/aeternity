use super::*;
use ae_node::{application::Plan, configuration::application_input::Snapshot};
use ae_sync::pool::interval::ReadError;
use std::collections::BTreeMap;
#[tokio::test]
async fn captured_pool_interval_reaches_initial_hyperchain_without_an_eager_callback() {
    let parent = Parent::start();
    let lab = Hc::new(8, json!({"dev_mode":false,"offline_mode":false}), &parent);
    let (config, options) = application_inputs(&lab, false);
    let config = config
        .update(
            Configuration::from_value(json!({"sync":{"max_outbound":0}})).unwrap(),
            false,
        )
        .unwrap()
        .into_configuration();
    let path=lab.temp.write("interval.config",r#"[{aecore,[{sync_max_tcp_probes,0},{mempool_sync_interval,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}]}]."#);
    let snapshot = Snapshot::capture(&[path], &lab.temp.0, &lab.temp.0, &BTreeMap::new()).unwrap();
    let mut context = lab.temp.context();
    snapshot.apply(&mut context).unwrap();
    let plan = Plan::load(&config, Arc::new(context), &lab.profile, options).unwrap();
    let mut running = plan.open().unwrap().launch().unwrap();
    let servers = tokio::time::timeout(Duration::from_secs(20), running.start_http())
        .await
        .unwrap()
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    let connection = handle.hyperchain().unwrap().connections().unwrap();
    assert!(
        connection
            .current()
            .unwrap()
            .network
            .peers()
            .status()
            .interval_source
    );
    assert_eq!(
        connection
            .current()
            .unwrap()
            .network
            .peers()
            .status()
            .counts
            .interval_reads,
        0
    );
    assert_eq!(connection.status().restart_attempts, 0);
    let source = running.storage().configuration();
    assert_eq!(source.pool_interval().read(), Err(ReadError::Expansion));
    source
        .update(
            Configuration::from_value(json!({"mempool":{"sync_interval":0}})).unwrap(),
            false,
            None,
            || true,
        )
        .unwrap();
    assert_eq!(source.pool_interval().read().unwrap().millis(), 0);
    let exit = tokio::time::timeout(Duration::from_secs(20), running.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined && !exit.status().running);
    assert!(connection.status().joined);
    assert!(servers.iter().all(|s| s.status().joined));
}
