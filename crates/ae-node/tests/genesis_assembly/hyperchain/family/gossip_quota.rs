use super::*;
use ae_node::{application::Plan, configuration::application_input::Snapshot};
use ae_sync::quota::{ReadError, Source};
use std::collections::BTreeMap;
#[tokio::test]
async fn captured_gossip_quota_reaches_initial_hyperchain_without_an_eager_callback() {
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
    let path=lab.temp.write("quota.config",r#"[{aecore,[{sync_max_tcp_probes,0},{sync_max_gossip,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}]}]."#);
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
    assert!(connection.current().unwrap().gossip.status().quota_source);
    assert_eq!(connection.status().restart_attempts, 0);
    let source = running.storage().configuration();
    assert_eq!(source.read(), Err(ReadError::Expansion));
    source
        .update(
            Configuration::from_value(json!({"sync":{"max_gossip":0}})).unwrap(),
            false,
            None,
            || true,
        )
        .unwrap();
    assert!(source.read().unwrap().is_legacy_zero());
    let exit = tokio::time::timeout(Duration::from_secs(20), running.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined && !exit.status().running);
    assert!(connection.status().joined);
    assert!(servers.iter().all(|s| s.status().joined));
}
