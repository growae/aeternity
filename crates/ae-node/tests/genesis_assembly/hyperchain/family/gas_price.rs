use super::*;
use ae_node::admin::{Arguments, Listener, execute};
#[path = "../../../common/admin_socket.rs"]
mod socket;

#[tokio::test]
async fn gas_price_admin_and_http_share_hyperchain_producer_owned_admission() {
    let parent = Parent::start();
    let lab = Hc::new(8, json!({"dev_mode":true}), &parent);
    let p = prepare(&lab, Default::default());
    let clock = Clock::new();
    let s = settings(&lab, &p, Arc::new(move |_| Ok(clock.clone())));
    let mut running = p.launch(s, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let workers = h.hyperchain().unwrap().workers().unwrap();
    assert!(workers.status().borrowed_producer);
    let pool = workers.bindings().admission.current().unwrap().client;
    let directory = socket::Directory::new();
    let path = directory.path();
    let admin = Listener::bind(&path).unwrap().start(h.clone());
    let args = Arguments::parse([
        "--socket".into(),
        path.into_os_string(),
        "tx_pool".into(),
        "miner_gas_price".into(),
        "set".into(),
        "1234567890".into(),
    ])
    .unwrap();
    let result = execute(args).await.unwrap();
    assert!(result.success);
    assert_eq!(result.text, "Updated to 1234567890\n");
    let http = http_checks::start(&mut running).await;
    assert_eq!(
        http_checks::block_get(&http, "/v3/node-settings").await.1["min_miner_gas_price"],
        "1234567890"
    );
    pool.recover(ae_storage::pool::Config {
        consensus: ConsensusType::Pos,
        ..Default::default()
    })
    .unwrap()
    .await
    .unwrap();
    assert_eq!(
        pool.bounded_miner_gas_price(1024)
            .unwrap()
            .await
            .unwrap()
            .value,
        1_234_567_890u64.into()
    );
    assert_eq!(
        http_checks::block_get(&http, "/v3/node-settings").await.1["min_miner_gas_price"],
        "1234567890"
    );
    admin.stop_accepting();
    let exit = running.shutdown().await.unwrap();
    admin.join().await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
    http_checks::joined(&http).await;
}
