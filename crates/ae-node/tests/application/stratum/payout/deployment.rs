use super::*;
use ae_node::stratum::deploy::{Error, deploy_payout_contract};

fn pool(app: &App) -> ae_storage::pool::worker::Client {
    app.handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client
}

pub(super) fn submit(
    app: &App,
    key: &ae_crypto::Ed25519SecretKey,
) -> ae_stratum::deploy::Deployment {
    let pending =
        deploy_payout_contract(&app.database, &pool(app), key, Duration::from_secs(5)).unwrap();
    let receipt = pending
        .admission
        .wait_timeout(Duration::from_secs(5))
        .unwrap();
    assert_eq!(
        receipt.outcome,
        ae_mempool::pool::PushOutcome::Accepted {
            hash: pending.deployment.transaction.hash(),
            inserted: true,
            event: ae_mempool::pool::Event::Created,
        }
    );
    pending.deployment
}

#[test]
fn payout_deployment_operator_uses_selected_nonce_policy_and_real_admission() {
    let lab = Lab::new("pow_cuckoo", true);
    let key = ae_crypto::Ed25519SecretKey::from_seed(&[7; 32]);
    let caller = api::encode(api::ApiType::AccountPubkey, &key.public_key().0);
    lab.write("alloc.json", &json!({caller.clone():serde_json::from_str::<Value>("1000000000000000000000000000").unwrap()}));
    let mut cfg = lab.config();
    cfg["chain"]["hard_forks"] = json!({"1":0,"3":1});
    cfg["mining"]["cuckoo"]["edge_bits"] = json!(15);
    cfg["mining"]["autostart"] = json!(true);
    cfg["mining"]["micro_block_cycle"] = json!(100);
    cfg["mining"]["min_miner_gas_price"] = json!(2_000_000_000u64);
    lab.write("node.json", &cfg);
    let remote = peer_key(&lab);
    let app = App::start(&lab, None);
    assert!(matches!(
        deploy_payout_contract(
            &app.database,
            &pool(&app),
            &ae_crypto::Ed25519SecretKey::from_seed(&[9; 32]),
            Duration::from_secs(5)
        ),
        Err(Error::Account(ae_chain::account::Error::AccountNotFound))
    ));
    let peer = advance(&app, remote);
    let mut contracts = Vec::new();
    for nonce in [1u64, 2] {
        let deployed = submit(&app, &key);
        let tx = deployed.transaction.transaction();
        assert_eq!(tx.nonce(), &nonce.into());
        assert_eq!(tx.gas_price(), &2_000_000_000u64.into());
        assert_eq!(tx.fee(), &2_800_000_000_000_000u64.into());
        assert_eq!(
            included(&app, deployed.transaction.hash())["block_height"],
            1
        );
        let response = read(
            app.address(),
            &format!(
                "/v3/contracts/{}",
                api::encode(api::ApiType::ContractPubkey, &deployed.contract.0)
            ),
        );
        assert_eq!(response["owner_id"], caller);
        contracts.push(deployed.contract);
    }
    assert_ne!(contracts[0], contracts[1]);

    let other = Lab::new("pow_cuckoo", true);
    other.write("alloc.json", &json!({caller:1000000000000000000u64}));
    let mut cfg = other.config();
    cfg["mempool"] = json!({"nonce_offset":0});
    other.write("node.json", &cfg);
    let second = App::start(&other, None);
    assert!(matches!(
        deploy_payout_contract(&second.database, &pool(&app), &key, Duration::from_secs(5)),
        Err(Error::Binding)
    ));
    let client = pool(&second);
    let pending =
        deploy_payout_contract(&second.database, &client, &key, Duration::from_secs(5)).unwrap();
    assert_eq!(
        pending.admission.wait_timeout(Duration::from_secs(5)),
        Err(ae_storage::pool::worker::Error::Service(
            ae_storage::pool::Failure::Policy(ae_mempool::pool::Error::NonceTooHigh)
        ))
    );
    assert_eq!(
        client
            .inspection()
            .unwrap()
            .wait_timeout(Duration::from_secs(5))
            .unwrap()
            .active,
        0
    );
    let database = second.database.clone();
    drop(second);
    assert!(matches!(
        deploy_payout_contract(&database, &client, &key, Duration::from_secs(5)),
        Err(Error::Pool(ae_storage::pool::worker::Error::Stopped))
    ));
    drop(peer);
}
