use super::*;

#[tokio::test]
async fn admin_gas_price_changes_admission_without_rewriting_pending_and_survives_owner_changes() {
    for kind in ["on_demand", "pow_cuckoo"] {
        let lab = Lab::new();
        let p = prepare(lab.services(kind, json!({"dev_mode":true}), Default::default()));
        let db = p.configured().chain().database().clone();
        let first = transfer(p.configured());
        let next = transfer_with_nonce(p.configured(), 2);
        let third = transfer_with_nonce(p.configured(), 3);
        let encoded = api::encode(ApiType::Transaction, &next.encode());
        let settings = if kind == "on_demand" {
            commands(&lab)
        } else {
            cuckoo(&lab)
        };
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let directory = socket::Directory::new();
        let path = directory.path();
        let server = Listener::bind(&path).unwrap().start(h.clone());
        let workers = h.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        pool.push(first.clone(), ae_mempool::pool::Event::Created, false)
            .unwrap()
            .await
            .unwrap();
        let inspection = pool.inspect(first.hash()).unwrap().await.unwrap().value;
        let before = db.pool_view().unwrap().revision();
        let chain = db.view().unwrap().status();
        assert_eq!(
            read(&path, &["miner_gas_price", "set", "1000000000000"]).await,
            ok("Updated to 1000000000000\n")
        );
        assert_eq!(db.pool_view().unwrap().revision(), before);
        assert_eq!(db.view().unwrap().status(), chain);
        assert_eq!(
            pool.inspect(first.hash()).unwrap().await.unwrap().value,
            inspection
        );
        assert_eq!(read(&path, &["size"]).await, ok("1"));
        // Native selection also samples the live price, classifying this
        // already-pooled transaction as invalid without spending candidate gas.
        let candidate = pool
            .candidate(1_000_000, BTreeSet::new(), Default::default())
            .unwrap()
            .await
            .unwrap();
        assert_eq!(candidate.gas_left, 1_000_000);
        assert_eq!(candidate.transactions.len(), 1);
        assert_eq!(
            read(&path, &["push", &encoded]).await.text,
            "Transaction push failed: too_low_gas_price_for_miner\n"
        );
        assert_eq!(
            read(&path, &["push", &encoded, "--force"]).await,
            ok("The transaction is being put in the pool.\n")
        );
        let before = pool.info().submitted;
        assert_eq!(
            read(&path, &["miner_gas_price", "set", "1000000", "-t", "0"])
                .await
                .text,
            "Admin request timed out before submission\n"
        );
        assert_eq!(pool.info().submitted, before);
        assert_eq!(
            read(&path, &["miner_gas_price", "get"]).await,
            ok("1000000000000")
        );
        pool.recover(Default::default()).unwrap().await.unwrap();
        assert_eq!(
            read(&path, &["miner_gas_price", "get"]).await,
            ok("1000000000000")
        );
        let production = h.pow().unwrap().status().production_starts;
        workers
            .restart(
                ae_sync::runtime::workers::Child::Admission,
                workers.status().admission_generation,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        after_admission_restart(&mut h, production).await;
        assert!(pool.bounded_miner_gas_price(1024).is_err());
        assert_eq!(
            read(&path, &["miner_gas_price", "get"]).await,
            ok("1000000000000")
        );
        let current = workers.bindings().admission.current().unwrap().client;
        assert_eq!(
            current
                .policy_settings(1024)
                .unwrap()
                .await
                .unwrap()
                .value
                .minimum_miner_gas_price,
            1_000_000_000_000u64.into()
        );
        let a = ["miner_gas_price", "set", "2000000"];
        let b = ["miner_gas_price", "set", "3000000"];
        let (left, right) = tokio::join!(read(&path, &a), read(&path, &b));
        assert_eq!(left, ok("Updated to 2000000\n"));
        assert_eq!(right, ok("Updated to 3000000\n"));
        assert!(matches!(
            read(&path, &["miner_gas_price", "get"]).await.text.as_str(),
            "2000000" | "3000000"
        ));
        assert_eq!(
            read(
                &path,
                &["push", &api::encode(ApiType::Transaction, &third.encode())]
            )
            .await,
            ok("The transaction is being put in the pool.\n")
        );
        server.stop_accepting();
        let exit = within(running.shutdown()).await.unwrap();
        within(server.join()).await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
    }
}
