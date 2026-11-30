use super::*;
#[tokio::test]
async fn interactive_pool_commands_capture_live_tables_mutations_limits_and_replacement() {
    for kind in ["on_demand", "pow_cuckoo"] {
        let lab = Lab::new();
        let p = prepare(lab.services(kind, json!({"dev_mode":true}), Default::default()));
        let transaction = transfer(p.configured());
        let hash = api::encode(ApiType::TxHash, transaction.hash().as_ref());
        let database = p.configured().chain().database().clone();
        let mut settings = if kind == "on_demand" {
            commands(&lab)
        } else {
            cuckoo(&lab)
        };
        match &mut settings {
            node::Settings::OnDemand(s) => s.config.workers.admission.requests = 4,
            node::Settings::Cuckoo(s) => s.config.workers.admission.requests = 4,
            _ => unreachable!(),
        }
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let directory = socket::Directory::new();
        let path = directory.path();
        let server = Listener::bind(&path).unwrap().start(h.clone());
        let workers = h.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        let revision = database.pool_view().unwrap().revision();
        for (line, expected) in [
            ("", ""),
            ("unknown", "Command not understood"),
            ("admin", "Incomplete command"),
            ("exit", ""),
            ("show \"status\"", "Error executing command"),
            ("admin peers add host", "Error executing command"),
            ("show tx_pool size", "All : 0\r\n"),
            (
                "show tx_pool",
                "All         : 0\r\nNot visited : 0\r\nVisited     : 0\r\n",
            ),
        ] {
            assert_eq!(cli(&path, line, None).await, ok(expected));
        }
        assert_eq!(database.pool_view().unwrap().revision(), revision);
        let inspect = format!("show tx_pool transaction hash {hash}");
        let delete = format!("admin tx_pool delete hash {hash}");
        for line in [&inspect, &delete] {
            assert_eq!(
                cli(&path, line, None).await,
                ok("Transaction not present in the TX Pool")
            );
        }
        pool.push(transaction.clone(), ae_mempool::pool::Event::Created, false)
            .unwrap()
            .await
            .unwrap();
        assert_eq!(
            cli(&path, "show tx_pool", None).await,
            ok("All         : 1\r\nNot visited : 1\r\nVisited     : 0\r\n")
        );
        pool.candidate(1_000_000, BTreeSet::new(), Default::default())
            .unwrap()
            .await
            .unwrap();
        let info = pool
            .inspect(transaction.hash())
            .unwrap()
            .await
            .unwrap()
            .value;
        assert_eq!(
            cli(&path, &inspect, None).await,
            ok(&format!(
                "Failures : {}\r\nTTL      : {}\r\nVisited  : true\r\n",
                info.failures, info.expires
            ))
        );
        assert_eq!(
            cli(&path, "show tx_pool", None).await,
            ok("All         : 1\r\nNot visited : 0\r\nVisited     : 1\r\n")
        );
        let set = "admin tx_pool set minimum_gas_price 18446744073709551615";
        let before = pool.info().submitted;
        assert_eq!(
            cli(&path, set, Some("0")).await.text,
            "Admin request timed out before submission\n"
        );
        assert_eq!(pool.info().submitted, before);
        assert_eq!(cli(&path, set, None).await, ok("Gas price updated"));
        assert_eq!(
            cli(&path, "show tx_pool miner_gas_price", None).await,
            ok("Expected minumum gas_price : 18446744073709551615\r\n")
        );
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(pool.policy_settings(1024).unwrap().await.unwrap());
        }
        assert_eq!(
            cli(&path, "show tx_pool miner_gas_price", None).await.text,
            "Transaction pool request limit reached\n"
        );
        assert_eq!(
            cli(&path, "unknown", None).await,
            ok("Command not understood")
        );
        assert_eq!(
            cli(&path, "show tx_pool size", None).await,
            ok("All : 1\r\n")
        );
        drop(held);
        assert_eq!(pool.account_query_usage(), (0, 0));
        let production = h.pow().unwrap().status().production_starts;
        workers
            .restart(
                workers::Child::Admission,
                workers.status().admission_generation,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        after_admission_restart(&mut h, production).await;
        assert!(pool.inspection().is_err());
        assert_eq!(
            cli(&path, "show tx_pool miner_gas_price", None).await,
            ok("Expected minumum gas_price : 18446744073709551615\r\n")
        );
        assert_eq!(
            cli(&path, &delete, None).await,
            ok("Tx deleted from the pool")
        );
        assert_eq!(
            cli(&path, "show tx_pool size", None).await,
            ok("All : 0\r\n")
        );
        assert_eq!(
            cli(&path, &delete, None).await,
            ok("Transaction not present in the TX Pool")
        );
        let exit = within(running.shutdown()).await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
        assert_eq!(
            cli(&path, "unknown", None).await,
            ok("Command not understood")
        );
        assert_eq!(cli(&path, "exit", None).await, ok(""));
        assert_eq!(
            cli(&path, "show tx_pool size", None).await.text,
            "CLI service unavailable\n"
        );
        within(server.join()).await.unwrap();
    }
}
