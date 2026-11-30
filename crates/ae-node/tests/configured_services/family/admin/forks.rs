use super::*;

async fn query(path: &Path, options: &[&str]) -> Response {
    let args = [
        OsString::from("--socket"),
        path.as_os_str().to_owned(),
        OsString::from("forks"),
    ]
    .into_iter()
    .chain(options.iter().map(OsString::from));
    within(execute(Arguments::parse(args).unwrap()))
        .await
        .unwrap()
}
async fn empty(path: &Path, top: u64) {
    let response = within(async {
        loop {
            let response = query(path, &[]).await;
            if response.text != "Fork analysis limit reached\n" {
                break response;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(
        response,
        ok(&format!("fork_check({top}, 100)\nNo forks found\r\n"))
    );
    let interactive = within(async {
        loop {
            let response = cli(path, "show forks", None).await;
            if response.text != "Fork analysis limit reached\n" {
                break response;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(interactive, ok("No forks found\r\n"));
}
#[tokio::test]
async fn forks_admin_reads_selected_heights_without_pool_or_network_dependencies() {
    for kind in ["on_demand", "pow_cuckoo"] {
        for system in [
            json!({}),
            json!({"dev_mode":true}),
            json!({"maintenance_mode":true}),
        ] {
            let lab = Lab::new();
            let p = prepare(lab.services(kind, system, Default::default()));
            let db = p.configured().chain().database().clone();
            let running = p
                .launch(
                    if kind == "on_demand" {
                        commands(&lab)
                    } else {
                        cuckoo(&lab)
                    },
                    || Ok(Default::default()),
                )
                .unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            let directory = socket::Directory::new();
            let path = directory.path();
            let server = Listener::bind(&path).unwrap().start(h.clone());
            let initial = db.view().unwrap().status();
            empty(&path, 0).await;
            assert_eq!(db.view().unwrap().status(), initial);
            assert_eq!(
                query(&path, &["--depth", "0"]).await,
                ok("fork_check(0, 0)\nNo forks found\r\n")
            );
            assert_eq!(
                query(&path, &["--top", "1"]).await.text,
                "Fork analysis requires a selected key block at height 1\n"
            );
            let importer = h.importer().unwrap();
            let mut held = vec![];
            loop {
                match importer.top_key() {
                    Ok(t) => held.push(t.wait_retained().await.unwrap()),
                    Err(ae_sync::chain::Error::Busy) => break,
                    other => panic!("unexpected reader result: {}", other.is_ok()),
                }
                assert!(held.len() <= 64);
            }
            assert!(!held.is_empty());
            assert_eq!(
                query(&path, &[]).await.text,
                "Fork analysis limit reached\n"
            );
            assert_eq!(
                query(&path, &["-t", "0"]).await.text,
                "Admin request timed out\n"
            );
            assert_eq!(db.view().unwrap().status(), initial);
            drop(held);
            empty(&path, 0).await;
            if kind == "on_demand" {
                let done = h
                    .commands()
                    .unwrap()
                    .client
                    .submit(Command::Blocks {
                        count: 2,
                        kind: Kind::Key,
                    })
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert!(done.result.as_ref().unwrap().command.result.is_ok());
                empty(&path, 2).await;
                assert_eq!(
                    query(&path, &["--top", "1", "--depth", "0"]).await,
                    ok("fork_check(1, 0)\nNo forks found\r\n")
                );
            }
            let exit = within(running.shutdown()).await.unwrap();
            assert!(exit.status().joined && exit.status().failure.is_none());
            assert_eq!(query(&path, &[]).await.text, "Fork analysis unavailable\n");
            server.join().await.unwrap();
        }
    }
}
