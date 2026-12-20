use super::*;
use ae_node::admin::{Arguments, Listener, Response, execute};
use std::{collections::BTreeSet, ffi::OsString, os::unix::fs::PermissionsExt, path::Path};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};
#[path = "admin/db_scan.rs"]
mod db_scan;
#[path = "admin/forks.rs"]
mod forks;
#[path = "admin/gas_price.rs"]
mod gas_price;
#[path = "admin/interactive.rs"]
mod interactive;
#[path = "admin/mutations.rs"]
mod mutations;
#[path = "admin/peers.rs"]
mod peers;
#[path = "../../common/admin_socket.rs"]
pub(super) mod socket;
#[path = "admin/status.rs"]
mod status;

async fn after_admission_restart(h: &mut node::Handle, production: u64) {
    // The worker restart receipt precedes the dependent producer restart.
    // An old ready watch value cannot establish completion of that transition.
    within(async {
        loop {
            assert!(h.status().running && h.status().failure.is_none());
            if h.status().ready && h.pow().unwrap().status().production_starts > production {
                break;
            }
            h.changed().await.unwrap();
        }
    })
    .await;
}

async fn read(path: &Path, args: &[&str]) -> Response {
    let args = [
        OsString::from("--socket"),
        path.as_os_str().to_owned(),
        OsString::from("tx_pool"),
    ]
    .into_iter()
    .chain(args.iter().map(OsString::from));
    within(execute(Arguments::parse(args).unwrap()))
        .await
        .unwrap()
}
fn ok(text: &str) -> Response {
    Response {
        success: true,
        text: text.into(),
    }
}

async fn cli(path: &Path, line: &str, timeout: Option<&str>) -> Response {
    let mut args = vec![
        OsString::from("--socket"),
        path.as_os_str().to_owned(),
        OsString::from("cli"),
        OsString::from(line),
    ];
    if let Some(t) = timeout {
        args.extend(["-t", t].map(OsString::from));
    }
    within(execute(Arguments::parse(args).unwrap()))
        .await
        .unwrap()
}

#[tokio::test]
async fn admin_reads_live_tables_policy_and_replacement_without_changing_readonly_revision() {
    for kind in ["on_demand", "pow_cuckoo"] {
        let lab = Lab::new();
        let p = prepare(lab.services(kind, json!({"dev_mode":true}), Default::default()));
        let database = p.configured().chain().database().clone();
        let transaction = transfer(p.configured());
        let hash = api::encode(ApiType::TxHash, transaction.hash().as_ref());
        let mut settings = if kind == "on_demand" {
            commands(&lab)
        } else {
            cuckoo(&lab)
        };
        let workers = match &mut settings {
            node::Settings::OnDemand(s) => &mut s.config.workers,
            node::Settings::Cuckoo(s) => &mut s.config.workers,
            _ => unreachable!(),
        };
        workers.pool.policy.allow_reentry = true;
        workers.admission.requests = 4;
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let directory = socket::Directory::new();
        let path = directory.path();
        let server = Listener::bind(&path).unwrap().start(h.clone());
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let workers = h.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        let original = pool.minimum_miner_gas_price().unwrap().await.unwrap();
        let original = num_bigint::BigUint::from_bytes_be(original.as_bytes()).to_string();
        let revision = database.pool_view().unwrap().revision();
        for show in ["all", "visited", "not_visited"] {
            assert_eq!(read(&path, &["size", "--show", show]).await, ok("0"));
        }
        assert_eq!(
            read(&path, &["miner_gas_price", "get"]).await,
            ok(&original)
        );
        assert_eq!(database.pool_view().unwrap().revision(), revision);
        assert_eq!(
            read(&path, &["inspect", &hash]).await,
            Response {
                success: false,
                text: "Transaction not present in the tx-pool\n".into()
            }
        );
        pool.push(transaction.clone(), ae_mempool::pool::Event::Created, false)
            .unwrap()
            .await
            .unwrap();
        assert_eq!(read(&path, &["size"]).await, ok("1"));
        assert_eq!(
            read(&path, &["size", "--show", "not_visited"]).await,
            ok("1")
        );
        let info = pool
            .inspect(transaction.hash())
            .unwrap()
            .await
            .unwrap()
            .value;
        assert_eq!(
            read(&path, &["inspect", &hash]).await,
            ok(&format!(
                "Failures: 0\nVisited : false\nTTL     : {}\n",
                info.expires
            ))
        );
        pool.candidate(1_000_000, BTreeSet::new(), Default::default())
            .unwrap()
            .await
            .unwrap();
        assert_eq!(read(&path, &["size", "--show", "visited"]).await, ok("1"));
        assert_eq!(
            read(&path, &["size", "--show", "not_visited"]).await,
            ok("0")
        );
        assert_eq!(read(&path, &["size"]).await, ok("1"));
        let policy = ae_mempool::pool::Config {
            minimum_miner_gas_price: 1_234_567_890.into(),
            ..Default::default()
        };
        pool.reconfigure(policy, Default::default())
            .unwrap()
            .await
            .unwrap();
        assert_eq!(
            read(&path, &["miner_gas_price", "get"]).await,
            ok("1234567890")
        );
        let mut held = vec![];
        for _ in 0..4 {
            held.push(pool.policy_settings(1024).unwrap().await.unwrap());
        }
        assert_eq!(
            read(&path, &["miner_gas_price", "get"]).await,
            Response {
                success: false,
                text: "Transaction pool request limit reached\n".into()
            }
        );
        drop(held);
        assert_eq!(pool.account_query_usage(), (0, 0));
        let submitted = pool.info().submitted;
        assert_eq!(
            read(&path, &["size", "-t", "0"]).await,
            Response {
                success: false,
                text: "Admin request timed out\n".into()
            }
        );
        assert_eq!(pool.info().submitted, submitted);
        let command_generation = h.commands().map(|c| c.number);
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
        assert!(pool.inspection().is_err());
        assert_eq!(
            read(&path, &["miner_gas_price", "get"]).await,
            ok(&original)
        );
        assert_eq!(read(&path, &["size"]).await, ok("1"));
        if kind == "on_demand" {
            // Admission replacement retires the dependent producer separately.
            // Wait for its new handle before accepting a mining command.
            within(async {
                loop {
                    assert!(h.status().running && h.status().failure.is_none());
                    if h.status().ready
                        && h.commands()
                            .is_some_and(|c| Some(c.number) > command_generation)
                    {
                        break;
                    }
                    h.changed().await.unwrap();
                }
            })
            .await;
            let result = h
                .commands()
                .unwrap()
                .client
                .submit(Command::Blocks {
                    count: 2,
                    kind: Kind::Any,
                })
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                result.result.as_ref().unwrap().command.result.is_ok(),
                "mining result: {:?}, command generation before {:?}, after {:?}, admission generation {}",
                result.result.as_ref().map(|r| &r.command.result),
                command_generation,
                h.commands().map(|c| c.number),
                workers.status().admission_generation,
            );
            assert_eq!(
                read(&path, &["inspect", &hash]).await,
                Response {
                    success: false,
                    text: "Transaction already accepted\n".into()
                }
            );
        }
        // Partial clients are bounded and interrupted when acceptance stops.
        let mut partial = vec![];
        for _ in 0..18 {
            let mut connection = UnixStream::connect(&path).await.unwrap();
            connection.write_all(&[0, 0]).await.unwrap();
            partial.push(connection);
        }
        server.stop_accepting();
        let exit = within(running.shutdown()).await.unwrap();
        within(server.join()).await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
        assert!(!path.exists());
    }
}

#[tokio::test]
async fn admin_rejects_malformed_frames_and_keeps_replaced_socket_paths() {
    let lab = Lab::new();
    let p = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let directory = socket::Directory::new();
    let path = directory.path();
    let server = Listener::bind(&path).unwrap().start(h);
    assert!(Listener::bind(&path).is_err());
    for frame in [u32::MAX.to_be_bytes().to_vec(), vec![0, 0, 0, 1, b'{']] {
        let mut connection = UnixStream::connect(&path).await.unwrap();
        connection.write_all(&frame).await.unwrap();
        let mut response = vec![];
        let _ = within(connection.read_to_end(&mut response)).await;
        assert!(response.len() < 128);
        assert_eq!(read(&path, &["size"]).await, ok("0"));
    }
    // A disconnected reader must not terminate the accept loop.
    let frame = serde_json::to_vec(&["tx_pool", "size"]).unwrap();
    let mut connection = UnixStream::connect(&path).await.unwrap();
    connection.write_u32(frame.len() as u32).await.unwrap();
    connection.write_all(&frame).await.unwrap();
    drop(connection);
    assert_eq!(read(&path, &["size"]).await, ok("0"));
    std::fs::remove_file(&path).unwrap();
    std::fs::write(&path, b"replacement must survive").unwrap();
    server.stop_accepting();
    let exit = within(running.shutdown()).await.unwrap();
    within(server.join()).await.unwrap();
    assert!(exit.status().joined);
    assert_eq!(std::fs::read(&path).unwrap(), b"replacement must survive");
}
