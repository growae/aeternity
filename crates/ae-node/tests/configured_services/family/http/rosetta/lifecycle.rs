use super::*;
use ae_storage::snapshots;
use rustix::process::{Pid, test_kill_process};
use std::{path::Path, process::Command as Process};

#[allow(dead_code)]
#[path = "../../../../support/replay_proxy.rs"]
mod proxy_source;

fn compile(lab: &Lab) -> PathBuf {
    let source = lab.0.join("proxy.rs");
    let binary = lab.0.join("proxy");
    lab.write(
        "proxy.rs",
        include_str!("../../../../support/replay_proxy.rs"),
    );
    let compiler = std::env::var_os("RUSTC")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO")).with_file_name("rustc"));
    let result = Process::new(compiler)
        .args(["--edition=2024", "-Dwarnings", "--crate-name=replay_proxy"])
        .arg(source)
        .arg("-o")
        .arg(&binary)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    binary
}
struct Gate(PathBuf);
impl Gate {
    async fn entered(&self, stage: &str, ordinal: u32) -> [u32; 2] {
        within(async {
            loop {
                if let Ok(text) = std::fs::read_to_string(self.0.join("entered")) {
                    let values: Vec<u32> = text
                        .split_whitespace()
                        .map(|s| s.parse().unwrap())
                        .collect();
                    assert_eq!(values.len(), 4);
                    assert_eq!(values[2], ordinal);
                    if stage == "complete" {
                        assert_eq!(values[3], 129);
                    } else {
                        assert!(values[3] <= 7);
                    }
                    for &pid in &values[..2] {
                        assert_eq!(
                            test_kill_process(Pid::from_raw(pid as i32).unwrap()),
                            Ok(())
                        );
                    }
                    return [values[0], values[1]];
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
    }
    fn release(&self) {
        std::fs::write(self.0.join("continue"), []).unwrap();
    }
}
impl Drop for Gate {
    fn drop(&mut self) {
        let _ = std::fs::write(self.0.join("continue"), []);
    }
}
async fn reaped(pids: [u32; 2]) {
    within(async {
        for (index, pid) in pids.into_iter().enumerate() {
            loop {
                match test_kill_process(Pid::from_raw(pid as i32).unwrap()) {
                    Err(rustix::io::Errno::SRCH) => break,
                    Ok(()) => {
                        // The proxy is the directly owned child and must be
                        // reaped. Linux container PID 1 may retain a killed
                        // grandchild as a zombie; it is no longer executing.
                        if index == 1 && orphan_zombie(pid) {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                    e => panic!("process inspection failed: {e:?}"),
                }
            }
        }
    })
    .await
}
fn orphan_zombie(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|s| s.rsplit_once(") ").map(|(_, state)| state.starts_with('Z')))
            .unwrap_or(false)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        false
    }
}
async fn prompt<F: std::future::Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(2), future)
        .await
        .expect("interruption must finish before the ten-second request/native deadline")
}
fn unavailable(response: (u16, Value)) {
    assert_eq!(response.0, 503);
    assert!(response.1.get("block").is_none());
    assert!(response.1.get("transaction").is_none());
}
async fn receive(socket: &mut TcpStream) -> (u16, Value) {
    let mut raw = vec![];
    within(socket.read_to_end(&mut raw)).await.unwrap();
    let mut fields = [httparse::EMPTY_HEADER; 64];
    let mut response = httparse::Response::new(&mut fields);
    let end = response.parse(&raw).unwrap().unwrap();
    let length = response
        .headers
        .iter()
        .find(|h| h.name.eq_ignore_ascii_case("content-length"))
        .unwrap();
    assert_eq!(
        std::str::from_utf8(length.value)
            .unwrap()
            .parse::<usize>()
            .unwrap(),
        raw.len() - end
    );
    (
        response.code.unwrap(),
        serde_json::from_slice(&raw[end..]).unwrap(),
    )
}

#[derive(Debug, Clone, Copy)]
enum Route {
    Pending,
    Mined,
    Generation,
    Micro,
}
impl Route {
    fn path(self) -> &'static str {
        match self {
            Self::Pending => "/mempool/transaction",
            Self::Mined => "/block/transaction",
            _ => "/block",
        }
    }
    fn assert_response(
        self,
        response: (u16, Value),
        first: &ae_mempool::pool::Signed,
        target: &ae_mempool::pool::Signed,
    ) {
        assert_eq!(response.0, 200, "{self:?}: {}", response.1);
        match self {
            Self::Pending | Self::Mined => assert_eq!(response.1, transactions::expected(target)),
            Self::Generation => assert_eq!(
                response.1["block"]["transactions"],
                json!([
                    transactions::expected(first)["transaction"],
                    transactions::expected(target)["transaction"]
                ])
            ),
            Self::Micro => assert_eq!(
                response.1["block"]["transactions"],
                json!([transactions::expected(target)["transaction"]])
            ),
        }
    }
}
#[derive(Debug, Clone, Copy)]
enum Fault {
    Timeout,
    Reset,
    HalfClose,
    Replace,
    StopImporter,
}

async fn scenario(binary: &Path, persist: bool, stage: &str, route: Route, fault: Fault) {
    let lab = Lab::new();
    let prepared = construction::prepared(&lab, persist, false, &construction::initial());
    let first = transfer_with_nonce(prepared.configured(), 1);
    let target = transfer_with_nonce(prepared.configured(), 2);
    let db = prepared.configured().chain().database().clone();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    info::mine(&handle, 1, Kind::Key).await;
    let key = db.view().unwrap().canonical_key(1).unwrap().unwrap();
    let workers = handle.pow().unwrap().workers().unwrap();
    let pool = workers.bindings().admission.current().unwrap().client;
    for tx in [&first, &target] {
        pool.force_push(tx.clone()).unwrap().await.unwrap();
        if !matches!(route, Route::Pending) {
            info::mine(&handle, 1, Kind::Micro).await;
        }
    }
    let mut input = json!({"network_identifier":{"blockchain":"aeternity","network":"ae_configured_services"},"transaction_identifier":{"hash":api::encode(ApiType::TxHash,target.hash().as_ref())}});
    input["block_identifier"] = match route {
        Route::Micro => {
            json!({"hash":api::encode(ApiType::KeyBlockHash, db.view().unwrap().location(target.hash()).unwrap().unwrap().as_ref())})
        }
        _ => json!({"index":1,"hash":api::encode(ApiType::KeyBlockHash,key.as_ref())}),
    };
    // /block schemas do not accept transaction_identifier; pending does not
    // accept block_identifier. Send exactly the relevant native request.
    if matches!(route, Route::Pending) {
        input.as_object_mut().unwrap().remove("block_identifier");
    }
    if matches!(route, Route::Generation | Route::Micro) {
        input
            .as_object_mut()
            .unwrap()
            .remove("transaction_identifier");
    }
    let ordinal = if matches!(route, Route::Generation) {
        2
    } else {
        1
    };
    lab.write("worker", env!("CARGO_BIN_EXE_ae-dry-run-worker"));
    lab.write("gate", format!("{stage} {ordinal}"));
    let gate = Gate(lab.0.clone());
    let mut replay = ae_node::http::DryRunConfig::new(binary.into(), lab.0.clone());
    replay.admission.requests = 1;
    replay.admission.threads = 1;
    let timeout = if matches!(fault, Fault::Timeout) {
        Duration::from_secs(2)
    } else {
        Duration::from_secs(10)
    };
    let listeners = running
        .listen_http_group(
            vec![
                Config {
                    groups: ["dry-run".into()].into(),
                    timeout,
                    ..config()
                },
                Config {
                    target: if persist {
                        Target::RosettaOffline
                    } else {
                        Target::Rosetta
                    },
                    groups: ["Block".into(), "Mempool".into()].into(),
                    timeout,
                    ..config()
                },
            ],
            Some(replay),
        )
        .await
        .unwrap();
    let address = listeners[1].status().address;
    let snapshots = snapshots::Owner::current(&db).unwrap();
    let baseline = snapshots.live_snapshots();
    let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
    let body = input.to_string();
    let mut socket = Some(TcpStream::connect(address).await.unwrap());
    socket.as_mut().unwrap().write_all(format!("POST {} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", route.path(),body.len()).as_bytes()).await.unwrap();
    let pids = gate.entered(stage, ordinal).await;
    assert_eq!(snapshots.live_snapshots(), baseline + 1);
    if matches!(route, Route::Pending) {
        assert!(pool.account_query_usage().0 > 0);
    }
    // The separate public listener must share the held replay admission.
    assert_eq!(
        post_height(
            listeners[0].status().address,
            "/v3/dry-run",
            &json!({"txs":[]}),
            Some("1")
        )
        .await
        .0,
        503
    );
    let mut replacement = None;
    let command_generation = handle.commands().unwrap().number;
    let interrupted = std::time::Instant::now();
    match fault {
        Fault::Timeout => unavailable(receive(socket.as_mut().unwrap()).await),
        Fault::Reset => {
            #[allow(deprecated)]
            socket
                .as_ref()
                .unwrap()
                .set_linger(Some(Duration::ZERO))
                .unwrap();
            drop(socket.take());
            prompt(async {
                while listeners[1].status().active != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await;
        }
        Fault::HalfClose => {
            socket.as_mut().unwrap().shutdown().await.unwrap();
            gate.release();
            route.assert_response(receive(socket.as_mut().unwrap()).await, &first, &target);
        }
        Fault::Replace => {
            replacement = Some(
                workers
                    .restart(
                        ae_sync::runtime::workers::Child::Admission,
                        workers.status().admission_generation,
                    )
                    .unwrap(),
            );
            unavailable(prompt(receive(socket.as_mut().unwrap())).await);
        }
        Fault::StopImporter => {
            handle.importer().unwrap().stop();
            unavailable(prompt(receive(socket.as_mut().unwrap())).await);
        }
    }
    drop(socket);
    // Cancellation must stop the paused processes without the test releasing
    // them, including the second child of a partially completed generation.
    prompt(reaped(pids)).await;
    assert!(!lab.0.join("expired").exists());
    prompt(async {
        while snapshots.live_snapshots() != baseline || pool.account_query_usage() != (0, 0) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    if !matches!(fault, Fault::Timeout) {
        assert!(interrupted.elapsed() < Duration::from_secs(2));
    }
    if let Some(restart) = replacement {
        within(restart.wait()).await.unwrap();
        within(async {
            while !handle.status().ready
                || handle
                    .commands()
                    .is_none_or(|c| c.number <= command_generation)
            {
                handle.changed().await.unwrap();
            }
        })
        .await;
    }
    assert_eq!(
        db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
        before
    );
    if !matches!(fault, Fault::StopImporter) {
        let response = post_height(address, route.path(), &input, Some("1")).await;
        route.assert_response(response, &first, &target);
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
            before
        );
        let current = workers.bindings().admission.current().unwrap().client;
        within(async {
            while snapshots.live_snapshots() != baseline || current.account_query_usage() != (0, 0)
            {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(listeners.iter().all(|s| s.status().joined));
    let mut children = std::fs::read_dir(&lab.0)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("child-")
        })
        .collect::<Vec<_>>();
    children.sort();
    let requests = if matches!(fault, Fault::StopImporter) {
        1
    } else {
        2
    };
    assert_eq!(children.len(), ordinal as usize * requests);
    for child in children {
        let pids: Vec<u32> = std::fs::read_to_string(child)
            .unwrap()
            .split_whitespace()
            .map(|s| s.parse().unwrap())
            .collect();
        prompt(reaped(pids.try_into().unwrap())).await;
    }
}
async fn exercise(fault: Fault) {
    let binary_lab = Lab::new();
    let binary = compile(&binary_lab);
    for persist in [false, true] {
        for stage in ["state", "complete"] {
            for route in [
                Route::Pending,
                Route::Mined,
                Route::Generation,
                Route::Micro,
            ] {
                if matches!(fault, Fault::Replace) && !matches!(route, Route::Pending) {
                    continue;
                }
                scenario(&binary, persist, stage, route, fault).await;
            }
        }
    }
}
#[tokio::test]
async fn replay_http_timeout_reaps_workers_and_releases_captured_state() {
    exercise(Fault::Timeout).await;
}
#[tokio::test]
async fn replay_http_reset_cancels_active_workers_and_recovers_capacity() {
    exercise(Fault::Reset).await;
}
#[tokio::test]
async fn replay_http_write_half_close_preserves_complete_responses() {
    exercise(Fault::HalfClose).await;
}
#[tokio::test]
async fn replay_http_admission_replacement_rejects_retired_transaction_sources() {
    exercise(Fault::Replace).await;
}
#[tokio::test]
async fn replay_http_importer_retirement_cancels_captured_reads() {
    exercise(Fault::StopImporter).await;
}
