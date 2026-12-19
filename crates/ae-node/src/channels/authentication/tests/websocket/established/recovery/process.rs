use super::*;
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command as Process,
};

mod checkpoint;
mod closing;
mod contracts;
mod enabled_linger;
mod pending_settle;
mod same_height;

const ROOT_ENV: &str = "AE_GA_PROCESS_ROOT";
const STAGE_ENV: &str = "AE_GA_PROCESS_STAGE";
const ABI_ENV: &str = "AE_GA_PROCESS_ABI";
const RETIRED_ENV: &str = "AE_GA_PROCESS_RETIRED";
const RESPONDER_ABI_ENV: &str = "AE_GA_PROCESS_RESPONDER_ABI";
const DUAL_ENV: &str = "AE_GA_PROCESS_DUAL";
const CONTRACT_ENV: &str = "AE_GA_PROCESS_CONTRACT";

#[test]
fn live_aevm_channel_recovers_in_two_successive_new_processes() {
    run(1, false, false);
}
#[test]
fn retired_aevm_channel_recovers_in_two_successive_new_processes() {
    run(1, true, false);
}
#[test]
fn live_fate_channel_recovers_in_two_successive_new_processes() {
    run(3, false, false);
}
#[test]
fn retired_fate_channel_recovers_in_two_successive_new_processes() {
    run(3, true, false);
}

#[test]
fn live_dual_aevm_channel_recovers_in_two_successive_new_processes() {
    run(1, false, true);
}
#[test]
fn retired_dual_aevm_channel_recovers_in_two_successive_new_processes() {
    run(1, true, true);
}
#[test]
fn live_dual_fate_channel_recovers_in_two_successive_new_processes() {
    run(3, false, true);
}
#[test]
fn retired_dual_fate_channel_recovers_in_two_successive_new_processes() {
    run(3, true, true);
}

#[test]
fn live_mixed_aevm_fate_channel_recovers_in_two_successive_new_processes() {
    run_pair(1, 3, false, true);
}

#[test]
fn retired_mixed_aevm_fate_channel_recovers_in_two_successive_new_processes() {
    run_pair(1, 3, true, true);
}

#[test]
fn live_mixed_fate_aevm_channel_recovers_in_two_successive_new_processes() {
    run_pair(3, 1, false, true);
}

#[test]
fn retired_mixed_fate_aevm_channel_recovers_in_two_successive_new_processes() {
    run_pair(3, 1, true, true);
}

struct Root(PathBuf);
impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Child(std::process::Child);
impl Drop for Child {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}
fn run(abi: u64, retired: bool, dual: bool) {
    run_pair(abi, abi, retired, dual);
}

fn run_pair(abi: u64, responder_abi: u64, retired: bool, dual: bool) {
    run_sequence(abi, responder_abi, retired, dual, false);
}

fn run_sequence(abi: u64, responder_abi: u64, retired: bool, dual: bool, contract: bool) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let root = Root(std::env::temp_dir().join(format!(
        "ae-ga-process-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    fs::create_dir(&root.0).unwrap();
    let path = root.0.canonicalize().unwrap();
    let test = format!(
        "{}::process_stage",
        module_path!().split_once("::").unwrap().1
    );
    let mut previous: Option<J> = None;
    for stage in 0..3 {
        let log_path = path.join(format!("stage-{stage}.log"));
        let log = fs::File::create(&log_path).unwrap();
        let mut child = Child(
            Process::new(std::env::current_exe().unwrap())
                .args([
                    &test,
                    "--exact",
                    "--ignored",
                    "--test-threads=1",
                    "--nocapture",
                ])
                .env(ROOT_ENV, &path)
                .env(STAGE_ENV, stage.to_string())
                .env(ABI_ENV, abi.to_string())
                .env(RESPONDER_ABI_ENV, responder_abi.to_string())
                .env(RETIRED_ENV, retired.to_string())
                .env(DUAL_ENV, dual.to_string())
                .env(CONTRACT_ENV, contract.to_string())
                .env("TMPDIR", &path)
                .env("TMP", &path)
                .env("TEMP", &path)
                .stdin(std::process::Stdio::null())
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        );
        let pid = child.0.id();
        let limit = std::time::Instant::now() + Duration::from_secs(45);
        let status = loop {
            assert!(fs::metadata(&log_path).unwrap().len() <= 1024 * 1024);
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            assert!(
                std::time::Instant::now() < limit,
                "child stage {stage} timed out"
            );
            std::thread::sleep(Duration::from_millis(5));
        };
        let log = fs::read_to_string(&log_path).unwrap();
        assert!(status.success(), "stage {stage}: {log}");
        assert!(
            log.contains("test result: ok. 1 passed; 0 failed;"),
            "{log}"
        );
        let saved: J =
            serde_json::from_slice(&fs::read(path.join(format!("stage-{stage}.json"))).unwrap())
                .unwrap();
        assert_eq!(saved["pid"], pid);
        assert_ne!(pid, std::process::id());
        assert_eq!(saved["stage"], stage);
        assert_eq!(saved["abi"], abi);
        assert_eq!(saved["responder_abi"], responder_abi);
        assert_eq!(saved["retired"], retired);
        assert_eq!(saved["dual"], dual);
        assert_eq!(saved["contract"], contract);
        assert_eq!(saved["joined"], true);
        assert!(Path::new(saved["directory"].as_str().unwrap()).starts_with(&path));
        check_state(
            &saved["state"],
            abi,
            responder_abi,
            stage + if contract { 3 } else { 2 },
            account(&saved["initiator"]),
            account(&saved["responder"]),
            dual,
        );
        if contract {
            assert_eq!(
                saved["state"],
                contracts::row(abi, responder_abi)["steps"][stage as usize + 1]["state"]["client"]
            );
        }
        if let Some(previous) = previous {
            assert_ne!(saved["pid"], previous["pid"]);
            for field in [
                "directory",
                "channel",
                "chain_status",
                "record",
                "pending",
                "fixture",
                "initiator",
                "responder",
                "clock",
            ] {
                assert_eq!(saved[field], previous[field], "{field}");
            }
            for field in ["a_token", "b_token", "state"] {
                assert_ne!(saved[field], previous[field], "{field}");
            }
        }
        println!(
            "GA process stage {stage}: pid {pid}, signed round {}",
            stage + if contract { 3 } else { 2 }
        );
        previous = Some(saved);
    }
    println!(
        "GA channel recovery: 3 joined processes, 2 disk restorations, abi={abi}, retired={retired}, dual={dual}, responder_abi={responder_abi}, contract={contract}"
    );
}

fn raw(value: &J) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn account(value: &J) -> AccountPublicKey {
    AccountPublicKey(raw(value).try_into().unwrap())
}
fn transaction(value: &J) -> Signed {
    Signed::decode(&api::decode_as(ApiType::Transaction, value.as_str().unwrap()).unwrap()).unwrap()
}
fn check_state(
    state: &J,
    abi: u64,
    responder_abi: u64,
    round: u64,
    initiator: AccountPublicKey,
    responder: AccountPublicKey,
    dual: bool,
) {
    let signed = transaction(&state["signed_tx"]);
    assert_eq!(signed.transaction().leaf().nonce(), &round.into());
    let layers = signed.transaction().layers();
    assert_eq!(layers.len(), if dual { 2 } else { 1 });
    let mut accounts = Vec::new();
    for layer in layers {
        let Wrapper::GaMeta(meta) = layer.wrapper() else {
            panic!("GA state wrapper")
        };
        assert_eq!(
            meta.abi_version,
            if meta.account == initiator {
                abi
            } else {
                responder_abi
            }
            .into()
        );
        accounts.push(meta.account);
        if dual {
            assert!(layer.inner_signatures().is_empty());
        }
    }
    if dual {
        assert!(signed.signatures().is_empty());
        accounts.sort();
        let mut expected = vec![initiator, responder];
        expected.sort();
        assert_eq!(accounts, expected);
    } else {
        assert_eq!(accounts, vec![initiator]);
    }
    assert_eq!(state["half_signed_tx"], "");
}

#[tokio::test]
#[ignore = "child stage invoked only by bounded GA process recovery tests"]
async fn process_stage() {
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).expect("parent-owned directory"));
    let stage: u64 = std::env::var(STAGE_ENV).unwrap().parse().unwrap();
    let abi: u64 = std::env::var(ABI_ENV).unwrap().parse().unwrap();
    let responder_abi: u64 = std::env::var(RESPONDER_ABI_ENV).unwrap().parse().unwrap();
    let retired: bool = std::env::var(RETIRED_ENV).unwrap().parse().unwrap();
    let dual: bool = std::env::var(DUAL_ENV).unwrap().parse().unwrap();
    let contract: bool = std::env::var(CONTRACT_ENV).unwrap().parse().unwrap();
    assert!(stage < 3 && [1, 3].contains(&abi) && [1, 3].contains(&responder_abi));
    let mut world = if stage == 0 {
        Established::with_row(
            Established::row_for_pair(abi, responder_abi, dual),
            Duration::from_secs(10),
            false,
        )
        .await
    } else {
        let saved: J = serde_json::from_slice(
            &fs::read(root.join(format!("stage-{}.json", stage - 1))).unwrap(),
        )
        .unwrap();
        assert_eq!(saved["stage"], stage - 1);
        assert_eq!(saved["abi"], abi);
        assert_eq!(saved["responder_abi"], responder_abi);
        assert_eq!(saved["retired"], retired);
        assert_eq!(saved["dual"], dual);
        assert_eq!(saved["contract"], contract);
        checkpoint::restore(&root, &saved, abi, responder_abi, dual).await
    };
    let record = world.world.fixture.record();
    if contract {
        assert!(dual);
        contracts::advance(&mut world, abi, responder_abi, stage).await;
    } else {
        transfer(&mut world, stage + 2).await;
    }
    let state = world.state().await;
    assert_eq!(
        request(&mut world.world.b, "channels.get.offchain_state", json!({})).await["result"],
        state
    );
    check_state(
        &state,
        abi,
        responder_abi,
        stage + if contract { 3 } else { 2 },
        world.initiator,
        world.responder,
        dual,
    );
    assert_eq!(world.world.fixture.record(), record);
    let balances = request(&mut world.world.a, "channels.get.balances", json!({"accounts":[
        api::encode(ApiType::AccountPubkey, &world.initiator.0), api::encode(ApiType::AccountPubkey, &world.responder.0)
    ]})).await;
    let expected = if contract {
        contracts::row(abi, responder_abi)["steps"][stage as usize + 1]["state"]["balances"].clone()
    } else {
        json!([999 - stage, 2001 + stage])
    };
    assert_eq!(balances["result"][0]["balance"], expected[0]);
    assert_eq!(balances["result"][1]["balance"], expected[1]);
    if retired {
        leave(&mut world).await;
    }
    let mut saved = checkpoint::preserve(world, state, abi, stage, retired).await;
    saved["dual"] = json!(dual);
    saved["responder_abi"] = json!(responder_abi);
    saved["contract"] = json!(contract);
    fs::write(
        root.join(format!("stage-{stage}.json")),
        serde_json::to_vec(&saved).unwrap(),
    )
    .unwrap();
}
