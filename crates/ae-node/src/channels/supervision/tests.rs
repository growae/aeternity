use super::*;
use crate::{
    bootstrap::configured,
    configuration::{
        Configuration,
        execution::Specification,
        resolution::{Context, Directories},
    },
    runtime,
};
use ae_state::Trees;
use ae_sync::{chain::pow::generator, keys};
use ae_types::AccountPublicKey;
use serde_json::json;
use std::{path::PathBuf, sync::Arc, time::Duration};

use crate::test_execution_profile as profile;

pub(crate) fn native() -> serde_json::Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_supervision.json"
    ))
    .unwrap()
}

#[test]
fn original_shared_intensity_and_expired_window_preserve_terminal_exhaustion() {
    let expected = native();
    let budget = Restarts::default();
    let at = Instant::now();
    let children = expected["cache_restart"]["restart_children"]
        .as_array()
        .unwrap();
    assert_eq!(children.len() as u64, expected["policy"]["limit"]);
    for _child in children {
        assert!(budget.at(at));
    }
    assert!(!budget.at(at));
    assert!(budget.exhausted());
    assert!(!budget.at(at + Duration::from_secs(100)));

    let budget = Restarts::default();
    for _ in 0..5 {
        assert!(budget.at(at));
    }
    // Old faults age out, but exhaustion of an owner is never undone by time.
    assert!(budget.at(at + Duration::from_secs(11)));
    assert!(!budget.exhausted());
    for _ in 0..4 {
        assert!(budget.at(at + Duration::from_secs(11)));
    }
    assert!(!budget.at(at + Duration::from_secs(11)));
}

#[test]
fn actual_otp_restart_clock_traces_preserve_the_inclusive_boundary_second() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_restart_clock.json"
    ))
    .unwrap();
    assert_eq!(native["policy"], json!({"limit":5,"seconds":10}));
    for run in native["runs"].as_array().unwrap() {
        for case in run.as_array().unwrap() {
            let epoch = Instant::now();
            let budget = Restarts {
                epoch,
                state: Default::default(),
            };
            let steps = case["steps"].as_array().unwrap();
            for (index, step) in steps.iter().enumerate() {
                let offset = Duration::from_nanos(step["offset_ns"].as_u64().unwrap());
                assert_eq!(offset.as_secs(), step["second"].as_u64().unwrap());
                assert_eq!(
                    budget.at(epoch + offset),
                    step["allowed"].as_bool().unwrap(),
                    "case {} step {index}, child {}",
                    case["name"],
                    step["child"]
                );
            }
            assert!(budget.exhausted());
            assert!(!budget.at(epoch + Duration::from_secs(1000)));
            if case["name"] == "retained" {
                let first = steps.first().unwrap()["offset_ns"].as_u64().unwrap();
                let last = steps.last().unwrap()["offset_ns"].as_u64().unwrap();
                // This real interval exceeded ten seconds. The previous precise
                // duration implementation incorrectly admitted the sixth fault.
                assert!(last - first > 10_000_000_000);
                assert_eq!(steps.len(), 6);
            } else {
                assert_eq!(case["name"], "expired");
                assert_eq!(steps.len(), 11);
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn worker_admission_uses_the_shared_clock_and_does_not_extend_it_on_each_fault() {
    let budget = Restarts {
        epoch: Instant::now(),
        state: Default::default(),
    };
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(budget.admit());
    tokio::time::advance(Duration::from_millis(900)).await;
    for _ in 0..4 {
        assert!(budget.admit());
    }
    tokio::time::advance(Duration::from_secs(10)).await;
    // Only the second-zero entry expires. The four second-one failures remain
    // at the inclusive boundary even after a replacement was just admitted.
    assert!(budget.admit());
    assert!(!budget.admit());
    tokio::time::advance(Duration::from_secs(100)).await;
    assert!(!budget.admit());
    assert!(budget.exhausted());
}

pub(crate) struct Node {
    path: PathBuf,
    retain_directory: bool,
    pub running: Option<runtime::Running>,
    pub handle: runtime::Handle,
    pub key_preparation: ae_sync::chain::pow::preparation::Config<ae_vm_fate::maps::order::Otp26>,
}
struct Clock(std::sync::atomic::AtomicU64);
impl generator::Clock for Clock {
    fn unix_millis(&self) -> i128 {
        self.0.fetch_add(1000, std::sync::atomic::Ordering::Relaxed) as i128
    }
}
pub(crate) fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(15)
}
impl Node {
    pub async fn start() -> Self {
        Self::with_allocations(json!({})).await
    }
    pub async fn with_allocations(allocations: serde_json::Value) -> Self {
        let mut node = Self::launch_with_allocations(allocations, None);
        node.ready().await;
        node
    }
    pub(crate) fn launch() -> Self {
        Self::launch_with_allocations(json!({}), None)
    }
    #[cfg(feature = "test-support")]
    pub(crate) async fn with_listeners(acceptors: i64) -> Self {
        let mut node = Self::launch_with_allocations(
            json!({}),
            Some(json!({"listeners":[{"port":0,"acceptors":acceptors}]})),
        );
        node.ready().await;
        node
    }
    fn launch_with_allocations(
        allocations: serde_json::Value,
        channels: Option<serde_json::Value>,
    ) -> Self {
        Self::launch_with_initial(
            allocations,
            Trees {
                accounts: Default::default(),
                contracts: Default::default(),
                calls: Default::default(),
                channels: Default::default(),
                names: Default::default(),
                oracles: Default::default(),
            },
            Arc::new(Clock(std::sync::atomic::AtomicU64::new(1_000_000))),
            channels,
        )
    }
    pub async fn with_initial(
        allocations: serde_json::Value,
        trees: Trees,
        clock: Arc<dyn generator::Clock>,
    ) -> Self {
        let mut node = Self::launch_with_initial(allocations, trees, clock, None);
        node.ready().await;
        node
    }
    pub async fn reopen(path: PathBuf, trees: Trees, clock: Arc<dyn generator::Clock>) -> Self {
        assert!(path.join("chain/CURRENT").is_file());
        assert!(path.join("alloc.json").is_file());
        let mut node = Self::launch_in(path, trees, clock, None);
        node.ready().await;
        node
    }
    fn launch_with_initial(
        allocations: serde_json::Value,
        trees: Trees,
        clock: Arc<dyn generator::Clock>,
        channels: Option<serde_json::Value>,
    ) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-channel-supervision-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(
            path.join("alloc.json"),
            serde_json::to_vec(&allocations).unwrap(),
        )
        .unwrap();
        Self::launch_in(path, trees, clock, channels)
    }
    fn launch_in(
        path: PathBuf,
        trees: Trees,
        clock: Arc<dyn generator::Clock>,
        channels: Option<serde_json::Value>,
    ) -> Self {
        let mut value = json!({
            "fork_management":{"network_id":"ae_channel_supervision"},
            "system":{"dev_mode":true,"custom_prefunded_accs_file":"alloc.json"},
            "http":{"external":{"listen_address":"127.0.0.1","port":0},"internal":{"port":0},"rosetta":{"port":0},"rosetta_offline":{"port":0}},
            "websocket":{"channel":{"port":0}},
            "chain":{"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}}
        });
        if let Some(channels) = channels {
            value["channels"] = channels;
        }
        let config = Configuration::from_value(value).unwrap();
        let context = Context::new(Directories {
            home: "release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap();
        let open = configured::Prepared::load(
            &config.resolve(&context).unwrap(),
            None,
            &path,
            &trees,
            &Specification::from_value(&profile::default_value()).unwrap(),
            Default::default(),
            &6_000_000.into(),
            Default::default(),
            Default::default(),
        )
        .unwrap()
        .open("chain", Default::default())
        .unwrap();
        let key_preparation = ae_sync::chain::pow::preparation::Config {
            identity: open.chain().identity().clone(),
            execution: Arc::new(open.execution().execution().clone()),
            rules: Arc::new(
                open.pow_rules(open.chain().settings().micro_cycle_ms(), Default::default()),
            ),
            limits: Default::default(),
        };
        let prepared = runtime::Prepared::new(open, Default::default()).unwrap();
        let mut config = crate::pow::Config::with_production(crate::pow::Commands::new(
            AccountPublicKey([42; 32]),
        ));
        config.workers.keys = Some(keys::Config::new(
            path.join("keys"),
            b"isolated test".to_vec(),
        ));
        config.workers.admission.origins_interval = None;
        config.connections.network.listen = Some(std::net::SocketAddrV4::new(
            std::net::Ipv4Addr::LOCALHOST,
            0,
        ));
        config.connections.network.startup.include_default_peers = false;
        config.connections.network.registry.policy.maximum_outbound = 0.into();
        config.connections.network.registry.policy.maximum_probes = 0.into();
        config.poll = Duration::from_millis(2);
        let running = prepared
            .launch(
                runtime::Settings::OnDemand(Box::new(runtime::OnDemand { config, clock })),
                || Ok(Default::default()),
            )
            .unwrap();
        let handle = running.handle();
        Self {
            path,
            retain_directory: false,
            running: Some(running),
            handle,
            key_preparation,
        }
    }
    async fn ready(&mut self) {
        let handle = &mut self.handle;
        tokio::time::timeout_at(deadline(), async {
            while !handle.status().ready {
                assert!(handle.status().running, "{:?}", handle.status());
                handle.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
    }
    pub async fn stop(mut self) {
        let exit = tokio::time::timeout_at(deadline(), self.running.take().unwrap().shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(exit.status().joined);
    }
    pub async fn preserve<T>(mut self, retained: T) -> PathBuf {
        let exit = tokio::time::timeout_at(deadline(), self.running.take().unwrap().shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
        let status = self.handle.channels().unwrap();
        assert!(status.joined && status.socket_cleanup.joined);
        assert_eq!(
            (status.admitted, status.websockets, status.jobs.active),
            (0, 0, 0)
        );
        assert_eq!(
            (
                status.socket_cleanup.active,
                status.socket_cleanup.retiring,
                status.socket_cleanup.workers
            ),
            (0, 0, 0)
        );
        let database = exit.configured().unwrap().chain().database();
        assert!(database.is_persistent());
        let released = Arc::downgrade(database);
        let path = self.path.clone();
        self.retain_directory = true;
        drop(retained);
        drop(exit);
        drop(self);
        assert!(
            released.upgrade().is_none(),
            "previous database owner survived shutdown"
        );
        path
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        self.handle.request_shutdown();
        self.running.take();
        if !self.retain_directory {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}
