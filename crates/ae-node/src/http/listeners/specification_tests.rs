use super::*;
use crate::{application, http::specification, test_execution_profile};
use futures_util::FutureExt;
use serde_json::json;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    future::Future,
    panic::{AssertUnwindSafe, resume_unwind},
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[path = "../../../tests/common/fork_presets.rs"]
mod fork_presets;

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("bounded specification startup operation")
}

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-spec-startup-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn application(&self) -> application::Running {
        fork_presets::write(&self.0.join("resources"), b"private");
        let beneficiary = ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &[42; 32]);
        for (name, value) in [
            ("alloc.json", json!({})),
            ("profile.json", test_execution_profile::default_value()),
            (
                "node.json",
                json!({
                    "fork_management":{"network_id":"ae_spec_startup_tests"},
                    "system":{"dev_mode":false,"offline_mode":true,"custom_prefunded_accs_file":"alloc.json"},
                    "chain":{"persist":false,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
                    "mining":{"autostart":false,"strictly_follow_top":true,"beneficiary":beneficiary,"cuckoo":{"miners":[]}},
                    "keys":{"dir":"keys","peer_password":"isolated-specification-fixture"},
                    "include_default_peers":false,
                    "sync":{"listen_address":"127.0.0.1","port":0,"max_outbound":0,"upnp_enabled":false,"peer_analytics":false},
                    "metrics":{"host":"127.0.0.1","rules":[{"name":"ae.**","actions":"none"}]},
                    "websocket":{"channel":{"port":0}},
                    "http":{"external":{"listen_address":"127.0.0.1","port":0},"internal":{"port":0},"rosetta":{"port":0},"rosetta_offline":{"port":0},"endpoints":{"dry-run":false}}
                }),
            ),
        ] {
            std::fs::write(self.0.join(name), serde_json::to_vec(&value).unwrap()).unwrap();
        }
        // This path is a captured configuration input only. The test launches
        // no subprocess and never submits a dry-run job.
        let executable = std::env::current_exe().unwrap();
        let application::command::Command::Run(arguments) = application::command::Command::parse(
            [
                "--config",
                "node.json",
                "--execution-profile",
                "profile.json",
                "--database",
                "chain",
                "--resource-dir",
                "resources",
                "--release-home",
                ".",
            ]
            .map(OsString::from)
            .into_iter()
            .chain([
                OsString::from("--dry-run-worker"),
                executable.as_os_str().into(),
            ]),
        )
        .unwrap() else {
            panic!("runtime arguments expected");
        };
        arguments
            .stage(
                &self.0,
                &BTreeMap::from([(OsString::from("HOME"), self.0.as_os_str().into())]),
                &executable,
            )
            .unwrap()
            .open()
            .unwrap()
            .launch()
            .unwrap()
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn configuration(address: SocketAddr) -> Config {
    Config {
        listen: address,
        target: Target::External,
        groups: Default::default(),
        acceptors: 1,
        connections: 1,
        ..Default::default()
    }
}

fn prepare(information: &runtime::Information, version: &[u8]) -> Result<(), Error> {
    information
        .http_specification
        .prepare(version)
        .map(|_| ())
        .map_err(|_| Error::Configuration)
}

async fn assert_response(address: SocketAddr, snapshot: &specification::Snapshot) {
    within(async {
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket
            .write_all(b"GET /api HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut bytes = Vec::new();
        const RESPONSE_LIMIT: usize = (2 << 20) + (64 << 10);
        socket
            .take((RESPONSE_LIMIT + 1) as u64)
            .read_to_end(&mut bytes)
            .await
            .unwrap();
        assert!(bytes.len() <= RESPONSE_LIMIT);
        let mut fields = [httparse::EMPTY_HEADER; 64];
        let mut response = httparse::Response::new(&mut fields);
        let offset = response.parse(&bytes).unwrap().unwrap();
        assert_eq!(response.code, Some(200));
        let headers: BTreeMap<_, _> = response
            .headers
            .iter()
            .map(|header| {
                (
                    header.name.to_ascii_lowercase(),
                    std::str::from_utf8(header.value).unwrap(),
                )
            })
            .collect();
        assert_eq!(headers["content-type"], "application/json");
        assert_eq!(headers["etag"], format!("\"{}\"", snapshot.tag()));
        assert_eq!(
            headers["content-length"].parse::<usize>().unwrap(),
            snapshot.body().len()
        );
        assert_eq!(&bytes[offset..], snapshot.body());
    })
    .await;
}

async fn assert_start_error(result: Result<Running, Error>, expected: fn(&Error) -> bool) {
    match result {
        Err(error) => assert!(expected(&error), "unexpected startup error: {error:?}"),
        Ok(group) => {
            let joined = within(group.finish()).await;
            panic!("startup unexpectedly succeeded; joined group before failure: {joined:?}");
        }
    }
}

#[tokio::test]
async fn full_specification_is_prepared_before_first_http_listener_and_failure_is_retryable() {
    let directory = Directory::new();
    let application = directory.application();
    let mut parent = application.handle();
    let outcome = AssertUnwindSafe(async {
        within(async {
            while !parent.status().ready {
                assert!(parent.status().running && parent.status().failure.is_none());
                parent.changed().await.unwrap();
            }
        })
        .await;
        assert!(parent.http().is_none());
        assert!(matches!(
            parent.information.http_specification.snapshot(),
            Err(specification::Error::Unprepared)
        ));

        // An owned occupied address is a deterministic bind failure. Invalid
        // preparation must win before that failure, without publishing HTTP.
        let occupied = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = occupied.local_addr().unwrap();
        let invalid = vec![b'x'; 1025];
        let first = within(Running::start_group_with_prepare(
            parent.clone(),
            vec![configuration(address)],
            None,
            |information| prepare(information, &invalid),
        ))
        .await;
        assert_start_error(first, |error| *error == Error::Configuration).await;
        assert!(matches!(
            parent.information.http_specification.snapshot(),
            Err(specification::Error::Unprepared)
        ));
        assert!(parent.http().is_none());
        assert!(parent.status().ready && parent.status().failure.is_none());

        // Successful preparation now precedes the same real bind error. Its
        // successful snapshot survives even though no listener was published.
        let second = within(Running::start_group_with_prepare(
            parent.clone(),
            vec![configuration(address)],
            None,
            |information| prepare(information, b"startup-captured"),
        ))
        .await;
        assert_start_error(second, |error| matches!(error, Error::Io(_))).await;
        assert!(parent.http().is_none());
        let captured = parent.information.http_specification.snapshot().unwrap();
        let document: serde_json::Value = serde_json::from_slice(captured.body()).unwrap();
        assert_eq!(document["info"]["version"], "startup-captured");
        assert!(parent.status().ready && parent.status().failure.is_none());
        drop(occupied);

        // The same application retries, then restarts its listener. Both starts
        // attempt another version but must keep the exact first successful Arc.
        for attempted_version in [
            b"retry-must-not-replace".as_slice(),
            b"restart-must-not-replace",
        ] {
            let group = within(Running::start_group_with_prepare(
                parent.clone(),
                vec![configuration(address)],
                None,
                |information| prepare(information, attempted_version),
            ))
            .await
            .unwrap();
            let group_outcome = AssertUnwindSafe(async {
                let snapshot = parent.information.http_specification.snapshot().unwrap();
                assert!(Arc::ptr_eq(&captured, &snapshot));
                assert_eq!(snapshot.body(), captured.body());
                assert_eq!(snapshot.tag(), captured.tag());
                assert_eq!(group.handle().status().address, address);
                assert_response(address, &snapshot).await;
                let mut observed = group.handle();
                within(async {
                    while observed.status().completed != 1 {
                        assert!(observed.status().running && observed.status().failure.is_none());
                        observed.changed().await.unwrap();
                    }
                })
                .await;
            })
            .catch_unwind()
            .await;
            let joined = within(group.finish()).await;
            if let Err(payload) = group_outcome {
                resume_unwind(payload);
            }
            assert!(joined.joined && !joined.running);
            assert_eq!(joined.active, 0);
            assert_eq!(joined.accepted, 1);
            assert_eq!(joined.completed, 1);
            assert_eq!(joined.failure, None);
            assert!(parent.status().running && parent.status().failure.is_none());
            // The test owns the group directly rather than publishing it into the
            // application's HTTP slot; joining it leaves that slot untouched.
            assert!(parent.http().is_none());
            drop(std::net::TcpListener::bind(address).unwrap());
        }
        assert!(Arc::ptr_eq(
            &captured,
            &parent.information.http_specification.snapshot().unwrap()
        ));
    })
    .catch_unwind()
    .await;
    let shutdown = within(application.shutdown()).await;
    if let Err(payload) = outcome {
        resume_unwind(payload);
    }
    let exit = shutdown.unwrap();
    assert!(exit.status().joined && !exit.status().running);
    assert!(parent.status().joined && !parent.status().running);
}
