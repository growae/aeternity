use super::*;
use ae_sync::child_process::Child;
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use std::{
    io::{PipeReader, PipeWriter},
    os::unix::fs::PermissionsExt,
    process::{ExitStatus, Stdio},
};

fn pem() -> String {
    format!(
        "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
        STANDARD.encode(CA)
    )
}
fn stopped(pid: &str, zombie: bool) {
    let status = Command::new("/bin/ps")
        .args(["-o", "stat=", "-p", pid.trim()])
        .output()
        .unwrap();
    assert!(status.status.success() || status.status.code() == Some(1));
    assert!(status.stderr.is_empty());
    let state = String::from_utf8(status.stdout).unwrap();
    assert!(
        state.trim().is_empty() || (zombie && state.trim().starts_with('Z')),
        "running process {pid}: {state}"
    );
}
fn executable(path: &std::path::Path, content: &str) {
    fs::write(path, content).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}
#[test]
fn native_trust_cache_survives_file_changes_in_one_owned_worker() {
    let rows: Value =
        serde_json::from_str(include_str!("../fixtures/schema_http/session.json")).unwrap();
    for row in rows.as_array().unwrap() {
        let dir = Directory::new();
        let roots = dir.0.join("roots.pem");
        fs::write(&roots, pem()).unwrap();
        let plain = TcpListener::bind("127.0.0.1:0").unwrap();
        let secure = TcpListener::bind("127.0.0.1:0").unwrap();
        let start = if row["scheme"] == "https" {
            format!("https://{}/start", secure.local_addr().unwrap())
        } else {
            format!("http://{}/start", plain.local_addr().unwrap())
        };
        let next = format!(
            "https://localhost:{}/next",
            secure.local_addr().unwrap().port()
        );
        let routes = BTreeMap::from([
            (
                "/start".into(),
                response(row["status"].as_u64().unwrap() as u16, b"{}"),
            ),
            ("/next".into(), response(200, b"{}")),
        ]);
        let hook = || {
            let roots = roots.clone();
            let mutation = row["mutation"].as_str().unwrap().to_owned();
            Some(Box::new(move |path: &str| {
                if path == "/start" {
                    match mutation.as_str() {
                        "remove" => fs::remove_file(&roots).unwrap(),
                        "empty" => fs::write(&roots, b"").unwrap(),
                        _ => fs::write(&roots, b"invalid PEM").unwrap(),
                    }
                }
            }) as RequestHook)
        };
        let http = Server::with_hook(
            plain,
            false,
            routes.clone(),
            vec![],
            BTreeMap::new(),
            hook(),
        );
        let https = Server::with_hook(secure, true, routes, vec![], BTreeMap::new(), hook());
        let worker = dir.0.join("worker");
        let pids = dir.0.join("pids");
        executable(
            &worker,
            &format!(
                "#!/bin/sh\necho $$ >> '{}'\nexec '{}' \"$@\"\n",
                pids.display(),
                env!("CARGO_BIN_EXE_ae-schema-fetch")
            ),
        );
        let mut options = NetworkSettings::new(worker);
        options.trust_paths = Some(vec![roots]);
        let first = if row["status"] == 200 {
            json!({"$ref":start})
        } else {
            json!({"not":{"$ref":start}})
        };
        let schema = json!({"$schema":"http://json-schema.org/draft-04/schema#", "allOf":[first,{"$ref":next}]});
        let result = dir.check(schema.clone(), json!({}), options.clone());
        assert_eq!(
            result.is_ok(),
            row["result"]["ok"].as_bool().unwrap(),
            "{}: {result:?}",
            row["name"]
        );
        let observed = fs::read_to_string(&pids).unwrap();
        assert_eq!(
            observed.lines().count(),
            1,
            "one check must own one fetch worker"
        );
        stopped(&observed, false);
        assert_eq!(
            http.requests.lock().unwrap().len() + https.requests.lock().unwrap().len(),
            2
        );
        // A new checking invocation has a fresh lifetime and sees the changed file.
        assert!(dir.check(schema, json!({}), options).is_err());
        let observed = fs::read_to_string(pids).unwrap();
        assert_eq!(observed.lines().count(), 2);
        for pid in observed.lines() {
            stopped(pid, false);
        }
    }
}

fn reply(id: u32, tag: u8, body: &[u8]) -> Vec<u8> {
    [
        id.to_be_bytes().as_slice(),
        &[tag],
        &(body.len() as u32).to_be_bytes(),
        body,
    ]
    .concat()
}
fn shell_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("\\{b:03o}")).collect()
}
fn identity() -> Vec<u8> {
    [b"AES3".as_slice(), ae_node::release::BUILD.as_bytes()].concat()
}

#[test]
fn worker_session_rejects_bad_frames_and_checks_final_exit() {
    let mut too_big = reply(0, 0, b"");
    too_big[5..9].copy_from_slice(&((ae_node::configuration::MAX_BYTES + 1) as u32).to_be_bytes());
    for (name, bytes, exit, limit) in [
        ("wrong-id", reply(1, 0, b"{}"), 0, false),
        ("unknown-tag", reply(0, 4, b""), 0, false),
        ("error-with-body", reply(0, 1, b"{}"), 0, false),
        ("oversized", too_big, 0, true),
        ("short-header", vec![0; 4], 0, false),
        ("short-body", reply(0, 0, b"{}")[..10].to_vec(), 0, false),
        ("trailing", [reply(0, 0, b"{}"), vec![1]].concat(), 0, false),
        ("late-heap", reply(0, 0, b"{}"), 91, true),
        ("late-heap-after-invalid", reply(0, 1, b""), 91, true),
        ("late-error", reply(0, 0, b"{}"), 1, false),
    ] {
        let dir = Directory::new();
        let worker = dir.0.join("worker");
        let pid = dir.0.join("pid");
        // Short replies must close stdout before reading EOF from the owner.
        let ending = if name.starts_with("short-") {
            "exit 0".to_owned()
        } else {
            format!("/bin/cat >/dev/null\nexit {exit}")
        };
        executable(
            &worker,
            &format!(
                "#!/bin/sh\necho $$ > '{}'\nprintf '{}'\n{ending}\n",
                pid.display(),
                shell_bytes(&[identity(), bytes].concat())
            ),
        );
        let mut options = NetworkSettings::new(worker);
        options.timeout = Duration::from_millis(250);
        let schema = if name == "late-heap-after-invalid" {
            json!({"$schema":"http://json-schema.org/draft-04/schema#", "not":{"$ref":"http://127.0.0.1/schema"}})
        } else {
            json!({"$ref":"http://127.0.0.1/schema"})
        };
        let result = dir.check(schema, json!({}), options);
        assert!(
            if limit {
                matches!(result, Err(Error::Limit(_)))
            } else {
                matches!(result, Err(Error::Unsupported(_)))
            },
            "{name}: {result:?}"
        );
        stopped(&fs::read_to_string(pid).unwrap(), false);
    }
}

#[test]
fn worker_session_shutdown_stops_descendants_and_has_a_drain_bound() {
    for hang in [false, true] {
        let dir = Directory::new();
        let worker = dir.0.join("worker");
        let leader = dir.0.join("leader");
        let descendant = dir.0.join("descendant");
        executable(
            &worker,
            &format!(
                "#!/bin/sh\necho $$ > '{}'\n/bin/sleep 30 >/dev/null &\necho $! > '{}'\nprintf '{}'\n/bin/cat >/dev/null\n{}\n",
                leader.display(),
                descendant.display(),
                shell_bytes(&[identity(), reply(0, 0, b"{}")].concat()),
                if hang { "wait" } else { "exit 0" }
            ),
        );
        let now = Instant::now();
        let result = dir.check(
            json!({"$ref":"http://127.0.0.1/schema"}),
            json!({}),
            NetworkSettings::new(worker),
        );
        assert!(
            if hang {
                matches!(result, Err(Error::Limit(_)))
            } else {
                result.is_ok()
            },
            "{result:?}"
        );
        assert!(now.elapsed() < Duration::from_secs(3));
        stopped(&fs::read_to_string(leader).unwrap(), false);
        stopped(&fs::read_to_string(descendant).unwrap(), true);
    }
}

struct Worker {
    child: Option<Child>,
    input: Option<PipeWriter>,
    output: PipeReader,
    identified: bool,
}
impl Worker {
    fn new() -> Self {
        let (output, child_output) = std::io::pipe().unwrap();
        let (child_input, input) = std::io::pipe().unwrap();
        fcntl_setfl(&output, fcntl_getfl(&output).unwrap() | OFlags::NONBLOCK).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_ae-schema-fetch"));
        command
            .arg("--stdio-v3")
            .stdin(Stdio::from(child_input))
            .stdout(Stdio::from(child_output))
            .stderr(Stdio::null());
        Self {
            child: Some(Child::spawn(command).unwrap()),
            input: Some(input),
            output,
            identified: false,
        }
    }
    fn write(&mut self, bytes: &[u8]) {
        assert!(bytes.len() < 8192);
        let _ = self.input.as_mut().unwrap().write_all(bytes);
    }
    fn read(&mut self, bytes: &mut [u8]) {
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut at = 0;
        while at < bytes.len() {
            assert!(Instant::now() < deadline, "worker response timed out");
            match self.output.read(&mut bytes[at..]) {
                Ok(0) => panic!("early EOF"),
                Ok(n) => at += n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(1))
                }
                Err(e) => panic!("{e}"),
            }
        }
    }
    fn reply(&mut self) -> (u32, u8, Vec<u8>) {
        if !self.identified {
            let mut bytes = [0; 68];
            self.read(&mut bytes);
            assert_eq!(bytes.as_slice(), identity());
            self.identified = true;
        }
        let mut header = [0; 9];
        self.read(&mut header);
        let len = u32::from_be_bytes(header[5..].try_into().unwrap()) as usize;
        assert!(len <= 4096);
        let mut body = vec![0; len];
        self.read(&mut body);
        (
            u32::from_be_bytes(header[..4].try_into().unwrap()),
            header[4],
            body,
        )
    }
    fn finish(mut self) -> (ExitStatus, Vec<u8>) {
        self.input.take();
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut output = Vec::new();
        loop {
            assert!(Instant::now() < deadline);
            let mut buffer = [0; 1024];
            match self.output.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => {
                    output.extend_from_slice(&buffer[..n]);
                    assert!(output.len() <= 4096);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(1))
                }
                Err(e) => panic!("{e}"),
            }
        }
        while !self.child.as_mut().unwrap().exited().unwrap() {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
        }
        (self.child.take().unwrap().finish().unwrap(), output)
    }
}
fn frame(value: Value) -> Vec<u8> {
    let bytes = value.to_string().into_bytes();
    [(bytes.len() as u32).to_be_bytes().as_slice(), &bytes].concat()
}
fn boot(paths: Value) -> Vec<u8> {
    frame(json!({"version":3,"build":ae_node::release::BUILD,"roots":[],"trust_paths":paths}))
}
fn request(id: u32, url: &str) -> Vec<u8> {
    frame(json!({"id":id,"url":url,"maximum":4096}))
}

#[test]
fn actual_worker_checks_sequence_bounds_and_retries_unloaded_trust() {
    let bootstrap = boot(Value::Null);
    let invalid = request(0, "file://not-http");
    for bytes in [
        vec![],
        vec![0, 0],
        (262145u32).to_be_bytes().to_vec(),
        frame(json!({"version":1,"roots":[]})),
        [bootstrap.clone(), request(1, "file://not-http")].concat(),
        [bootstrap.clone(), invalid.clone(), invalid.clone()].concat(),
        [
            bootstrap.clone(),
            (0..65)
                .flat_map(|i| request(i, "file://not-http"))
                .collect(),
        ]
        .concat(),
        [bootstrap.clone(), vec![0, 0, 0, 10, 1]].concat(),
    ] {
        let mut worker = Worker::new();
        worker.write(&bytes);
        let (status, _) = worker.finish();
        assert_eq!(status.code(), Some(2));
    }
    let mut worker = Worker::new();
    worker.write(&[bootstrap, invalid.clone(), request(1, "file://not-http")].concat());
    assert_eq!(worker.reply(), (0, 1, vec![]));
    assert_eq!(worker.reply(), (1, 1, vec![]));
    let (status, bytes) = worker.finish();
    assert!(status.success() && bytes.is_empty());
    let dir = Directory::new();
    let roots = dir.0.join("roots.pem");
    fs::write(&roots, b"").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/schema", listener.local_addr().unwrap());
    let server = Server::new(
        listener,
        false,
        BTreeMap::from([("/schema".into(), response(200, b"{}"))]),
        vec![],
    );
    let mut worker = Worker::new();
    worker.write(&boot(json!([roots])));
    worker.write(&request(0, &url));
    assert_eq!(worker.reply(), (0, 1, vec![]));
    assert!(server.requests.lock().unwrap().is_empty());
    fs::write(&roots, pem()).unwrap();
    worker.write(&request(1, &url));
    assert_eq!(worker.reply(), (1, 0, b"{}".to_vec()));
    fs::remove_file(&roots).unwrap();
    worker.write(&request(2, &url));
    assert_eq!(worker.reply(), (2, 0, b"{}".to_vec()));
    let (status, bytes) = worker.finish();
    assert!(status.success() && bytes.is_empty());
}

#[test]
fn mismatched_worker_builds_fail_before_fetch_and_cannot_be_negated() {
    let dir = Directory::new();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/schema", listener.local_addr().unwrap());
    let server = Server::new(
        listener,
        false,
        BTreeMap::from([("/schema".into(), response(200, b"{}"))]),
        vec![],
    );
    for bootstrap in [
        json!({"version":2,"roots":[]}),
        json!({"version":3,"roots":[]}),
        json!({"version":3,"build":"0".repeat(64),"roots":[]}),
    ] {
        let mut worker = Worker::new();
        worker.write(&[frame(bootstrap), request(0, &url)].concat());
        let (status, output) = worker.finish();
        assert_eq!(status.code(), Some(2));
        assert!(output.is_empty());
    }
    assert!(server.requests.lock().unwrap().is_empty());
    for (name, header) in [
        (
            "old",
            [b"AES2".as_slice(), ae_node::release::BUILD.as_bytes()].concat(),
        ),
        ("short", identity()[..60].to_vec()),
        ("mismatch", [b"AES3".as_slice(), &[b'0'; 64]].concat()),
    ] {
        for negate in [false, true] {
            let path = dir.0.join(name);
            let (bytes, ending) = if name == "short" {
                (header.clone(), "exit 0")
            } else {
                (
                    [header.clone(), reply(0, 0, b"{}")].concat(),
                    "/bin/cat >/dev/null",
                )
            };
            executable(
                &path,
                &format!("#!/bin/sh\nprintf '{}'\n{ending}\n", shell_bytes(&bytes)),
            );
            let reference = json!({"$ref":url});
            let schema = if negate {
                json!({"$schema":"http://json-schema.org/draft-04/schema#","not":reference})
            } else {
                reference
            };
            assert!(matches!(
                dir.check(schema, json!({}), NetworkSettings::new(path)),
                Err(Error::Unsupported(_))
            ));
        }
    }
    assert!(server.requests.lock().unwrap().is_empty());
}
