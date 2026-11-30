#![cfg(unix)]
use ae_node::configuration::{
    Error,
    custom::{self, NetworkSettings},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
const CA: &[u8] = include_bytes!("fixtures/schema_http/ca.der");
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-schema-http-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn check(&self, schema: Value, value: Value, settings: NetworkSettings) -> Result<(), Error> {
        fs::write(self.0.join("schema.json"), schema.to_string()).unwrap();
        fs::write(self.0.join("input.json"), value.to_string()).unwrap();
        custom::check_files_with_network(
            &self.0.join("input.json"),
            &self.0.join("schema.json"),
            settings,
        )
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn settings() -> NetworkSettings {
    NetworkSettings::new(PathBuf::from(env!("CARGO_BIN_EXE_ae-schema-fetch")))
}
fn response(status: u16, body: &[u8]) -> Vec<u8> {
    [
        format!(
            "HTTP/1.1 {status} Fixture\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
            body.len()
        )
        .as_bytes(),
        body,
    ]
    .concat()
}
trait Stream: Read + Write {}
impl<T: Read + Write> Stream for T {}
type RequestHook = Box<dyn Fn(&str) + Send>;
struct Server {
    stop: Arc<AtomicBool>,
    task: Option<thread::JoinHandle<()>>,
    requests: Arc<Mutex<Vec<String>>>,
    errors: Arc<Mutex<Vec<String>>>,
}
impl Server {
    fn new(
        listener: TcpListener,
        tls: bool,
        routes: BTreeMap<String, Vec<u8>>,
        replacements: Vec<(String, String)>,
    ) -> Self {
        Self::with_sequences(listener, tls, routes, replacements, BTreeMap::new())
    }
    fn with_sequences(
        listener: TcpListener,
        tls: bool,
        routes: BTreeMap<String, Vec<u8>>,
        replacements: Vec<(String, String)>,
        sequences: BTreeMap<String, Vec<Vec<u8>>>,
    ) -> Self {
        Self::with_hook(listener, tls, routes, replacements, sequences, None)
    }
    fn with_hook(
        listener: TcpListener,
        tls: bool,
        routes: BTreeMap<String, Vec<u8>>,
        replacements: Vec<(String, String)>,
        sequences: BTreeMap<String, Vec<Vec<u8>>>,
        hook: Option<RequestHook>,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let log = requests.clone();
        let errors = Arc::new(Mutex::new(Vec::new()));
        let diagnostics = errors.clone();
        listener.set_nonblocking(true).unwrap();
        let tls = tls.then(|| {
            Arc::new(
                rustls::ServerConfig::builder_with_provider(Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![
                        include_bytes!("fixtures/schema_http/server.der")
                            .to_vec()
                            .into(),
                        CA.to_vec().into(),
                    ],
                    rustls::pki_types::PrivatePkcs8KeyDer::from(
                        include_bytes!("fixtures/schema_http/server-key.der").to_vec(),
                    )
                    .into(),
                )
                .unwrap(),
            )
        });
        let task = thread::spawn(move || {
            let mut counts: BTreeMap<String, usize> = BTreeMap::new();
            while !stopped.load(Ordering::Acquire) {
                let (socket, _) = match listener.accept() {
                    Ok(v) => v,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1));
                        continue;
                    }
                    Err(e) => panic!("fixture listener: {e}"),
                };
                socket.set_nonblocking(false).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                socket
                    .set_write_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut stream: Box<dyn Stream> = if let Some(tls) = &tls {
                    Box::new(rustls::StreamOwned::new(
                        rustls::ServerConnection::new(tls.clone()).unwrap(),
                        socket,
                    ))
                } else {
                    Box::new(socket)
                };
                let mut bytes = Vec::new();
                let mut buffer = [0; 4096];
                while !bytes.windows(4).any(|w| w == b"\r\n\r\n") && bytes.len() < 32768 {
                    match stream.read(&mut buffer) {
                        Ok(0) => break,
                        Err(e) => {
                            diagnostics.lock().unwrap().push(e.to_string());
                            break;
                        }
                        Ok(n) => bytes.extend_from_slice(&buffer[..n]),
                    }
                }
                let Ok(request) = String::from_utf8(bytes) else {
                    continue;
                };
                let Some(path) = request
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                else {
                    continue;
                };
                log.lock().unwrap().push(request.clone());
                if let Some(hook) = &hook {
                    hook(path);
                }
                if path == "/stall" {
                    thread::sleep(Duration::from_millis(500));
                    continue;
                }
                let raw = if let Some(sequence) = sequences.get(path) {
                    let index = counts.entry(path.into()).or_default();
                    let raw = sequence[(*index).min(sequence.len() - 1)].clone();
                    *index += 1;
                    raw
                } else {
                    routes
                        .get(path)
                        .cloned()
                        .unwrap_or_else(|| response(404, b"{}"))
                };
                let mut raw = raw;
                for (from, to) in &replacements {
                    let mut replaced = Vec::new();
                    let mut rest = raw.as_slice();
                    while let Some(index) =
                        rest.windows(from.len()).position(|w| w == from.as_bytes())
                    {
                        replaced.extend_from_slice(&rest[..index]);
                        replaced.extend_from_slice(to.as_bytes());
                        rest = &rest[index + from.len()..];
                    }
                    replaced.extend_from_slice(rest);
                    raw = replaced;
                }
                let _ = stream.write_all(&raw);
                let _ = stream.flush();
            }
        });
        Self {
            stop,
            task: Some(task),
            requests,
            errors,
        }
    }
}

#[path = "schema_http/address.rs"]
mod address;
#[path = "schema_http/session.rs"]
mod session;
#[path = "schema_http/wire.rs"]
mod wire;
impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.task.take().unwrap().join().unwrap();
    }
}

#[test]
fn native_http_and_tls_schema_acceptance() {
    let cases: Value =
        serde_json::from_str(include_str!("fixtures/schema_http/native.json")).unwrap();
    let plain = TcpListener::bind("127.0.0.1:0").unwrap();
    let secure = TcpListener::bind("127.0.0.1:0").unwrap();
    let authority = plain.local_addr().unwrap().to_string();
    let http = format!("http://{authority}");
    let https = format!("https://{}", secure.local_addr().unwrap());
    let replacements = vec![
        ("@HTTP@".into(), http.clone()),
        ("@HTTPS@".into(), https),
        ("@AUTHORITY@".into(), authority),
        (
            "@PORT@".into(),
            plain.local_addr().unwrap().port().to_string(),
        ),
    ];
    let mut routes = BTreeMap::new();
    let mut sequences = BTreeMap::new();
    for case in cases.as_array().unwrap() {
        for (path, raw) in case["routes"].as_object().unwrap() {
            let path = format!("/{}/{}", case["name"].as_str().unwrap(), path);
            if let Some(raw) = raw.as_str() {
                routes.insert(path, STANDARD.decode(raw).unwrap());
            } else {
                sequences.insert(
                    path,
                    raw.as_array()
                        .unwrap()
                        .iter()
                        .map(|v| STANDARD.decode(v.as_str().unwrap()).unwrap())
                        .collect(),
                );
            }
        }
    }
    routes.insert(
        "/destination/schema".into(),
        response(200, br#"{"properties":{"x":{"$ref":"child.json"}}}"#),
    );
    let server = Server::with_sequences(
        plain,
        false,
        routes.clone(),
        replacements.clone(),
        sequences.clone(),
    );
    let tls_server = Server::with_sequences(secure, true, routes, replacements.clone(), sequences);
    let dir = Directory::new();
    let mut differences = Vec::new();
    for case in cases.as_array().unwrap() {
        server.requests.lock().unwrap().clear();
        let mut expanded = case.to_string();
        for (from, to) in &replacements {
            expanded = expanded.replace(from, to);
        }
        let expanded: Value = serde_json::from_str(&expanded).unwrap();
        let mut options = settings();
        if case["trust"] == true {
            options.additional_roots.push(CA.into());
        }
        let result = dir.check(
            expanded["schema"].clone(),
            expanded["value"].clone(),
            options,
        );
        if result.is_ok() != case["ok"].as_bool().unwrap() {
            differences.push(format!(
                "{} expected {} got {result:?}; TLS errors {:?}; TLS requests {:?}",
                case["name"],
                case["ok"],
                tls_server.errors.lock().unwrap(),
                tls_server.requests.lock().unwrap()
            ));
        }
        if case["name"] == "cache" {
            assert_eq!(server.requests.lock().unwrap().len(), 1);
        }
        if case["name"] == "credentials" {
            assert!(
                server.requests.lock().unwrap()[0]
                    .contains("Authorization: Basic Zml4dHVyZTpwYXNzd29yZA==")
            );
        }
        if case["name"] == "redirect-base" {
            let paths: Vec<_> = server
                .requests
                .lock()
                .unwrap()
                .iter()
                .map(|r| {
                    r.lines()
                        .next()
                        .unwrap()
                        .split_whitespace()
                        .nth(1)
                        .unwrap()
                        .to_owned()
                })
                .collect();
            assert_eq!(
                paths,
                [
                    "/redirect-base/start",
                    "/destination/schema",
                    "/redirect-base/child.json"
                ]
            );
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences\n{}",
        differences.len(),
        differences.join("\n")
    );
}

#[test]
fn both_checker_commands_retrieve_remote_schemas_without_node_startup() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/schema", listener.local_addr().unwrap());
    let _server = Server::new(
        listener,
        false,
        BTreeMap::from([("/schema".into(), response(200, br#"{"type":"object"}"#))]),
        vec![],
    );
    let dir = Directory::new();
    fs::write(dir.0.join("input.json"), "{}").unwrap();
    fs::write(dir.0.join("schema.json"), json!({"$ref":url}).to_string()).unwrap();
    for binary in [
        env!("CARGO_BIN_EXE_ae-check-config"),
        env!("CARGO_BIN_EXE_ae-node"),
    ] {
        let mut c = Command::new(binary);
        c.current_dir(&dir.0).env_clear();
        if binary == env!("CARGO_BIN_EXE_ae-node") {
            c.arg("check_config");
        }
        let output = c.args(["input.json", "schema.json"]).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty());
    }
    assert!(!dir.0.join("chain").exists());
}

#[test]
fn native_certificate_paths_control_tls_and_keep_limits_unnegatable() {
    let directory = Directory::new();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("https://{}/schema", listener.local_addr().unwrap());
    let _server = Server::new(
        listener,
        true,
        BTreeMap::from([("/schema".into(), response(200, b"{}"))]),
        vec![],
    );
    let ca = directory.0.join("ca.pem");
    fs::write(
        &ca,
        format!(
            "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
            STANDARD.encode(CA)
        ),
    )
    .unwrap();
    let invalid = directory.0.join("empty.pem");
    fs::write(&invalid, b"").unwrap();
    let mut options = settings();
    options.trust_paths = Some(vec![invalid.clone(), ca.clone()]);
    directory
        .check(json!({"$ref": url}), json!({}), options)
        .unwrap();
    let pkcs8: Value =
        serde_json::from_str(include_str!("fixtures/schema_http/pkcs8.json")).unwrap();
    fs::OpenOptions::new()
        .append(true)
        .open(&ca)
        .unwrap()
        .write_all(&STANDARD.decode(pkcs8[0]["pem"].as_str().unwrap()).unwrap())
        .unwrap();
    let mut options = settings();
    options.trust_paths = Some(vec![ca]);
    assert!(
        directory
            .check(json!({"$ref": url}), json!({}), options)
            .is_err()
    );
    let mut options = settings();
    options.trust_paths = Some(vec![directory.0.clone()]);
    directory
        .check(json!({"$ref": url}), json!({}), options)
        .unwrap();
    let mut options = settings();
    options.trust_paths = Some(vec![invalid.clone()]);
    assert!(
        directory
            .check(json!({"$ref": url}), json!({}), options)
            .is_err()
    );
    fs::File::create(&invalid)
        .unwrap()
        .set_len((16 << 20) + 1)
        .unwrap();
    let mut options = settings();
    options.trust_paths = Some(vec![invalid]);
    assert!(matches!(
        directory.check(
            json!({"$schema":"http://json-schema.org/draft-04/schema#", "not":{"$ref":url}}),
            json!({}),
            options
        ),
        Err(Error::Limit(_))
    ));
}

#[test]
fn remote_limits_cannot_be_negated_and_redirects_do_not_forward_credentials() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let raw = format!(
        "HTTP/1.1 302 Found\r\nLocation: http://localhost:{}/final\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        address.port()
    );
    let routes = BTreeMap::from([
        ("/redirect".into(), raw.into_bytes()),
        ("/final".into(), response(200, b"{}")),
        (
            "/large".into(),
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                ae_node::configuration::MAX_BYTES + 1
            )
            .into_bytes(),
        ),
    ]);
    let server = Server::new(listener, false, routes, vec![]);
    let dir = Directory::new();
    let draft = "http://json-schema.org/draft-04/schema#";
    assert!(
        dir.check(
            json!({"$ref":format!("http://fixture:password@{address}/redirect")}),
            json!({}),
            settings()
        )
        .is_ok()
    );
    let requests = server.requests.lock().unwrap().clone();
    assert!(requests[0].contains("Authorization:"));
    assert!(!requests[1].contains("Authorization:"));
    assert!(matches!(
        dir.check(
            json!({"$schema":draft,"not":{"$ref":format!("http://{address}/large")}}),
            json!({}),
            settings()
        ),
        Err(Error::Limit(_))
    ));
    let mut options = settings();
    options.timeout = Duration::from_millis(100);
    let start = Instant::now();
    let result = dir.check(
        json!({"$schema":draft,"not":{"$ref":format!("http://{address}/stall")}}),
        json!({}),
        options,
    );
    assert!(
        matches!(result, Err(Error::Limit("schema network deadline"))),
        "{result:?}, elapsed {:?}, requests {:?}",
        start.elapsed(),
        server.requests.lock().unwrap()
    );
    assert!(start.elapsed() < Duration::from_secs(3));
    let mut options = settings();
    options.additional_roots = vec![b"invalid".to_vec()];
    assert!(matches!(
        dir.check(
            json!({"$schema":draft,"not":{"$ref":format!("http://{address}/final")}}),
            json!({}),
            options
        ),
        Err(Error::Unsupported(_))
    ));
}

#[test]
fn schema_worker_deadline_reaps_leader_and_descendant_and_heap_exit_stays_a_limit() {
    use std::os::unix::fs::PermissionsExt;
    let dir = Directory::new();
    let script = dir.0.join("worker");
    let leader = dir.0.join("leader");
    let descendant = dir.0.join("descendant");
    fs::write(
        &script,
        format!(
            "#!/bin/sh\necho $$ > '{}'\n/bin/sleep 30 &\necho $! > '{}'\nwait\n",
            leader.display(),
            descendant.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
    let mut options = NetworkSettings::new(script.clone());
    options.timeout = Duration::from_millis(250);
    let schema = json!({"$schema":"http://json-schema.org/draft-04/schema#","not":{"$ref":"http://127.0.0.1/schema"}});
    assert!(matches!(
        dir.check(schema.clone(), json!({}), options),
        Err(Error::Limit("schema network deadline"))
    ));
    let pid = fs::read_to_string(&leader).unwrap();
    let status = Command::new("ps")
        .args(["-o", "stat=", "-p", pid.trim()])
        .output()
        .unwrap();
    assert!(status.status.success() || status.status.code() == Some(1));
    assert!(status.stdout.is_empty());
    // The unreaped leader's group identity is retained through group kill.
    // A descendant may briefly be an OS-reparented zombie; it must not run.
    let pid = fs::read_to_string(&descendant).unwrap();
    let status = Command::new("ps")
        .args(["-o", "stat=", "-p", pid.trim()])
        .output()
        .unwrap();
    assert!(
        status.stdout.is_empty()
            || String::from_utf8_lossy(&status.stdout)
                .trim()
                .starts_with('Z')
    );
    fs::write(&script, "#!/bin/sh\nexit 91\n").unwrap();
    assert!(matches!(
        dir.check(schema, json!({}), NetworkSettings::new(script)),
        Err(Error::Limit("schema worker heap"))
    ));
}
