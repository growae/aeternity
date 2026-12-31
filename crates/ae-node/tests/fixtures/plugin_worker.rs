//! Required executable fixture for ordinary installed-extension lifecycle tests.
//! It speaks the public process protocol and persists only its own counter file.
use ae_node::plugins::protocol::{self, HostFrame, PluginFrame};
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    path::PathBuf,
    time::{Duration, Instant},
};
const LIMIT: usize = 1 << 20;
struct Peer {
    input: io::Stdin,
    output: io::Stdout,
    next: u64,
}
impl Peer {
    fn send(&mut self, frame: PluginFrame) {
        protocol::write(&mut self.output, &frame.value(), LIMIT).unwrap();
    }
    fn read(&mut self) -> HostFrame {
        HostFrame::parse(protocol::read(&mut self.input, LIMIT).unwrap()).unwrap()
    }
    fn host(&mut self, operation: &str, arguments: Value) -> Result<Value, String> {
        self.next += 1;
        let id = self.next;
        self.send(PluginFrame::HostRequest {
            id,
            operation: operation.into(),
            arguments,
        });
        match self.read() {
            HostFrame::HostReply { id: actual, result } if actual == id => result,
            _ => panic!("host response identity"),
        }
    }
}
fn journal(config: &Value, event: &str, name: &str) {
    if let Some(path) = config.get("journal").and_then(Value::as_str) {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        let row = format!("{event}:{name}:{}\n", std::process::id());
        file.write_all(row.as_bytes()).unwrap();
        file.flush().unwrap();
    }
}
fn main() {
    let mut peer = Peer {
        input: io::stdin(),
        output: io::stdout(),
        next: 0,
    };
    let HostFrame::Start {
        name,
        version,
        configuration,
        data_directory,
        log_directory,
    } = peer.read()
    else {
        panic!("start first")
    };
    let config = configuration.unwrap_or_else(|| json!({}));
    if let Some(mode @ ("decline_once" | "decline_twice" | "decline_always")) =
        config.get("mode").and_then(Value::as_str)
    {
        let path = PathBuf::from(config["journal"].as_str().unwrap())
            .with_file_name(format!("{name}.attempts"));
        let attempt = if path.exists() {
            std::fs::read_to_string(&path)
                .unwrap()
                .parse::<u32>()
                .unwrap()
                + 1
        } else {
            1
        };
        std::fs::write(path, attempt.to_string()).unwrap();
        journal(&config, "attempt", &name);
        if attempt == 1 || (attempt == 2 && mode == "decline_twice") || mode == "decline_always" {
            peer.send(PluginFrame::StartFailed);
            return;
        }
    }
    if config.get("mode").and_then(Value::as_str) == Some("hold_start") {
        let gate = PathBuf::from(config["journal"].as_str().unwrap()).with_file_name(&name);
        std::fs::write(gate.with_extension("entered"), b"before ready").unwrap();
        let deadline = Instant::now() + Duration::from_secs(8);
        while !gate.with_extension("release").exists() {
            assert!(Instant::now() < deadline, "startup gate deadline");
            std::thread::sleep(Duration::from_millis(5));
        }
        if gate.with_extension("decline").exists() {
            peer.send(PluginFrame::StartFailed);
            return;
        }
    }
    if config.get("mode").and_then(Value::as_str) == Some("start_failed") {
        peer.send(PluginFrame::StartFailed);
        return;
    }
    let data = PathBuf::from(&data_directory);
    std::fs::create_dir_all(&data).unwrap();
    let counter = data.join("counter.json");
    let mut count: u64 = if counter.exists() {
        serde_json::from_slice(&std::fs::read(&counter).unwrap()).unwrap()
    } else {
        0
    };
    let mut calls = 0u64;
    journal(&config, "start", &name);
    let logged = peer
        .host("log", json!({"level":"info","message":"fixture started"}))
        .unwrap();
    peer.send(PluginFrame::Ready);
    loop {
        match peer.read() {
            HostFrame::Call {
                id,
                method,
                arguments,
            } => {
                calls += 1;
                let result = match method.as_str() {
                    "state" => Ok(
                        json!({"name":name,"version":version,"pid":std::process::id(),"calls":calls,"counter":count,"configuration":config,"logged":logged,"data":data_directory,"log":log_directory}),
                    ),
                    "host" => peer.host(
                        arguments["operation"].as_str().unwrap(),
                        arguments["arguments"].clone(),
                    ),
                    "increment" | "hold_increment" => {
                        if method == "hold_increment" {
                            let gate = PathBuf::from(arguments["gate"].as_str().unwrap());
                            // The waiter reads the request ID as soon as the marker appears.
                            let pending = gate.with_extension("pending");
                            std::fs::write(&pending, id.to_string()).unwrap();
                            std::fs::rename(pending, gate.with_extension("entered")).unwrap();
                            let deadline = Instant::now() + Duration::from_secs(8);
                            while !gate.exists() {
                                assert!(Instant::now() < deadline, "ordinary test gate deadline");
                                std::thread::sleep(Duration::from_millis(5));
                            }
                        }
                        count += arguments.get("amount").and_then(Value::as_u64).unwrap_or(1);
                        std::fs::write(&counter, serde_json::to_vec(&count).unwrap()).unwrap();
                        journal(&config, "call", &name);
                        Ok(json!({"counter":count,"id":id}))
                    }
                    "exit" => return,
                    "reject" => Err("ordinary application refusal".into()),
                    _ => Err("unknown fixture method".into()),
                };
                peer.send(PluginFrame::Reply { id, result });
            }
            HostFrame::Stop => {
                journal(&config, "stop", &name);
                peer.send(PluginFrame::Stopped);
                return;
            }
            _ => panic!("unexpected host frame"),
        }
    }
}
