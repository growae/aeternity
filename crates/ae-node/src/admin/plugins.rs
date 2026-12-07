use super::*;
#[derive(Clone, PartialEq, Eq)]
pub(super) enum Operation {
    List,
    Status(String),
    Call {
        name: String,
        method: String,
        json: String,
    },
}
impl std::fmt::Debug for Operation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::List => f.write_str("PluginList"),
            Self::Status(name) => f.debug_tuple("PluginStatus").field(name).finish(),
            Self::Call { name, method, .. } => f
                .debug_struct("PluginCall")
                .field("name", name)
                .field("method", method)
                .finish_non_exhaustive(),
        }
    }
}
impl Operation {
    #[cfg(unix)]
    pub fn mutates(&self) -> bool {
        matches!(self, Self::Call { .. })
    }
}
pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    if arguments.len() > 7 || arguments.iter().map(String::len).sum::<usize>() > (1 << 20) + 512 {
        return Err(invalid("plugin command limit reached"));
    }
    let name = |index: usize| {
        arguments
            .get(index)
            .filter(|n| !n.is_empty() && n.len() <= 128)
            .cloned()
            .ok_or_else(|| invalid("plugin name required"))
    };
    let (operation, start) = match arguments.get(1).map(String::as_str) {
        Some("list") => (Operation::List, 2),
        Some("status") => (Operation::Status(name(2)?), 3),
        Some("call") => (
            Operation::Call {
                name: name(2)?,
                method: name(3)?,
                json: arguments
                    .get(4)
                    .filter(|s| s.len() <= 1 << 20)
                    .cloned()
                    .ok_or_else(|| invalid("plugin call requires JSON"))?,
            },
            5,
        ),
        _ => return Err(invalid("invalid plugin command")),
    };
    let timeout = match &arguments[start..] {
        [] => 10_000,
        [flag, value] if flag == "-t" => value
            .parse::<u64>()
            .ok()
            .filter(|v| *v <= 60_000)
            .ok_or_else(|| invalid("plugin timeout out of range"))?,
        _ => return Err(invalid("invalid plugin command option")),
    };
    Ok(Request {
        operation: super::Operation::Plugin(operation),
        timeout: Duration::from_millis(timeout),
        arguments,
    })
}
#[cfg(unix)]
pub(super) fn submit(
    handle: Option<&crate::plugins::Handle>,
    operation: Operation,
) -> Result<Pending, Response> {
    let handle = handle.ok_or_else(|| Response::error("Plugin service unavailable"))?;
    match operation {
        Operation::Call { name, method, json } => {
            let arguments = serde_json::from_str(&json)
                .map_err(|_| Response::error("Invalid plugin arguments"))?;
            handle
                .call(&name, &method, arguments)
                .map(Pending::Plugin)
                .map_err(|e| Response::error(&format!("{e}")))
        }
        operation => {
            let status = handle.status();
            let packages = status.packages.into_iter().filter(|p| match &operation { Operation::Status(name) => &p.name == name, _ => true }).map(|p| serde_json::json!({"name":p.name,"version":p.version,"phase":format!("{:?}",p.phase),"process_id":p.process_id,"accepted":p.accepted,"completed":p.completed,"in_flight":p.in_flight,"joined":p.joined,"failure":p.failure.map(|e|e.to_string())})).collect::<Vec<_>>();
            if matches!(operation, Operation::Status(_)) && packages.is_empty() {
                return Err(Response::error("Plugin not selected"));
            }
            Ok(Pending::Reply(Response::ok(format!(
                "{}\n",
                serde_json::json!({"closing":status.closing,"joined":status.joined,"failure":status.failure.map(|e|e.to_string()),"packages":packages})
            ))))
        }
    }
}
#[cfg(unix)]
pub(super) async fn finish(ticket: crate::plugins::Ticket) -> Completed {
    match ticket.wait().await {
        Ok(reply) => {
            let response = match &reply.result {
                Ok(value) => Response::ok(format!(
                    "{}\n",
                    serde_json::json!({"id":reply.id,"result":value})
                )),
                Err(error) => Response::error(&format!("Plugin call {}: {error}", reply.id)),
            };
            Completed {
                response,
                _plugin: Some(reply),
                _peers: None,
                _chain: None,
                _pool: None,
            }
        }
        Err(error) => Response::error(&format!("{error}")).into(),
    }
}
