use super::*;
use ae_chain::repository::{self, retention::Tree};
use ae_storage::gc::worker::Client;
use ae_sync::chain;
use std::time::Instant;

pub(super) const PROGRESS: u8 = 2;

async fn progress(socket: &mut UnixStream, text: &str) -> io::Result<()> {
    tokio::time::timeout(IO_TIMEOUT, async {
        socket.write_u8(PROGRESS).await?;
        write_frame(socket, text.as_bytes(), RESPONSE_BYTES).await
    })
    .await
    .map_err(|_| io::ErrorKind::TimedOut)?
}

fn current(
    parent: &runtime::Handle,
    importer: &Arc<chain::Importer>,
    owner: Option<&Client>,
) -> bool {
    if !parent.status().ready || !parent.importer().is_some_and(|i| Arc::ptr_eq(&i, importer)) {
        return false;
    }
    match (owner, parent.worker_bindings().and_then(|b| b.gc)) {
        (None, None) => true,
        (Some(owner), Some(binding)) => {
            binding
                .current()
                .is_some_and(|live| owner.same_worker(&live))
                && owner
                    .info()
                    .is_some_and(|i| i.running && !i.enabled && !i.faulted)
        }
        _ => false,
    }
}

fn failure(error: chain::Error) -> &'static str {
    match error {
        chain::Error::Storage(repository::Error::Trie(ae_trie::Error::MissingNode(_))) => {
            "hash_not_present_in_db"
        }
        chain::Error::Storage(repository::Error::Trie(ae_trie::Error::HashMismatch(_))) => {
            "corrupted_db_node"
        }
        chain::Error::Storage(
            repository::Error::ResourceLimit
            | repository::Error::Trie(ae_trie::Error::ResourceLimit),
        ) => "resource_limit",
        chain::Error::Storage(repository::Error::Pruned { .. }) => "pruned",
        chain::Error::Storage(_) => "invalid_state",
        chain::Error::Busy => "jobs_error",
        chain::Error::Timeout => "timeout",
        _ => "unavailable",
    }
}

async fn run(
    socket: &mut UnixStream,
    generation: &Arc<Generation>,
    worker: &blocking::Pool,
    selected: Option<Tree>,
    timeout: Duration,
) -> io::Result<Response> {
    let parent = &generation.parent;
    let unavailable = || Response::error("Database scan unavailable");
    let Some(importer) = parent.importer() else {
        return Ok(unavailable());
    };
    let workers = parent.worker_bindings();
    let queue = workers.as_ref().and_then(|w| w.gc_scan.clone());
    let owner = match workers.and_then(|w| w.gc) {
        Some(binding) => {
            // The escript requires an explicit false from gc_enabled/0.
            let client = binding.current();
            if !client
                .as_ref()
                .and_then(Client::info)
                .is_some_and(|i| i.running && !i.enabled && !i.faulted)
            {
                return Ok(Response::ok(
                    "Aborted! Scan is only available when Garbage Collect is OFF!\n".into(),
                ));
            }
            client
        }
        None => None,
    };
    let valid = || current(parent, &importer, owner.as_ref());
    for (name, tree) in scan::TREES {
        if selected.is_some_and(|t| t != tree) {
            continue;
        }
        if !valid() {
            return Ok(unavailable());
        }
        progress(socket, &format!("Start scan of {name}\n.")).await?;
        let start = Instant::now();
        // Retain the generation through the last blocking read. Mode
        // changes wait for this lease even if the client has disconnected.
        let lease = generation.clone();
        let reader = importer.clone();
        let gc = owner.clone();
        let result = match importer.scan_key_tree(worker, tree, queue.clone(), timeout, move || {
            !*lease.stopped.borrow() && current(&lease.parent, &reader, gc.as_ref())
        }) {
            Ok(ticket) => {
                let wait = ticket.wait();
                tokio::pin!(wait);
                loop {
                    tokio::select! {
                        result = &mut wait => break result,
                        _ = tokio::time::sleep(Duration::from_secs(3)) => progress(socket, ".").await?,
                    }
                }
            }
            Err(error) => Err(error),
        };
        if !valid() {
            return Ok(unavailable());
        }
        let report = match result {
            Ok(nodes) => format!(
                "\nScan of {name} SUCCESSFUL took {:.1}s - checked {nodes} DB nodes\n",
                start.elapsed().as_secs_f64()
            ),
            Err(error) => format!("\nScan of {name} FAILED - reasons {}\n", failure(error)),
        };
        progress(socket, &report).await?;
    }
    Ok(Response::ok("\nScan COMPLETE\n".into()))
}

pub(super) async fn serve(
    mut socket: UnixStream,
    generation: Arc<Generation>,
    mut shutdown: watch::Receiver<bool>,
    worker: &blocking::Pool,
    selected: Option<Tree>,
    timeout: Duration,
) {
    let mut retired = generation.stopped.clone();
    let unavailable = || Response::error("Database scan unavailable");
    if *shutdown.borrow() || *retired.borrow() {
        write_response(&mut socket, unavailable()).await;
        return;
    }
    // Dropping the pending ticket cancels the queue wait and the page loop.
    let response = tokio::select! {
        biased;
        _ = shutdown.changed() => unavailable(),
        _ = retired.changed() => unavailable(),
        result = tokio::time::timeout(timeout, run(&mut socket, &generation, worker, selected, timeout)) => match result {
            Ok(Ok(response)) => response,
            Ok(Err(_)) => return,
            Err(_) => Response::error("Admin request timed out"),
        },
    };
    write_response(&mut socket, response).await;
}

#[test]
fn tree_read_failures_preserve_operator_reasons() {
    for (problem, reason) in [
        (
            ae_trie::Error::MissingNode(Hash256::ZERO),
            "hash_not_present_in_db",
        ),
        (
            ae_trie::Error::HashMismatch(Hash256::ZERO),
            "corrupted_db_node",
        ),
    ] {
        assert_eq!(
            failure(chain::Error::Storage(repository::Error::Trie(problem))),
            reason
        );
    }
}
