use super::*;
use chain::on_demand::{self, control, runtime};

struct Paused(Arc<PreparationGate>);
impl producer::Clock for Paused {
    fn now(&self) -> Result<(u64, Instant), producer::Error> {
        generator::Clock::unix_millis(self.0.as_ref());
        producer::SystemClock.now()
    }
}
fn gate() -> Arc<PreparationGate> {
    Arc::new(PreparationGate(
        std::sync::Mutex::new(false),
        std::sync::Condvar::new(),
    ))
}

#[tokio::test]
async fn queries_observe_mailbox_position_retain_credits_and_close_with_original_owner() {
    let mut node = Mixed::new(1, 3).await;
    node.fixture
        .db
        .rollback(repo::rollback::Target::Height(2), Default::default())
        .unwrap();
    node.caught_up();
    node.stop();
    let blocked = gate();
    node.worker = Some(
        producer::Worker::spawn(
            &node.importer,
            node.generator.as_ref().unwrap().client(),
            node.keys.as_ref().unwrap().client(),
            producer::Config {
                control_requests: 2,
                ..Default::default()
            },
            Paused(blocked.clone()),
        )
        .unwrap(),
    );
    let release = OpenPreparation(blocked);
    let client = node.client();
    let before = client.query_consensus().unwrap().unwrap();
    let admitted = node
        .importer
        .import_synced_block(node.fixture.blocks[3].encode().unwrap(), WALL)
        .unwrap();
    // Import submission acquires its producer queue position asynchronously.
    until(|| client.status().controls_pending == 3);
    let after = client.query_consensus().unwrap().unwrap();
    assert!(before.revision() < after.revision());
    assert!(before.poll().is_none() && after.poll().is_none());
    assert!(client.query_consensus().unwrap().is_none());
    let revision = node.fixture.db.view().unwrap().status().revision;
    drop(release);
    let admitted = admitted.wait().await.unwrap();
    let chain::Outcome::Committed {
        revision: committed,
    } = admitted.accepted[0].outcome
    else {
        panic!("expected new insertion")
    };
    until(|| after.poll().is_some());
    let first = before.poll().unwrap().unwrap();
    let second = after.poll().unwrap().unwrap();
    assert_eq!(
        (first.algorithm, first.observed_revision),
        (Cuckoo, revision)
    );
    assert_eq!(
        (second.algorithm, second.observed_revision),
        (OnDemand, committed)
    );
    assert!(!client.status().enabled);
    assert!(client.query_consensus().unwrap().is_none());
    drop(before);
    let available = client.query_consensus().unwrap().unwrap();
    until(|| available.poll().is_some());
    assert_eq!(available.poll().unwrap().unwrap(), second);
    node.stop();
    assert_eq!(after.poll().unwrap().unwrap(), second);
    assert!(matches!(
        client.query_consensus(),
        Err(producer::Error::Closed)
    ));

    // A new owner at height S-1 starts in Cuckoo. An earlier owner's completed
    // query remains unchanged, and a queued query cannot migrate on shutdown.
    let blocked = gate();
    node.worker = Some(
        producer::Worker::spawn(
            &node.importer,
            node.generator.as_ref().unwrap().client(),
            node.keys.as_ref().unwrap().client(),
            Default::default(),
            Paused(blocked.clone()),
        )
        .unwrap(),
    );
    let release = OpenPreparation(blocked);
    let replacement = node.client();
    assert_eq!(replacement.status().active_consensus, Cuckoo);
    let pending = replacement.query_consensus().unwrap().unwrap();
    assert!(pending.poll().is_none());
    replacement.request_shutdown();
    drop(release);
    node.stop();
    assert_eq!(pending.poll(), Some(Err(producer::Error::Closed)));
    assert_eq!(after.poll().unwrap().unwrap(), second);
}

async fn command(
    client: &on_demand::service::Client,
    command: control::Command,
) -> Arc<on_demand::service::Completion> {
    let result = client.submit(command).unwrap().wait().await.unwrap();
    assert!(client.acknowledge(&result));
    assert!(!result.result.as_ref().unwrap().recovery_required);
    assert!(client.status().accepting);
    result
}
async fn native_commands(client: &on_demand::service::Client, switch: u64, stage: &str) {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../../tests/fixtures/erlang_consensus_commands.json"
    ))
    .unwrap();
    let rows: Vec<_> = native["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["switch"] == switch && row["stage"] == stage)
        .collect();
    assert!(!rows.is_empty());
    for row in rows {
        let result = command(
            client,
            control::Command::Blocks {
                count: row["count"].as_i64().unwrap(),
                kind: control::Kind::Key,
            },
        )
        .await;
        let report = result.result.as_ref().unwrap();
        let actual = match &report.command.result {
            Ok(control::Reply::Blocks(blocks)) if blocks.is_empty() => "ok_empty",
            Err(control::Error::Host(runtime::Error::UnsupportedConsensus)) => "unsupported",
            Err(control::Error::FunctionClause) => "function_clause",
            other => panic!("unexpected native command result: {other:?}"),
        };
        assert_eq!(actual, row["result"].as_str().unwrap());
        assert!(report.admissions.is_empty() && report.command.produced.is_empty());
    }
}

fn empty() -> control::Command {
    control::Command::Blocks {
        count: 0,
        kind: control::Kind::Key,
    }
}

#[tokio::test]
async fn shared_commands_follow_activation_and_rollback_without_poisoning_service() {
    for index in 0..2 {
        let switch = if index == 0 { 2 } else { 4 };
        let mut node = Mixed::new(index, switch - 1).await;
        node.stop();
        let beneficiary = AccountPublicKey([41; 32]);
        node.worker = Some(
            producer::Worker::spawn_with_commands(
                &node.importer,
                node.generator.as_ref().unwrap().client(),
                node.keys.as_ref().unwrap().client(),
                producer::Config {
                    control_requests: 1,
                    ..Default::default()
                },
                producer::SystemClock,
                Some(producer::mining::Inputs {
                    snapshots: node._snapshots.clone(),
                    config: producer::mining::Config::new(beneficiary),
                    clock: Arc::new(generator::SystemClock),
                }),
                producer::CommandInputs {
                    snapshots: node._snapshots.clone(),
                    pool: node.pool.as_ref().unwrap().client(),
                    config: on_demand::Config::new(beneficiary),
                    clock: Arc::new(generator::SystemClock),
                },
            )
            .unwrap(),
        );
        let producer = node.client();
        let commands = producer.commands().unwrap();
        native_commands(&commands, switch as u64, "startup").await;
        node.import(switch - 1).await.unwrap();
        native_commands(&commands, switch as u64, "known").await;
        node.import(switch).await.unwrap();
        native_commands(&commands, switch as u64, "queued_after_insertion").await;
        native_commands(&commands, switch as u64, "activated").await;

        // A retained query fills the shared control credit. The accepted
        // command waits without dispatching work or losing its own receipt.
        let held = producer.query_consensus().unwrap().unwrap();
        until(|| held.poll().is_some());
        let tip = node.fixture.db.view().unwrap().status().tip;
        let pending = commands.submit(control::Command::Key).unwrap();
        until(|| commands.status().active == Some(pending.accepted().id));
        assert!(pending.try_result().unwrap().is_none());
        assert_eq!(node.fixture.db.view().unwrap().status().tip, tip);
        drop(held);
        let result = pending.wait().await.unwrap();
        assert!(commands.acknowledge(&result));
        let report = result.result.as_ref().unwrap();
        assert!(!report.recovery_required);
        let control::Reply::Block(block) = report.command.result.as_ref().unwrap() else {
            panic!()
        };
        let Block::Key(key) = block.as_ref() else {
            panic!()
        };
        assert_eq!(key.common.height, (switch + 1) as u64);
        assert_eq!(key.target, ae_consensus::on_demand::TAG);
        assert_eq!(report.admissions.len(), 1);
        assert!(report.admissions[0].result.is_ok());
        assert_eq!(
            node.fixture.db.view().unwrap().status().tip,
            Some(block.hash().unwrap())
        );
        assert!(!producer.status().enabled);
        drop(result);

        node.fixture
            .db
            .rollback(
                repo::rollback::Target::Height((switch - 1) as u64),
                Default::default(),
            )
            .unwrap();
        // No manual catch-up: command selection must consume the rollback.
        native_commands(&commands, switch as u64, "rollback").await;
        node.import(switch).await.unwrap();
        native_commands(&commands, switch as u64, "reactivated").await;
        node.stop();
        assert!(matches!(
            commands.submit(empty()),
            Err(rejected) if rejected.error == on_demand::service::Error::Closed
        ));
    }
}
