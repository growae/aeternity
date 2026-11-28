use super::*;
use producer::control;

fn result(client: &producer::Client, ticket: &control::Ticket) -> Arc<control::Completion> {
    let mut result = None;
    until(|| {
        assert!(client.status().failure.is_none(), "{:?}", client.status());
        while let Some(output) = client.front() {
            assert!(client.acknowledge(&output));
        }
        result = ticket.try_result().unwrap();
        result.is_some()
    });
    result.unwrap()
}

#[test]
fn cuckoo_missing_beneficiary_rejects_autostart_without_claiming_the_producer() {
    let node = Node::new(1, false);
    for initial_override in [false, true] {
        let mut config = node.config();
        if initial_override {
            config.initial_control = Some(control::Desired {
                enabled: true,
                ..config.initial()
            });
        } else {
            config.enabled = true;
        }
        assert!(matches!(
            producer::Worker::spawn(
                &node.importer,
                node.generator(),
                node.keys(),
                config,
                producer::SystemClock
            ),
            Err(producer::Error::BeneficiaryNotConfigured)
        ));
        assert_eq!(node._snapshots.live_snapshots(), 0);
    }
    let worker = node.spawn(node.config());
    let client = worker.client();
    until(|| client.status().controls_pending == 0);
    let before = client.status();
    assert_eq!(
        client.set_enabled(true),
        Err(producer::Error::BeneficiaryNotConfigured)
    );
    let after = client.status();
    assert_eq!(after.request_revision, before.request_revision);
    assert_eq!(after.requested_options, before.requested_options);
    assert_eq!(
        after.requested_resume_current,
        before.requested_resume_current
    );
    assert!(finish(worker).status.failure.is_none());
}

#[test]
fn failed_cuckoo_start_preserves_micro_only_recovery_and_retained_error_credit() {
    let node = Node::new(1, false);
    let worker = node.spawn(producer::Config {
        control_requests: 2,
        ..node.config()
    });
    let client = worker.client();
    node.push(1);
    admitted(&node, &client);
    assert!(!client.status().enabled && client.status().leader);
    let before = client.status();
    let start = client
        .control(control::Command::Start(control::Options {
            strictly_follow_top: Some(false),
        }))
        .unwrap();
    let failed = result(&client, &start);
    assert_eq!(
        failed.result,
        Err(producer::Error::BeneficiaryNotConfigured)
    );
    assert!(client.status().leader && client.status().requested_resume_current);
    assert_eq!(client.status().options, before.options);
    assert_eq!(failed.accepted.desired, node.config().initial());
    node.push(2);
    admitted(&node, &client);
    let stop = client.control(control::Command::Stop).unwrap();
    let stopped = result(&client, &stop);
    assert!(stopped.result.as_ref().unwrap().stop_mining);
    assert!(!client.status().leader && !client.status().requested_resume_current);
    assert!(matches!(
        client.control(control::Command::Stop),
        Err(control::Rejected {
            error: control::Error::Busy,
            ..
        })
    ));
    drop(start);
    assert!(matches!(
        client.control(control::Command::Stop),
        Err(control::Rejected {
            error: control::Error::Busy,
            ..
        })
    ));
    drop(failed);
    let mut repeated = None;
    until(|| {
        while let Some(output) = client.front() {
            assert!(client.acknowledge(&output));
        }
        match client.control(control::Command::Stop) {
            Ok(ticket) => {
                repeated = Some(ticket);
                true
            }
            Err(control::Rejected {
                error: control::Error::Busy,
                ..
            }) => false,
            Err(error) => panic!("{error:?}"),
        }
    });
    let repeated = repeated.unwrap();
    assert!(
        result(&client, &repeated)
            .result
            .as_ref()
            .unwrap()
            .stop_mining
    );
    node.push(3);
    std::thread::sleep(Duration::from_millis(node.cycle * 2));
    assert_eq!(client.status().admissions, 2);
    assert!(finish(worker).status.failure.is_none());
    assert!(Arc::ptr_eq(&stopped, &stop.try_result().unwrap().unwrap()));
}
