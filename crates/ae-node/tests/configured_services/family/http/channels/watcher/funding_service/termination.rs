use super::*;
use ae_node::channels::{
    client::{ExitReason, HistoryValue},
    funding_service::Established,
    update_service as service,
};
#[derive(Clone, Copy)]
pub(super) enum Case {
    Stop,
    Deadline,
    Runtime,
    Handoff,
}
#[tokio::test]
async fn termination_keeps_transport_live_until_client_reports_are_accepted() {
    super::run(super::Case::Termination(Case::Stop)).await;
}
#[tokio::test]
async fn termination_deadline_retires_transport_with_an_unread_client_queue() {
    super::run(super::Case::Termination(Case::Deadline)).await;
}
#[tokio::test]
async fn runtime_retirement_still_delivers_terminal_channel_reports() {
    super::run(super::Case::Termination(Case::Runtime)).await;
}
#[tokio::test]
async fn lifecycle_handoff_preserves_session_without_terminal_reports() {
    super::run(super::Case::Termination(Case::Handoff)).await;
}

pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    mut a: Established,
    b: Established,
    mut ac: Receiver,
    _bc: Receiver,
) {
    let sender = a.funding.exchange().opening().sender().clone();
    if matches!(case, Case::Stop | Case::Deadline) {
        for n in 0..32 {
            a.reports
                .report("info", Payload::Info(format!("fill{n}")), None, deadline())
                .await
                .unwrap();
        }
    }
    let mut service = handle
        .start_channel_updates(
            a,
            service::Config {
                operation_timeout: Duration::from_millis(400),
                ..Default::default()
            },
        )
        .unwrap();
    if matches!(case, Case::Handoff) {
        service
            .handle
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let handoff = service
            .finish(deadline())
            .await
            .unwrap()
            .into_handoff()
            .unwrap();
        assert!(sender.is_running());
        assert!(matches!(
            ac.recv(Instant::now() + Duration::from_millis(20)).await,
            Err(ae_node::channels::client::Error::Timeout)
        ));
        handoff.session.shutdown().await;
        b.shutdown().await;
        return;
    }
    if matches!(case, Case::Runtime) {
        handle.request_shutdown();
    } else {
        service.stop();
    }
    if matches!(case, Case::Stop | Case::Deadline) {
        assert!(matches!(
            service
                .finish(Instant::now() + Duration::from_millis(40))
                .await,
            Err(service::Error::Timeout)
        ));
        assert!(
            sender.is_running(),
            "transport dropped while terminal reports were blocked"
        );
    }
    if matches!(case, Case::Deadline) {
        assert!(matches!(
            service.finish(deadline()).await,
            Err(service::Error::Stopped)
        ));
    }
    if matches!(case, Case::Stop | Case::Deadline) {
        for n in 0..32 {
            assert_eq!(
                ac.recv(deadline()).await.unwrap().message.info,
                Payload::Info(format!("fill{n}"))
            );
        }
    }
    if !matches!(case, Case::Deadline) {
        let died = ac.recv(deadline()).await.unwrap();
        assert_eq!(
            died.message.info,
            Payload::Died(ExitReason::Local(
                if matches!(case, Case::Runtime) {
                    "runtime_unavailable"
                } else {
                    "stopped"
                }
                .into()
            ))
        );
        let log = ac.recv(deadline()).await.unwrap();
        let Payload::Log(entries) = &log.message.info else {
            panic!("terminal log")
        };
        assert!(!entries.is_empty());
        assert!(entries.iter().all(|entry| !matches!(entry.entry.value.as_ref(), HistoryValue::Report(report) if matches!(report.info,Payload::Died(_) | Payload::Log(_)))));
        match service.finish(deadline()).await {
            Err(service::Error::Node(_)) if matches!(case, Case::Runtime) => (),
            Err(service::Error::Stopped) if matches!(case, Case::Stop) => (),
            _ => panic!("terminal outcome"),
        }
    }
    assert!(!sender.is_running());
    assert!(matches!(
        ac.recv(deadline()).await,
        Err(ae_node::channels::client::Error::Closed)
    ));
    b.shutdown().await;
}
