use super::*;
use ae_channels::{
    options::Value as Term,
    timers::{Policy, Value},
};
use ae_node::channels::{funding, funding_service::Running};
use serde_json::json;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug)]
pub(super) struct Case {
    initiator: bool,
    policy: &'static str,
    direct: bool,
    slow: bool,
}
impl Case {
    pub(super) fn configure(self, initiator: &mut Config, responder: &mut Config) {
        let value = match self.policy {
            "invalid_atom" => Value::InvalidTerm(Term::atom("bad_timer")),
            "invalid_binary" => Value::InvalidTerm(Term::Binary(b"bad".to_vec())),
            "invalid_tuple" => {
                Value::InvalidTerm(Term::Tuple(vec![Term::atom("bad"), Term::atom("timer")]))
            }
            "negative" => Value::Milliseconds((-1).into()),
            "zero" => Value::Milliseconds(0.into()),
            "infinity" => Value::Infinity,
            "positive" => Value::Milliseconds(5000.into()),
            _ => unreachable!(),
        };
        let mut overrides = BTreeMap::new();
        if self.direct {
            overrides.insert(
                "funding_lock".into(),
                Value::InvalidTerm(Term::atom("bad_alias")),
            );
            overrides.insert("awaiting_locked".into(), value);
        } else {
            overrides.insert("funding_lock".into(), value);
        }
        let config = if self.initiator { initiator } else { responder };
        config.timeouts = Policy::normalize(overrides).unwrap();
        if self.initiator && self.policy == "zero" {
            config.reports.flags.set("debug", true).unwrap();
            config.reports.log_keep = 64;
        }
    }
}

async fn cases(policies: &[&'static str], slow: bool) {
    for initiator in [true, false] {
        for &policy in policies {
            for direct in [false, true] {
                super::run(super::Case::FundingTimer(Case {
                    initiator,
                    policy,
                    direct,
                    slow,
                }))
                .await;
            }
        }
    }
}
#[tokio::test]
async fn funding_timer_invalid_values_preserve_original_reports() {
    cases(&["invalid_atom", "invalid_binary", "invalid_tuple"], false).await;
}
#[tokio::test]
async fn funding_timer_negative_and_zero_preserve_original_reports() {
    cases(&["negative", "zero"], false).await;
}
#[tokio::test]
async fn funding_timer_valid_controls_preserve_original_reports() {
    cases(&["infinity", "positive"], false).await;
}
#[tokio::test]
async fn funding_timer_failures_retain_report_under_backpressure() {
    cases(&["invalid_atom", "negative", "zero"], true).await;
}

async fn fill(
    service: &Running,
    request: &ae_channels::signing::Request,
    tag: SignTag,
    count: usize,
) {
    for _ in 0..count {
        let invalid = SignedTransaction::new(request.signed().transaction().clone(), vec![]);
        assert!(matches!(
            service
                .handle
                .submit_signature(tag, invalid, deadline())
                .unwrap()
                .wait(deadline())
                .await,
            Err(CommandError::Signature(_))
        ));
    }
}

pub(super) async fn run(
    case: Case,
    network: &ae_protocol::NetworkProfile,
    (mut a, mut ac, mut b, mut bc): (Running, Receiver, Running, Receiver),
    request: Arc<ae_channels::signing::Request>,
) {
    // Leave exactly enough room for the initiator's intervening info report.
    let held = if case.initiator { 31 } else { 32 };
    if case.slow && case.initiator {
        fill(&a, &request, SignTag::Create, held).await;
    }
    drop(
        a.handle
            .submit_signature(SignTag::Create, sign(&request, network, false), deadline())
            .unwrap(),
    );
    let request = signing(&mut bc, Tag::FundingCreated).await;
    if case.slow && !case.initiator {
        fill(&b, &request, SignTag::FundingCreated, held).await;
    }
    let signed = sign(&request, network, true);
    drop(
        b.handle
            .submit_signature(SignTag::FundingCreated, signed.clone(), deadline())
            .unwrap(),
    );
    let (service, client, role) = if case.initiator {
        (&mut a, &mut ac, "initiator")
    } else {
        (&mut b, &mut bc, "responder")
    };
    if case.slow {
        assert!(
            matches!(
                service
                    .finish(Instant::now() + Duration::from_millis(20))
                    .await,
                Err(Error::Timeout)
            ),
            "{case:?}"
        );
        for _ in 0..held {
            assert_eq!(
                client.recv(deadline()).await.unwrap().message.info,
                Payload::Info("bad_signature".into())
            );
        }
    }
    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_funding_timers.json"
    )))
    .unwrap();
    let expected = fixture
        .as_array()
        .unwrap()
        .iter()
        .find(|row| {
            row["role"] == role
                && row["policy"] == case.policy
                && row["override"] == if case.direct { "direct" } else { "alias" }
        })
        .unwrap();
    let expected_reports: Vec<_> = expected["effects"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|effect| effect["kind"] == "report")
        .cloned()
        .collect();
    let mut actual = vec![];
    for _ in 0..expected_reports.len() {
        let report = client.recv(deadline()).await.unwrap().message;
        let info = match &report.info {
            Payload::Info(info) => info.clone(),
            Payload::OnChain {
                transaction,
                transaction_type,
                info,
            } => {
                assert_eq!(transaction.as_ref(), signed.encode());
                assert_eq!(transaction_type, "channel_create_tx");
                info.clone()
            }
            other => panic!("unexpected funding report: {other:?}"),
        };
        actual.push(json!({"kind":"report","tag":report.tag,"info":info}));
    }
    assert_eq!(actual, expected_reports, "{case:?}");
    match case.policy {
        "infinity" | "positive" => {
            assert_eq!(expected["outcome"], "normal");
            assert!(matches!(
                service
                    .finish(Instant::now() + Duration::from_millis(20))
                    .await,
                Err(Error::Timeout)
            ));
            service.stop();
            assert!(matches!(
                service.finish(deadline()).await,
                Err(Error::Stopped)
            ));
        }
        "zero" => {
            assert!(
                expected["effects"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|effect| effect["kind"] == "timeout")
            );
            if case.initiator {
                assert!(
                    matches!(service.finish(deadline()).await, Err(Error::Funding(error)) if matches!(*error, funding::Error::EventTimeout { ref state } if state == "awaiting_locked"))
                );
                funding_termination::timeout_reports(client, "awaiting_locked").await;
            } else {
                // The timer fixture stops on delivery. The responder's
                // actual timeout callback tries recovery before any notice.
                assert!(matches!(
                    service.finish(deadline()).await,
                    Err(Error::NativeException("function_clause"))
                ));
            }
        }
        "negative" => {
            assert_eq!(expected["outcome"], "bad_action_from_state_function");
            assert!(
                matches!(service.finish(deadline()).await, Err(Error::Funding(error)) if matches!(*error, funding::Error::Timer(ae_channels::timers::Error::Negative)))
            );
        }
        _ => {
            assert_eq!(expected["outcome"], "function_clause");
            assert!(
                matches!(service.finish(deadline()).await, Err(Error::Funding(error)) if matches!(*error, funding::Error::Timer(ae_channels::timers::Error::InvalidValue)))
            );
        }
    }
    let reason = match case.policy {
        "zero" => ae_node::channels::client::ExitReason::Exception("function_clause".into()),
        "infinity" | "positive" => ae_node::channels::client::ExitReason::Local("stopped".into()),
        _ => ae_node::channels::client::ExitReason::Local("service_failure".into()),
    };
    if !case.initiator || case.policy != "zero" {
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Died(reason)
        );
        assert!(matches!(
            client.recv(deadline()).await,
            Err(ae_node::channels::client::Error::Closed)
        ));
    }
    a.stop();
    b.stop();
    let _ = a.finish(deadline()).await;
    let _ = b.finish(deadline()).await;
}
