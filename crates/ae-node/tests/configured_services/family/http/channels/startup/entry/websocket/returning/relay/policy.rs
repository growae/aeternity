use super::*;

#[derive(Clone, Copy)]
pub(super) struct Policy {
    pub forward: bool,
    pub message: bool,
    pub info: bool,
    pub update: bool,
    pub on_chain: bool,
}

const fn policy(forward: bool, message: bool, info: bool, update: bool, on_chain: bool) -> Policy {
    Policy {
        forward,
        message,
        info,
        update,
        on_chain,
    }
}

impl Policy {
    pub(super) fn coupled(report: bool) -> Self {
        policy(true, report, true, report, true)
    }
    pub(super) fn query(self) -> String {
        let Self {
            forward,
            message,
            info,
            update,
            on_chain,
        } = self;
        format!(
            "msg_forwarding={forward}&report_message={message}&report_info={info}&report_update={update}&report_on_chain_tx={on_chain}"
        )
    }
}

// Each row is ordered A, B on AB, B on BC, C. B's two sockets are
// independent even though both channels share its signing account.
const PROFILES: [[Policy; 4]; 4] = [
    [
        policy(true, true, true, false, true),
        policy(true, true, false, true, false),
        policy(true, true, true, true, false),
        policy(true, true, false, false, true),
    ],
    [
        policy(true, true, false, true, false),
        policy(true, false, true, false, true),
        policy(true, true, false, false, true),
        policy(true, false, true, true, false),
    ],
    [
        policy(true, true, true, true, false),
        policy(false, true, false, false, true),
        policy(true, true, false, true, true),
        policy(true, true, true, false, false),
    ],
    [
        policy(true, true, false, false, true),
        policy(true, true, true, true, false),
        policy(false, true, true, false, true),
        policy(true, true, false, true, false),
    ],
];

async fn direct(from: &mut Owner, to: &mut Owner, text: &str, id: Option<Value>) {
    let params = json!({"to":to.account,"info":text});
    from.call("message", params.clone(), id, false).await;
    let mut message = params;
    message["from"] = json!(from.account);
    if to.policy.message {
        to.receive(message.clone()).await;
    }
    to.check_history(&message).await;
}

pub(super) async fn ready_channel(pair: &mut Pair) {
    let [initiator, responder] = &mut pair.owners;
    // When neither funding report is enabled the initiator has yet to
    // learn its final channel ID. Deliver a channel-bearing report first.
    if !initiator.policy.info && !initiator.policy.on_chain {
        assert!(initiator.policy.message);
        direct(responder, initiator, "channel ready", Some(json!("ready"))).await;
    }
}

async fn route(
    origin: &mut Owner,
    via: &mut Owner,
    other: &mut Owner,
    target: &mut Owner,
    id: Option<Value>,
) {
    assert_eq!(via.account, other.account);
    assert_ne!(via.channel, other.channel);
    direct(origin, via, "direct", id.clone()).await;
    let params = json!({"to":target.account,"info":"over two channels"});
    origin.call("message", params.clone(), id, false).await;
    if !via.policy.forward {
        // A subsequent direct frame on the same peer stream fences the
        // rejected inbound frame. It must be the next report and log entry.
        direct(
            origin,
            via,
            "after rejected recipient",
            Some(json!("fence")),
        )
        .await;
        return;
    }
    let mut message = params;
    message["from"] = json!(origin.account);
    if !via.policy.message {
        via.check_history(&message).await;
        return;
    }
    let delivered = via.receive(message.clone()).await;
    via.check_history(&message).await;
    // Relay the actual report, with only the incoming channel ID removed.
    let refused = !other.policy.forward;
    other
        .call("message", delivered, Some(json!("relay")), refused)
        .await;
    if refused {
        direct(other, target, "after refused relay", Some(json!("fence"))).await;
        return;
    }
    assert!(target.policy.forward);
    if target.policy.message {
        target.receive(message.clone()).await;
    }
    target.check_history(&message).await;
}

pub(super) async fn traffic(ab: &mut Pair, bc: &mut Pair) {
    let [left, via] = &mut ab.owners;
    let [other, right] = &mut bc.owners;
    route(left, via, other, right, Some(json!(0))).await;
    route(right, other, via, left, None).await;
    for owner in [left, via, other, right] {
        ping(&mut owner.socket).await;
    }
}

#[tokio::test]
async fn websocket_relay_independent_reports_endpoints_first() {
    Box::pin(scenario(false, Some(PROFILES[0]))).await;
}
#[tokio::test]
async fn websocket_relay_independent_reports_hub_first() {
    Box::pin(scenario(true, Some(PROFILES[0]))).await;
}
#[tokio::test]
async fn websocket_relay_silent_receivers_endpoints_first() {
    Box::pin(scenario(false, Some(PROFILES[1]))).await;
}
#[tokio::test]
async fn websocket_relay_silent_receivers_hub_first() {
    Box::pin(scenario(true, Some(PROFILES[1]))).await;
}
#[tokio::test]
async fn websocket_relay_disabled_ab_endpoints_first() {
    Box::pin(scenario(false, Some(PROFILES[2]))).await;
}
#[tokio::test]
async fn websocket_relay_disabled_ab_hub_first() {
    Box::pin(scenario(true, Some(PROFILES[2]))).await;
}
#[tokio::test]
async fn websocket_relay_disabled_bc_endpoints_first() {
    Box::pin(scenario(false, Some(PROFILES[3]))).await;
}
#[tokio::test]
async fn websocket_relay_disabled_bc_hub_first() {
    Box::pin(scenario(true, Some(PROFILES[3]))).await;
}
