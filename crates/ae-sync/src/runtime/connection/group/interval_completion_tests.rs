use super::*;
use crate::{pool::interval::ReadError, test_support::within};
#[tokio::test]
async fn joined_interval_cause_survives_first_sibling_and_has_fixed_dependency_priority() {
    for reverse in [false, true] {
        let mut group = Group::<ae_vm_fate::maps::order::Otp26>::new();
        group.add(Child::Peer, || {}, async {
            Failure::new(Child::Peer, "ordinary closed")
        });
        let mut causes = vec![
            Failure::selected(Child::Gossip, crate::quota::ReadError::Unavailable),
            Failure::interval(Child::Network, ReadError::Value),
            Failure::interval(Child::Network, ReadError::Unavailable),
        ];
        if reverse {
            causes.reverse();
        }
        let mut sends = vec![];
        for cause in causes {
            let (send, wait) = tokio::sync::oneshot::channel();
            sends.push(send);
            group.add(cause.child, || {}, async move {
                wait.await.unwrap();
                cause
            });
        }
        group.launch();
        assert!(!within(group.next()).await.callback());
        for send in sends {
            send.send(()).unwrap();
        }
        within(group.shutdown()).await;
        let failure = group.selection_failure().unwrap();
        assert_eq!(failure.interval, Some(ReadError::Unavailable));
        assert!(failure.dependency());
        assert!(!failure.callback_restart());
        assert!(group.tasks.is_empty());
        assert!(group.ids.is_empty());
    }
    for error in [
        ReadError::Value,
        ReadError::Expansion,
        ReadError::TimerRange,
    ] {
        assert!(Failure::interval(Child::Network, error).callback_restart());
    }
    assert!(!Failure::new(Child::Network, "ordinary construction failure").callback_restart());
}
