use ae_channels::{
    admission::Admission,
    codec::{Data, Message},
    listener::{Intake, manager::Manager},
    noise::session::Budget,
    opening::{self, Preference, Responder, Setup, Terms},
    routing::{Initiator, Router},
};
use ae_types::AccountPublicKey;
use std::time::Duration;
use tokio::time::Instant;

fn key(n: u8) -> [u8; 32] {
    let mut k = [0; 32];
    k[31] = n;
    k
}

#[tokio::test]
#[ignore = "requires the bounded original-Erlang opening peer"]
async fn native_channel_opening_worker() {
    let role = std::env::var("AE_CHANNEL_OPEN_ROLE").unwrap();
    let address = std::env::var("AE_CHANNEL_OPEN_ADDRESS")
        .unwrap()
        .parse()
        .unwrap();
    let ready = std::env::var("AE_CHANNEL_OPEN_READY").unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    let admission = Admission::new(1, 1);
    let router = Router::new(Default::default()).unwrap();
    let budget = Budget::new(8 * 1024 * 1024, 8 * 1024 * 1024).unwrap();
    let setup = Setup {
        chain_hash: key(7),
        minimum_depth: Preference::default(),
        terms: Terms {
            initiator: key(1),
            responder: key(2),
            initiator_amount: if role == "initiator" {
                100.into()
            } else {
                200.into()
            },
            responder_amount: 50.into(),
            push_amount: 7.into(),
            channel_reserve: 7.into(),
            lock_period: 10.into(),
        },
    };
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(1).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let mut opened = if role == "initiator" {
        opening::connect(
            address,
            key(9),
            setup,
            &admission,
            budget,
            Default::default(),
            deadline,
        )
        .await
        .unwrap()
    } else {
        assert_eq!(role, "responder");
        let responder = Responder::listen(
            address,
            Initiator::Exact(key(1)),
            setup,
            &admission,
            &manager.handle(),
            &router,
            Default::default(),
        )
        .unwrap();
        std::fs::write(ready, responder.local_addr().port().to_string()).unwrap();
        responder
            .wait(|_| async { panic!("unexpected account lookup") }, deadline)
            .await
            .unwrap()
    };
    assert_eq!(admission.admitted().unwrap(), 1);
    let expected = if role == "initiator" { 93 } else { 193 };
    assert_eq!(
        opened
            .negotiation()
            .ledger()
            .balance(AccountPublicKey(key(1)))
            .unwrap(),
        Some(expected.into())
    );
    let depth = opened.negotiation().depth().unwrap().value.clone();
    assert_eq!(
        depth,
        if role == "initiator" {
            23.into()
        } else {
            10.into()
        }
    );
    let temporary = opened.negotiation().temporary_id().unwrap();
    println!("CHANNEL_HASH {}", hex::encode(opened.handshake_hash()));
    println!("OPEN_TEMP {}", hex::encode(temporary));
    println!("OPEN_BALANCE {expected}");
    println!("OPEN_DEPTH {}", depth.to_u64().unwrap());
    let received = opened.receive().await.unwrap();
    assert!(
        matches!(received.message().unwrap(),Message::Error(m)if m.channel_id==temporary && m.data==b"ready")
    );
    drop(received);
    opened
        .sender()
        .try_send(
            &Message::Error(Data {
                channel_id: &temporary,
                data: b"done",
            }),
            deadline,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    opened.shutdown().await;
    manager.shutdown().await;
    assert_eq!(admission.admitted().unwrap(), 0);
    println!("OPEN_DONE");
}
