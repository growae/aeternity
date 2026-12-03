use super::*;
use ae_channels::query::{self, Reply as Answer, Request as Query};
use ae_execution::channels::state::ProofKey;
use ae_types::AccountPublicKey;
const MAX: usize = 1 << 20;
#[tokio::test]
async fn queries_follow_native_admission_half_signed_state_and_prune_pending_calls() {
    super::super::super::run(super::super::super::Case::Opening(Case::Queries.into())).await;
}
#[tokio::test]
async fn queries_use_initial_ledger_while_noise_connection_is_pending() {
    super::super::super::run(super::super::super::Case::Opening(
        Case::QueryConnecting.into(),
    ))
    .await;
}
async fn read(commands: &updates::Commands, query: Query) -> Result<Answer, updates::CommandError> {
    match commands
        .query(query, MAX, deadline())
        .unwrap()
        .wait(deadline())
        .await?
    {
        updates::Reply::Query(answer) => Ok(answer),
        _ => panic!("query reply"),
    }
}
pub(super) async fn not_ready(commands: &updates::Commands) {
    for query in [
        Query::Round,
        Query::OffchainState,
        Query::Balances(vec![]),
        Query::Contract([0; 32]),
        Query::Poi(vec![]),
    ] {
        assert!(matches!(
            read(commands, query).await,
            Err(updates::CommandError::NotReady)
        ));
    }
    assert!(matches!(
        commands
            .prune_local_calls(deadline())
            .unwrap()
            .wait(deadline())
            .await,
        Err(updates::CommandError::NotReady)
    ));
    assert!(matches!(
        commands
            .change_log_keep(0, deadline())
            .unwrap()
            .wait(deadline())
            .await,
        Err(updates::CommandError::NotReady)
    ));
}
pub(super) async fn initial(commands: &updates::Commands, terms: &ae_channels::opening::Terms) {
    assert!(matches!(
        read(commands, Query::Round).await,
        Err(updates::CommandError::Query(query::Error::NoState))
    ));
    let a = AccountPublicKey(terms.initiator);
    let b = AccountPublicKey(terms.responder);
    let responder_amount = ae_types::Unsigned::from_decimal(
        &(&terms.responder_amount
            + num_bigint::BigInt::from_bytes_be(
                num_bigint::Sign::Plus,
                terms.push_amount.as_bytes(),
            ))
        .to_string(),
    )
    .unwrap();
    let Answer::Balances(values) = read(
        commands,
        Query::Balances(vec![b, AccountPublicKey([0; 32]), a, b]),
    )
    .await
    .unwrap() else {
        panic!()
    };
    assert_eq!(
        values,
        vec![
            (b, responder_amount.clone()),
            (
                a,
                terms
                    .initiator_amount
                    .checked_sub(&terms.push_amount)
                    .unwrap()
            ),
            (b, responder_amount)
        ]
    );
    let Answer::OffchainState(values) = read(commands, Query::OffchainState).await.unwrap() else {
        panic!()
    };
    assert_eq!(values["signed_tx"], "");
    assert_eq!(values["half_signed_tx"], "");
    assert!(matches!(
        read(commands, Query::Contract([0; 32])).await,
        Err(updates::CommandError::Query(query::Error::NotFound))
    ));
    assert!(matches!(
        read(commands, Query::Poi(vec![ProofKey::Account(a)])).await,
        Ok(Answer::Poi(_))
    ));
    commands
        .prune_local_calls(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    commands
        .change_log_keep(2, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
}
pub(super) async fn round(commands: &updates::Commands, n: u64) {
    let Answer::Round(actual) = read(commands, Query::Round).await.unwrap() else {
        panic!()
    };
    assert_eq!(actual, n.into());
}
pub(super) async fn half(commands: &updates::Commands) -> updates::Ticket {
    round(commands, 1).await;
    let Answer::OffchainState(values) = read(commands, Query::OffchainState).await.unwrap() else {
        panic!()
    };
    assert!(!values["signed_tx"].is_empty());
    assert!(!values["half_signed_tx"].is_empty());
    let mut ticket = commands
        .query(
            Query::ContractCall {
                contract: [0; 32],
                caller: payer().public_key(),
                round: 1.into(),
            },
            MAX,
            deadline(),
        )
        .unwrap();
    // A query behind the postponed call confirms dispatch without waiting for Open.
    round(commands, 1).await;
    assert!(matches!(
        ticket
            .wait(Instant::now() + Duration::from_millis(10))
            .await,
        Err(updates::CommandError::Timeout)
    ));
    ticket
}
pub(super) async fn connecting(
    node: &ae_node::runtime::Handle,
    setup: ae_channels::opening::Setup,
    admission: ae_channels::admission::Admission,
    budget: ae_channels::noise::session::Budget,
    config: service::Config,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let terms = setup.terms.clone();
    let (mut running, mut client) = node
        .start_channel_service(
            Request::Connect(Box::new(Connect {
                address: listener.local_addr().unwrap(),
                temporary: [9; 32],
                setup,
                admission,
                budget,
                transport: Default::default(),
            })),
            config,
        )
        .unwrap();
    up(&mut client).await;
    let (_socket, _) = tokio::time::timeout_at(deadline(), listener.accept())
        .await
        .unwrap()
        .unwrap();
    initial(running.handle.commands(), &terms).await;
    running.stop();
    assert!(matches!(
        running.finish(deadline()).await,
        Err(service::Error::Stopped)
    ));
}
#[allow(clippy::too_many_arguments)]
pub(super) async fn contract_and_prune(
    network: &ae_protocol::NetworkProfile,
    a: &updates::Commands,
    b: &updates::Commands,
    ah: &updates::Handle,
    bh: &updates::Handle,
    ac: &mut Receiver,
    bc: &mut Receiver,
) {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-execution/tests/fixtures/erlang_channel_session_state.json"
    )))
    .unwrap();
    let row = fixture["vms"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["protocol"] == 8)
        .unwrap();
    let mut create = ae_tx::channels::Update::decode(
        &hex::decode(row["steps"][0]["updates"][0].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    let ae_tx::channels::Update::CreateContract { owner, .. } = &mut create else {
        panic!()
    };
    *owner = payer().public_key();
    for (n, input) in [(3, vec![create].into()), (4, update_service::transfer())] {
        a.update(input, Block::Hash(ae_types::Hash256::ZERO), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let request = signing(ac, Tag::Update).await;
        a.submit_signature(Tag::Update, sign(&request, network, false), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        if n == 4 {
            // Pruning during an in-flight half-signed update must survive commit.
            a.prune_local_calls(deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let Answer::OffchainState(values) = read(a, Query::OffchainState).await.unwrap() else {
                panic!()
            };
            assert!(!values["half_signed_tx"].is_empty());
        }
        let request = signing(bc, Tag::UpdateAck).await;
        b.submit_signature(Tag::UpdateAck, sign(&request, network, true), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        update_service::update(ac, n).await;
        update_service::update(bc, n).await;
        update_service::open(ah, n).await;
        update_service::open(bh, n).await;
        let contract = ae_state::contracts::contract_id(
            payer().public_key(),
            ae_state::contracts::Nonce::Number(&3.into()),
        )
        .0;
        let query = Query::ContractCall {
            contract,
            caller: payer().public_key(),
            round: 3.into(),
        };
        if n == 3 {
            assert!(matches!(
                read(a, query.clone()).await,
                Ok(Answer::ContractCall(_))
            ));
            assert!(matches!(
                read(a, Query::Contract(contract)).await,
                Ok(Answer::Contract { .. })
            ));
        } else {
            assert!(matches!(
                read(a, query.clone()).await,
                Err(updates::CommandError::Query(query::Error::CallNotFound))
            ));
            assert!(matches!(read(b, query).await, Ok(Answer::ContractCall(_))));
        }
    }
    a.change_log_keep(0, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
}
