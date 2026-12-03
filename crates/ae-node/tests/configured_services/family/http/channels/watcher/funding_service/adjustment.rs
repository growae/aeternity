use super::*;
use ae_channels::adjustment::{Kind as Change, RawOptions, RawTtl};
use ae_node::channels::{
    adjustment::{Error, Input},
    funding_service::Established,
    updates::{self as execution, Block},
};

pub(super) async fn run(
    handle: &node::Handle,
    database: &ae_storage::Database,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
) {
    let channel = a.channel.id();
    let genesis = *a.channel.negotiation().chain_hash();
    let mut state = a.channel.negotiation().ledger_snapshot();
    let before = state.serialize(Default::default()).unwrap();
    let pinned = database.view().unwrap().canonical_key(1).unwrap().unwrap();
    // Native settlement skips the expected adjustment callback and ledger check;
    // successful metadata still describes the explicitly selected old header.
    let settle = ae_tx::channels::ChannelTransaction::new(
        ae_tx::channels::Operation::Settle {
            channel: [255; 32],
            from: payer().public_key(),
            initiator_amount: 1.into(),
            responder_amount: 2.into(),
        },
        99.into(),
        0.into(),
        0.into(),
        Default::default(),
    )
    .unwrap();
    let settle = Arc::new(SignedTransaction::new(
        ae_tx::Transaction::new(ae_tx::TransactionLeaf::Channel(Box::new(settle))),
        vec![],
    ));
    for kind in [Change::Deposit, Change::Withdraw] {
        let checked = handle
            .execute_channel_update(
                genesis,
                execution::Input {
                    state: state.clone(),
                    updates: Arc::from([]),
                    channel,
                    reserve: 10.into(),
                    block: Block::Hash(pinned),
                },
                execution::Action::CheckAdjustment {
                    kind,
                    signed: settle.clone(),
                    bounds: ae_chain::channel::pin::Bounds {
                        not_newer_than: 0.into(),
                        not_older_than: 100.into(),
                    },
                },
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
        assert!(matches!(checked.outcome, execution::Outcome::Checked));
        assert_eq!(checked.block, pinned);
        assert_eq!(checked.height, 1);
        assert_eq!(
            checked.protocol as u32,
            database
                .view()
                .unwrap()
                .require_header(pinned)
                .unwrap()
                .common()
                .version
        );
    }
    let mut input = Input {
        kind: Change::Deposit,
        channel,
        account: payer().public_key(),
        amount: 17.into(),
        metadata: vec![b"adjustment".to_vec(), vec![0, 255]].into(),
        state: state.clone(),
        reserve: 10.into(),
        options: RawOptions {
            default_ttl: RawTtl::Undefined,
            ..Default::default()
        },
        block: Block::Hash(pinned),
    };
    assert!(matches!(
        handle
            .prepare_channel_adjustment_raw(
                [255; 32],
                input.clone(),
                Default::default(),
                deadline()
            )
            .await,
        Err(Error::Inputs(ae_node::channels::inputs::Error::Genesis))
    ));
    assert!(matches!(
        handle
            .prepare_channel_adjustment_raw(
                genesis,
                input.clone(),
                Default::default(),
                Instant::now()
            )
            .await,
        Err(Error::Timeout)
    ));
    let held = handle
        .importer()
        .unwrap()
        .service_work_wait(128 << 20)
        .await
        .unwrap();
    assert!(matches!(
        handle
            .prepare_channel_adjustment_raw(
                genesis,
                input.clone(),
                Default::default(),
                Instant::now() + Duration::from_millis(10)
            )
            .await,
        Err(Error::Inputs(ae_node::channels::inputs::Error::Timeout))
    ));
    drop(held);
    let mut oversized = input.clone();
    oversized.metadata = vec![vec![0; 1 << 20]].into();
    assert!(matches!(
        handle
            .prepare_channel_adjustment_raw(genesis, oversized, Default::default(), deadline())
            .await,
        Err(Error::Capacity)
    ));
    let mut low = input.clone();
    low.options.pricing.fee = Some(0.into());
    assert!(matches!(
        handle
            .prepare_channel_adjustment_raw(genesis, low, Default::default(), deadline())
            .await,
        Err(Error::Prepare(ae_channels::adjustment::Error::Funding(
            ae_channels::funding::Error::TooLowFee
        )))
    ));
    let mut excessive = input.clone();
    excessive.kind = Change::Withdraw;
    excessive.amount = state.balance(input.account).unwrap().unwrap();
    assert!(matches!(
        handle
            .prepare_channel_adjustment_raw(genesis, excessive, Default::default(), deadline())
            .await,
        Err(Error::Execution(_))
    ));
    let mut missing = input.clone();
    missing.block = Block::Hash(Hash256([255; 32]));
    assert!(matches!(
        handle
            .prepare_channel_adjustment_raw(genesis, missing, Default::default(), deadline())
            .await,
        Err(Error::Inputs(_))
    ));
    assert_eq!(state.serialize(Default::default()).unwrap(), before);
    for (i, (kind, account, nonce)) in [
        (Change::Deposit, payer().public_key(), 2),
        (Change::Withdraw, payer().public_key(), 3),
        (Change::Deposit, responder().public_key(), 1),
        (Change::Withdraw, responder().public_key(), 2),
    ]
    .into_iter()
    .enumerate()
    {
        input.kind = kind;
        input.account = account;
        input.state = state.clone();
        if i > 0 {
            input.block = Block::Hash(Hash256::ZERO);
        }
        let height = {
            let view = database.view().unwrap();
            view.require_header(view.status().tip.unwrap())
                .unwrap()
                .common()
                .height
        };
        let request = handle
            .prepare_channel_adjustment_raw(genesis, input.clone(), Default::default(), deadline())
            .await
            .unwrap();
        assert_eq!(request.tag, kind.tag());
        assert_eq!(request.updates().len(), 3);
        assert_eq!(request.signed().transaction().view().nonce(), nonce.into());
        assert_eq!(
            request.signed().transaction().view().ttl(),
            Some(&(height + 100).into())
        );
        assert_eq!(
            request.block_hash(),
            &if i == 0 { pinned.0 } else { [0; 32] }
        );
        assert_eq!(request.updates()[0], kind.update(account, 17.into()));
        let signed = Arc::new(sign(&request, network, true));
        handle
            .verify_channel_client_transaction(
                genesis,
                channel,
                signed.clone(),
                ae_chain::channel::authentication::ClientSigners::Both([
                    payer().public_key(),
                    responder().public_key(),
                ]),
                false,
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
        let original_balance = state.balance(account).unwrap().unwrap();
        admit(handle, signed.clone()).await;
        // Preparing another request sees the pending nonce, without mutating either ledger.
        let pending = handle
            .prepare_channel_adjustment_raw(genesis, input.clone(), Default::default(), deadline())
            .await
            .unwrap();
        assert_eq!(
            pending.signed().transaction().view().nonce(),
            (nonce + 1).into()
        );
        mine(handle, Kind::Micro).await;
        assert!(
            database
                .view()
                .unwrap()
                .location(signed.hash())
                .unwrap()
                .is_some()
        );
        let applied = handle
            .execute_channel_update(
                genesis,
                execution::Input {
                    state: state.clone(),
                    updates: request.updates().to_vec().into(),
                    channel,
                    reserve: 10.into(),
                    block: input.block.clone(),
                },
                execution::Action::Apply(signed),
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
        let execution::Outcome::Applied(next) = applied.outcome else {
            panic!("applied deposit/withdraw ledger");
        };
        state = Arc::new(*next);
        assert_eq!(state.latest_signed().unwrap().0, (i as u64 + 2).into());
        let balance = match kind {
            Change::Deposit => original_balance.add(&17.into()),
            Change::Withdraw => original_balance.checked_sub(&17.into()).unwrap(),
        };
        assert_eq!(state.balance(account).unwrap(), Some(balance));
        {
            let view = database.view().unwrap();
            let onchain = ae_chain::channel::Reader::new(&view, Default::default())
                .unwrap()
                .query_at(channel, view.status().tip.unwrap())
                .unwrap();
            assert_eq!(onchain.round, (i as u64 + 2).into());
            assert_eq!(onchain.state_hash, state.hash().0.to_vec());
        }
        mine(handle, Kind::Key).await;
    }
    // Preparation and explicit ledger execution did not publish a session state.
    assert_eq!(
        a.channel
            .negotiation()
            .ledger_snapshot()
            .serialize(Default::default())
            .unwrap(),
        before
    );
    a.channel.shutdown().await;
    b.channel.shutdown().await;
}
