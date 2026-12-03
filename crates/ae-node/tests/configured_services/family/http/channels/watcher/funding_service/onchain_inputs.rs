use super::*;
use ae_channels::{
    funding,
    unilateral::{RawOptions, RawTtl},
};
use ae_node::channels::{
    adjustment as adj, inputs, mutual as close, unilateral as solo, updates::Block,
};
use ae_types::{AccountPublicKey, Hash256};

#[tokio::test]
async fn onchain_inputs_preserve_nonce_pin_constructor_and_iterated_price_dependencies() {
    super::run(Case::OnchainInputs).await;
}
#[derive(Debug)]
enum Failure {
    Input(Box<inputs::Error>),
    Funding(Box<funding::Error>),
}
fn fail_input(e: inputs::Error) -> Failure {
    Failure::Input(Box::new(e))
}
fn fail_funding(e: funding::Error) -> Failure {
    Failure::Funding(Box::new(e))
}
struct Harness<'a> {
    handle: &'a node::Handle,
    genesis: [u8; 32],
    channel: [u8; 32],
    state: Arc<ae_execution::channels::state::State>,
}
impl Harness<'_> {
    async fn prepare(
        &self,
        op: usize,
        account: AccountPublicKey,
        options: RawOptions,
        block: Block,
        limits: inputs::Limits,
    ) -> Result<Arc<ae_channels::signing::Request>, Failure> {
        match op {
            0 | 1 => self
                .handle
                .prepare_channel_adjustment_raw(
                    self.genesis,
                    adj::Input {
                        kind: if op == 0 {
                            adj::Kind::Deposit
                        } else {
                            adj::Kind::Withdraw
                        },
                        channel: self.channel,
                        account,
                        amount: 1.into(),
                        metadata: Arc::from([]),
                        state: self.state.clone(),
                        reserve: 10.into(),
                        options,
                        block,
                    },
                    Default::default(),
                    deadline(),
                )
                .await
                .map_err(|e| match e {
                    adj::Error::Inputs(e) => fail_input(e),
                    adj::Error::Prepare(ae_channels::adjustment::Error::Funding(e)) => {
                        fail_funding(e)
                    }
                    e => panic!("unexpected preparation failure: {e:?}"),
                }),
            2 => self
                .handle
                .prepare_channel_mutual_close_raw(
                    self.genesis,
                    close::Input {
                        channel: self.channel,
                        account,
                        participants: [payer().public_key(), responder().public_key()],
                        state: self.state.clone(),
                        options,
                        block,
                    },
                    limits,
                    deadline(),
                )
                .await
                .map_err(|e| match e {
                    close::Error::Inputs(e) => fail_input(e),
                    close::Error::Prepare(ae_channels::mutual::Error::Funding(e)) => {
                        fail_funding(e)
                    }
                    e => panic!("unexpected preparation failure: {e:?}"),
                }),
            _ => self
                .handle
                .prepare_channel_unilateral_raw(
                    self.genesis,
                    solo::Input {
                        kind: match op {
                            3 => solo::Kind::CloseSolo,
                            4 => solo::Kind::SnapshotSolo,
                            5 => solo::Kind::Slash,
                            6 => solo::Kind::Settle,
                            _ => unreachable!(),
                        },
                        channel: self.channel,
                        account,
                        participants: [payer().public_key(), responder().public_key()],
                        state: self.state.clone(),
                        options,
                        block,
                    },
                    limits,
                    deadline(),
                )
                .await
                .map_err(|e| match e {
                    solo::Error::Inputs(e) => fail_input(e),
                    solo::Error::Prepare(ae_channels::unilateral::Error::Funding(e)) => {
                        fail_funding(e)
                    }
                    e => panic!("unexpected preparation failure: {e:?}"),
                }),
        }
    }
}
fn missing_account(error: Failure) {
    assert!(
        matches!(error, Failure::Input(ref e) if matches!(**e, inputs::Error::Read(ae_chain::channel::preparation::Error::Account(ae_chain::account::Error::AccountNotFound)))),
        "{error:?}"
    );
}
fn missing_block(error: Failure) {
    assert!(
        matches!(error, Failure::Input(ref e) if matches!(**e, inputs::Error::Read(ae_chain::channel::preparation::Error::MissingHeight(_)))),
        "{error:?}"
    );
}
pub(super) async fn run(
    handle: &node::Handle,
    a: ae_node::channels::funding_service::Established,
    b: ae_node::channels::funding_service::Established,
) {
    let harness = Harness {
        handle,
        genesis: *a.channel.negotiation().chain_hash(),
        channel: a.channel.id(),
        state: a.channel.negotiation().ledger_snapshot(),
    };
    let before_state = harness.state.serialize(Default::default()).unwrap();
    let pool = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    let top = Block::Hash(Hash256::ZERO);
    let absent = Block::Policy(funding::pin::Policy {
        pick: (-100).into(),
        ..Default::default()
    });
    let fixed = RawOptions {
        pricing: funding::RawOptions {
            nonce: Some(1.into()),
            fee: Some(100_000_000_000_000u64.into()),
            gas_price: None,
        },
        ttl: None,
        default_ttl: Default::default(),
    };
    let missing = AccountPublicKey([201; 32]);
    for op in 0..7 {
        let inner_reads = u64::from(op >= 5);
        let before = pool.info().submitted;
        let request = harness
            .prepare(
                op,
                payer().public_key(),
                fixed.clone(),
                top.clone(),
                Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(request.signed().transaction().view().nonce(), 1.into());
        assert_eq!(
            pool.info().submitted - before,
            inner_reads,
            "fixed fee op {op}"
        );
        let mut inherited = fixed.clone();
        inherited.default_ttl = RawTtl::Undefined;
        let request = harness
            .prepare(
                op,
                payer().public_key(),
                inherited,
                top.clone(),
                Default::default(),
            )
            .await
            .unwrap();
        assert!(request.signed().transaction().view().ttl().unwrap() >= &100.into());

        let mut explicit = fixed.clone();
        explicit.ttl = Some(RawTtl::Undefined);
        let before = pool.info().submitted;
        let result = harness
            .prepare(
                op,
                payer().public_key(),
                explicit.clone(),
                top.clone(),
                Default::default(),
            )
            .await;
        if op <= 2 {
            assert!(
                matches!(result, Err(Failure::Funding(ref e)) if matches!(**e, funding::Error::IllegalAtom {field:"ttl",value:"undefined"})),
                "op {op}: {result:?}"
            );
        } else {
            assert!(result.unwrap().signed().transaction().view().ttl().unwrap() >= &100.into());
        }
        assert_eq!(pool.info().submitted - before, inner_reads);
        // A caller undefined is a late constructor error for deposit/withdraw/
        // mutual; it cannot hide a missing pin or an earlier nonce failure.
        missing_block(
            harness
                .prepare(
                    op,
                    payer().public_key(),
                    explicit.clone(),
                    absent.clone(),
                    Default::default(),
                )
                .await
                .err()
                .unwrap(),
        );
        explicit.pricing.nonce = None;
        missing_account(
            harness
                .prepare(op, missing, explicit, absent.clone(), Default::default())
                .await
                .err()
                .unwrap(),
        );

        let mut negative = fixed.clone();
        negative.ttl = Some(RawTtl::Integer((-1).into()));
        negative.pricing.fee = Some((-1).into());
        let error = harness
            .prepare(
                op,
                payer().public_key(),
                negative,
                top.clone(),
                Default::default(),
            )
            .await
            .err()
            .unwrap();
        assert!(
            matches!(error, Failure::Funding(ref e) if if op<=1 {
            matches!(**e, funding::Error::IllegalInteger {field:"ttl",..})
        } else {matches!(**e, funding::Error::TtlFunctionClause)}),
            "op {op}: {error:?}"
        );

        let mut inherited = fixed.clone();
        inherited.default_ttl = RawTtl::Integer((-1).into());
        inherited.ttl = Some(RawTtl::Zero);
        let before = pool.info().submitted;
        let result = harness
            .prepare(
                op,
                payer().public_key(),
                inherited.clone(),
                top.clone(),
                Default::default(),
            )
            .await;
        if op <= 1 || op >= 5 {
            assert!(
                matches!(result, Err(Failure::Funding(ref e)) if matches!(**e, funding::Error::TtlFunctionClause)),
                "op {op}: {result:?}"
            );
            assert_eq!(
                pool.info().submitted,
                before,
                "inner TTL precedes nonce for op {op}"
            );
        } else {
            assert_eq!(result.unwrap().signed().transaction().view().ttl(), None);
        }
        let error = harness
            .prepare(
                op,
                payer().public_key(),
                inherited,
                absent.clone(),
                Default::default(),
            )
            .await
            .err()
            .unwrap();
        if op <= 1 {
            assert!(
                matches!(error, Failure::Funding(ref e) if matches!(**e, funding::Error::TtlFunctionClause)),
                "op {op}: {error:?}"
            );
        } else {
            missing_block(error);
        }
        let mut automatic_nonce = fixed.clone();
        automatic_nonce.pricing.nonce = None;
        let before = pool.info().submitted;
        harness
            .prepare(
                op,
                payer().public_key(),
                automatic_nonce.clone(),
                top.clone(),
                Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            pool.info().submitted - before,
            1 + inner_reads,
            "nonce reads op {op}"
        );
        missing_account(
            harness
                .prepare(
                    op,
                    missing,
                    automatic_nonce,
                    absent.clone(),
                    Default::default(),
                )
                .await
                .err()
                .unwrap(),
        );
        missing_block(
            harness
                .prepare(
                    op,
                    missing,
                    fixed.clone(),
                    absent.clone(),
                    Default::default(),
                )
                .await
                .err()
                .unwrap(),
        );
        for price in [None, Some(2_000_000.into())] {
            let mut options = fixed.clone();
            options.pricing.fee = None;
            options.pricing.gas_price = price;
            let before = pool.info().submitted;
            harness
                .prepare(
                    op,
                    payer().public_key(),
                    options,
                    top.clone(),
                    Default::default(),
                )
                .await
                .unwrap();
            assert_eq!(
                pool.info().submitted - before,
                3 + inner_reads,
                "fee iterations op {op}"
            );
        }
        for (fee, nonce, field) in [
            (Some((-1).into()), Some(1.into()), "fee"),
            (None, Some((-1).into()), "nonce"),
            (Some((-1).into()), Some((-1).into()), "fee"),
        ] {
            let mut options = fixed.clone();
            options.pricing.fee = fee;
            options.pricing.nonce = nonce;
            options.pricing.gas_price = Some(2_000_000.into());
            let before = pool.info().submitted;
            let error = harness
                .prepare(
                    op,
                    payer().public_key(),
                    options,
                    top.clone(),
                    Default::default(),
                )
                .await
                .err()
                .unwrap();
            assert!(
                matches!(error, Failure::Funding(ref e) if matches!(**e, funding::Error::IllegalInteger {field: actual,..} if actual == field)),
                "op {op}: {error:?}"
            );
            assert_eq!(
                pool.info().submitted - before,
                inner_reads,
                "constructor before price op {op}"
            );
        }
        if op >= 2 {
            let mut limits = inputs::Limits::default();
            limits.create.integer_bytes = 8;
            pool.set_minimum_miner_gas_price(
                ae_types::Unsigned::from_field_bytes(&[1; 9]).unwrap(),
            )
            .unwrap()
            .await
            .unwrap();
            harness
                .prepare(op, payer().public_key(), fixed.clone(), top.clone(), limits)
                .await
                .unwrap();
            let mut priced = fixed.clone();
            priced.pricing.gas_price = Some(2_000_000.into());
            let error = harness
                .prepare(op, payer().public_key(), priced, top.clone(), limits)
                .await
                .err()
                .unwrap();
            assert!(
                matches!(error, Failure::Input(ref e) if matches!(**e, inputs::Error::Pool(_))),
                "op {op}: {error:?}"
            );
            pool.set_minimum_miner_gas_price(1_000_000.into())
                .unwrap()
                .await
                .unwrap();
        }
    }
    assert_eq!(
        harness.state.serialize(Default::default()).unwrap(),
        before_state
    );
    a.shutdown().await;
    b.shutdown().await;
}
