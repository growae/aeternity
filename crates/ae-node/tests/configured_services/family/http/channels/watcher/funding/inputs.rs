use super::*;
use ae_node::channels::inputs::{Error, Limits};
use funding::{Error as CreateError, RawOptions};

#[tokio::test]
async fn funding_inputs_defer_pool_price_until_construction_and_preserve_nonce_error_precedence() {
    super::run(false, false, Some(false)).await;
}
#[tokio::test]
async fn funding_inputs_missing_account_precedes_block_failure_and_explicit_nonce_bypasses_account()
{
    super::run(false, false, Some(true)).await;
}
fn future(error: Error) {
    assert!(
        matches!(
            error,
            Error::Read(ae_chain::channel::preparation::Error::MissingHeight(6))
        ),
        "{error:?}"
    );
}
pub(super) async fn run(
    handle: &ae_node::runtime::Handle,
    opening: &opening::Accepted,
    missing: bool,
) {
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
    let huge = ae_types::Unsigned::from_field_bytes(&[1; 9]).unwrap();
    pool.set_minimum_miner_gas_price(huge)
        .unwrap()
        .await
        .unwrap();
    let mut limits = Limits::default();
    limits.create.integer_bytes = 8;
    let policy = funding::pin::Policy::default();
    let absent = funding::pin::Policy {
        pick: (-5).into(),
        ..Default::default()
    };
    let fixed = RawOptions {
        nonce: Some(1.into()),
        fee: Some(100_000_000_000_000u64.into()),
        gas_price: None,
    };
    let before = pool.info().submitted;
    let request = handle
        .prepare_channel_create_raw(opening, &fixed, &policy, limits, deadline())
        .await
        .unwrap();
    assert_eq!(
        pool.info().submitted,
        before,
        "preset fee and nonce must not query the pool"
    );
    assert_eq!(request.transaction().transaction().view().nonce(), 1.into());
    future(
        handle
            .prepare_channel_create_raw(opening, &fixed, &absent, limits, deadline())
            .await
            .err()
            .unwrap(),
    );
    let automatic = RawOptions {
        nonce: None,
        ..fixed.clone()
    };
    let mut no_nonce = limits;
    no_nonce.pool.bytes = 0;
    let error = handle
        .prepare_channel_create_raw(opening, &automatic, &absent, no_nonce, deadline())
        .await
        .err()
        .unwrap();
    if missing {
        assert!(
            matches!(
                error,
                Error::Read(ae_chain::channel::preparation::Error::Account(
                    ae_chain::account::Error::AccountNotFound
                ))
            ),
            "{error:?}"
        );
    } else {
        assert!(
            matches!(error, Error::Pool(_)),
            "nonce read must precede missing pin: {error:?}"
        );
        // Automatic nonce still uses the pool index; its unrelated large price
        // must not prevent a fixed-fee request from being constructed.
        handle
            .prepare_channel_create_raw(opening, &automatic, &policy, limits, deadline())
            .await
            .unwrap();
    }
    for options in [
        RawOptions {
            fee: None,
            ..fixed.clone()
        },
        RawOptions {
            fee: None,
            gas_price: Some(2_000_000.into()),
            ..fixed.clone()
        },
        RawOptions {
            gas_price: Some(2_000_000.into()),
            ..fixed.clone()
        },
        RawOptions {
            fee: None,
            gas_price: Some((-1).into()),
            ..fixed.clone()
        },
    ] {
        assert!(matches!(
            handle
                .prepare_channel_create_raw(opening, &options, &policy, limits, deadline())
                .await,
            Err(Error::Pool(_))
        ));
        future(
            handle
                .prepare_channel_create_raw(opening, &options, &absent, limits, deadline())
                .await
                .err()
                .unwrap(),
        );
    }
    for (options, expected) in [
        (
            RawOptions {
                nonce: Some((-1).into()),
                fee: None,
                ..fixed.clone()
            },
            "nonce",
        ),
        (
            RawOptions {
                fee: Some((-1).into()),
                ..fixed.clone()
            },
            "fee",
        ),
        (
            RawOptions {
                nonce: Some((-1).into()),
                fee: Some((-1).into()),
                ..fixed.clone()
            },
            "fee",
        ),
        (
            RawOptions {
                fee: Some((-1).into()),
                gas_price: Some(2_000_000.into()),
                ..fixed.clone()
            },
            "fee",
        ),
    ] {
        let before = pool.info().submitted;
        assert!(
            matches!(handle.prepare_channel_create_raw(opening,&options,&policy,limits,deadline()).await,Err(Error::Create(CreateError::IllegalInteger {field,..})) if field==expected)
        );
        assert_eq!(
            pool.info().submitted,
            before,
            "failed constructor must not query pool price"
        );
    }
    assert!(matches!(
        handle
            .prepare_channel_create_raw(
                opening,
                &RawOptions {
                    fee: Some(0.into()),
                    ..fixed.clone()
                },
                &policy,
                limits,
                deadline()
            )
            .await,
        Err(Error::Create(CreateError::TooLowFee))
    ));
    pool.set_minimum_miner_gas_price(1_000_000.into())
        .unwrap()
        .await
        .unwrap();
    let before = pool.info().submitted;
    let request = handle
        .prepare_channel_create_raw(
            opening,
            &RawOptions {
                fee: None,
                ..fixed.clone()
            },
            &policy,
            limits,
            deadline(),
        )
        .await
        .unwrap();
    assert!(request.transaction().transaction().view().fee() > &0.into());
    assert_eq!(
        pool.info().submitted - before,
        3,
        "each fee iteration must read the pool price"
    );
    assert!(matches!(
        handle
            .prepare_channel_create_raw(
                opening,
                &RawOptions {
                    fee: None,
                    gas_price: Some((-1).into()),
                    ..fixed
                },
                &policy,
                limits,
                deadline()
            )
            .await,
        Err(Error::Create(CreateError::TooLowFee))
    ));
}
