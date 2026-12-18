// Complete original private on-demand chains; no authenticated public PoW claim.
#[path = "common/canonical_aevm_forks.rs"]
mod canonical;

#[tokio::test]
async fn original_canonical_roma_minerva_blocks_match_all_trees_rewards_and_joined_reopens() {
    canonical::replay(
        include_str!("fixtures/roma_minerva_canonical.json"),
        "ada55229671b469190db2d2f9015102b77d2f5d803ff324e3973d3edd03a16f5",
        ae_protocol::Protocol::Minerva,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_fortuna_carries_aevm_versions_allocations_and_joined_reopens() {
    canonical::replay(
        include_str!("fixtures/minerva_fortuna_canonical.json"),
        "5dfcc2ec6f0f9e5c9bd4a250e1f1ab1f8a19f833432bb13780376f9f8465903a",
        ae_protocol::Protocol::Fortuna,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_lima_migration_fate_writes_and_reopens_profile_0() {
    canonical::replay_profile(
        include_str!("fixtures/fortuna_lima_canonical.json"),
        "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
        ae_protocol::Protocol::Lima,
        0,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_lima_migration_fate_writes_and_reopens_profile_1() {
    canonical::replay_profile(
        include_str!("fixtures/fortuna_lima_canonical.json"),
        "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
        ae_protocol::Protocol::Lima,
        1,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_iris_ceres_carries_all_vm_versions_and_reopens_profile_0() {
    canonical::replay_profile(
        include_str!("fixtures/lima_iris_ceres_canonical.json"),
        "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
        ae_protocol::Protocol::Ceres,
        0,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_iris_ceres_carries_all_vm_versions_and_reopens_profile_1() {
    canonical::replay_profile(
        include_str!("fixtures/lima_iris_ceres_canonical.json"),
        "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
        ae_protocol::Protocol::Ceres,
        1,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ceres_naming_retargets_transfers_revokes_and_reopens_profile_0() {
    canonical::replay_naming(
        include_str!("fixtures/lima_iris_ceres_canonical.json"),
        "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
        include_str!("fixtures/ceres_naming_canonical_tail.json"),
        "c51a54b564053d9e42a4b104579ef25a57f19523a8aafbf1083b8ec7b1cf34b7",
        0,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ceres_naming_retargets_transfers_revokes_and_reopens_profile_1() {
    canonical::replay_naming(
        include_str!("fixtures/lima_iris_ceres_canonical.json"),
        "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
        include_str!("fixtures/ceres_naming_canonical_tail.json"),
        "c51a54b564053d9e42a4b104579ef25a57f19523a8aafbf1083b8ec7b1cf34b7",
        1,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ceres_auction_refunds_expiry_and_reopens_profile_0() {
    canonical::replay_auction(
        [
            (
                include_str!("fixtures/lima_iris_ceres_canonical.json"),
                "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
            ),
            (
                include_str!("fixtures/ceres_naming_canonical_tail.json"),
                "c51a54b564053d9e42a4b104579ef25a57f19523a8aafbf1083b8ec7b1cf34b7",
            ),
            (
                include_str!("fixtures/ceres_auction_canonical_tail.json"),
                "7f90eb1054f45d2613222aeef9d871e0dd55e54bcf521bb689c4bb20fc0e0108",
            ),
        ],
        0,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ceres_auction_refunds_expiry_and_reopens_profile_1() {
    canonical::replay_auction(
        [
            (
                include_str!("fixtures/lima_iris_ceres_canonical.json"),
                "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
            ),
            (
                include_str!("fixtures/ceres_naming_canonical_tail.json"),
                "c51a54b564053d9e42a4b104579ef25a57f19523a8aafbf1083b8ec7b1cf34b7",
            ),
            (
                include_str!("fixtures/ceres_auction_canonical_tail.json"),
                "7f90eb1054f45d2613222aeef9d871e0dd55e54bcf521bb689c4bb20fc0e0108",
            ),
        ],
        1,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ceres_shared_maps_settle_and_reopen_profile_0() {
    canonical::replay_shared_maps(
        [
            (
                include_str!("fixtures/lima_iris_ceres_canonical.json"),
                "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
            ),
            (
                include_str!("fixtures/ceres_shared_maps_canonical_tail.json"),
                "54202a1ef3cb25b94782847e1c6a020bc6cfeb7a2a2787b16f6cc7ae575114cf",
            ),
        ],
        0,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ceres_shared_maps_settle_and_reopen_profile_1() {
    canonical::replay_shared_maps(
        [
            (
                include_str!("fixtures/lima_iris_ceres_canonical.json"),
                "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
            ),
            (
                include_str!("fixtures/ceres_shared_maps_canonical_tail.json"),
                "54202a1ef3cb25b94782847e1c6a020bc6cfeb7a2a2787b16f6cc7ae575114cf",
            ),
        ],
        1,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ceres_ga_sponsor_receipts_fees_and_reopens_profile_0() {
    canonical::replay_generalized(
        [
            (
                include_str!("fixtures/lima_iris_ceres_canonical.json"),
                "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
            ),
            (
                include_str!("fixtures/ceres_shared_maps_canonical_tail.json"),
                "54202a1ef3cb25b94782847e1c6a020bc6cfeb7a2a2787b16f6cc7ae575114cf",
            ),
            (
                include_str!("fixtures/ceres_ga_sponsor_canonical_tail.json"),
                "c9daa32afacd7f2e382dca243c5a825212e407ee5f27c34854d7d0cfb3c29b00",
            ),
        ],
        0,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ceres_ga_sponsor_receipts_fees_and_reopens_profile_1() {
    canonical::replay_generalized(
        [
            (
                include_str!("fixtures/lima_iris_ceres_canonical.json"),
                "2c5e573c474ce948eface0f96ef143874230dae7f69b8df8f6100a3e7eeb088a",
            ),
            (
                include_str!("fixtures/ceres_shared_maps_canonical_tail.json"),
                "54202a1ef3cb25b94782847e1c6a020bc6cfeb7a2a2787b16f6cc7ae575114cf",
            ),
            (
                include_str!("fixtures/ceres_ga_sponsor_canonical_tail.json"),
                "c9daa32afacd7f2e382dca243c5a825212e407ee5f27c34854d7d0cfb3c29b00",
            ),
        ],
        1,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ga_fate_crosses_iris_ceres_and_reopens_profile_0() {
    canonical::replay_ga_forks(
        [
            (
                include_str!("fixtures/fortuna_lima_canonical.json"),
                "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
            ),
            (
                include_str!("fixtures/ga_fate_forks_canonical_tail.json"),
                "fff50820d7a1361d05f68681601bf989a6d42af7310f72e84076441bfe3ebde1",
            ),
        ],
        0,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ga_fate_crosses_iris_ceres_and_reopens_profile_1() {
    canonical::replay_ga_forks(
        [
            (
                include_str!("fixtures/fortuna_lima_canonical.json"),
                "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
            ),
            (
                include_str!("fixtures/ga_fate_forks_canonical_tail.json"),
                "fff50820d7a1361d05f68681601bf989a6d42af7310f72e84076441bfe3ebde1",
            ),
        ],
        1,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ga_reorg_restores_requeues_reincludes_and_reopens_profile_0() {
    canonical::replay_ga_reorg(
        [
            (
                include_str!("fixtures/fortuna_lima_canonical.json"),
                "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
            ),
            (
                include_str!("fixtures/ga_fate_forks_canonical_tail.json"),
                "fff50820d7a1361d05f68681601bf989a6d42af7310f72e84076441bfe3ebde1",
            ),
            (
                include_str!("fixtures/ga_reorg_canonical_tail.json"),
                "2b7e62e088255eaa1ae6c5772943c46240196e73aa83406a1926d79d8989a873",
            ),
        ],
        0,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ga_reorg_restores_requeues_reincludes_and_reopens_profile_1() {
    canonical::replay_ga_reorg(
        [
            (
                include_str!("fixtures/fortuna_lima_canonical.json"),
                "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
            ),
            (
                include_str!("fixtures/ga_fate_forks_canonical_tail.json"),
                "fff50820d7a1361d05f68681601bf989a6d42af7310f72e84076441bfe3ebde1",
            ),
            (
                include_str!("fixtures/ga_reorg_canonical_tail.json"),
                "2b7e62e088255eaa1ae6c5772943c46240196e73aa83406a1926d79d8989a873",
            ),
        ],
        1,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ga_oracles_resolve_respond_expire_refund_and_reopen_profile_0() {
    canonical::replay_ga_oracles(
        [
            (
                include_str!("fixtures/fortuna_lima_canonical.json"),
                "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
            ),
            (
                include_str!("fixtures/ga_fate_forks_canonical_tail.json"),
                "fff50820d7a1361d05f68681601bf989a6d42af7310f72e84076441bfe3ebde1",
            ),
            (
                include_str!("fixtures/ga_oracle_canonical_tail.json"),
                "abe65770a4fcd6207168d3d29b1d8d6ef8ed2e9335e4ca22c20495217d7c0cff",
            ),
        ],
        0,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ga_oracles_resolve_respond_expire_refund_and_reopen_profile_1() {
    canonical::replay_ga_oracles(
        [
            (
                include_str!("fixtures/fortuna_lima_canonical.json"),
                "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
            ),
            (
                include_str!("fixtures/ga_fate_forks_canonical_tail.json"),
                "fff50820d7a1361d05f68681601bf989a6d42af7310f72e84076441bfe3ebde1",
            ),
            (
                include_str!("fixtures/ga_oracle_canonical_tail.json"),
                "abe65770a4fcd6207168d3d29b1d8d6ef8ed2e9335e4ca22c20495217d7c0cff",
            ),
        ],
        1,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ga_aevm_crosses_iris_ceres_and_reopens_profile_0() {
    canonical::replay_ga_aevm(
        [
            (
                include_str!("fixtures/fortuna_lima_canonical.json"),
                "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
            ),
            (
                include_str!("fixtures/ga_aevm_forks_canonical_tail.json"),
                "ea404b2d7c7c27eab538c84023b35d4ebe10964a7181c65f67d3838b58f04ac3",
            ),
        ],
        0,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ga_aevm_crosses_iris_ceres_and_reopens_profile_1() {
    canonical::replay_ga_aevm(
        [
            (
                include_str!("fixtures/fortuna_lima_canonical.json"),
                "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
            ),
            (
                include_str!("fixtures/ga_aevm_forks_canonical_tail.json"),
                "ea404b2d7c7c27eab538c84023b35d4ebe10964a7181c65f67d3838b58f04ac3",
            ),
        ],
        1,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ga_nested_layers_preserve_receipts_accounting_and_reopen_profile_0() {
    canonical::replay_ga_nested(
        [
            (
                include_str!("fixtures/fortuna_lima_canonical.json"),
                "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
            ),
            (
                include_str!("fixtures/ga_fate_forks_canonical_tail.json"),
                "fff50820d7a1361d05f68681601bf989a6d42af7310f72e84076441bfe3ebde1",
            ),
            (
                include_str!("fixtures/ga_nested_canonical_tail.json"),
                "4e46730ab0504b253fc0a674621cda72360e7eff1c208c272f29deed17e210e5",
            ),
        ],
        0,
    )
    .await;
}

#[tokio::test]
async fn original_canonical_ga_nested_layers_preserve_receipts_accounting_and_reopen_profile_1() {
    canonical::replay_ga_nested(
        [
            (
                include_str!("fixtures/fortuna_lima_canonical.json"),
                "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
            ),
            (
                include_str!("fixtures/ga_fate_forks_canonical_tail.json"),
                "fff50820d7a1361d05f68681601bf989a6d42af7310f72e84076441bfe3ebde1",
            ),
            (
                include_str!("fixtures/ga_nested_canonical_tail.json"),
                "4e46730ab0504b253fc0a674621cda72360e7eff1c208c272f29deed17e210e5",
            ),
        ],
        1,
    )
    .await;
}

const GA_CHANNEL: [(&str, &str); 3] = [
    (
        include_str!("fixtures/fortuna_lima_canonical.json"),
        "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
    ),
    (
        include_str!("fixtures/ga_fate_forks_canonical_tail.json"),
        "fff50820d7a1361d05f68681601bf989a6d42af7310f72e84076441bfe3ebde1",
    ),
    (
        include_str!("fixtures/ga_channel_canonical_tail.json"),
        "b11ac5065bb341a360c117d838bd02830b7de1919af3db388500d9d1b218dca5",
    ),
];

#[tokio::test]
async fn original_canonical_ga_channel_copies_store_rejects_equal_round_and_closes_profile_0() {
    canonical::replay_ga_channel(GA_CHANNEL, 0).await;
}

#[tokio::test]
async fn original_canonical_ga_channel_copies_store_rejects_equal_round_and_closes_profile_1() {
    canonical::replay_ga_channel(GA_CHANNEL, 1).await;
}

const GA_CREATE: [(&str, &str); 3] = [
    (
        include_str!("fixtures/fortuna_lima_canonical.json"),
        "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
    ),
    (
        include_str!("fixtures/ga_fate_forks_canonical_tail.json"),
        "fff50820d7a1361d05f68681601bf989a6d42af7310f72e84076441bfe3ebde1",
    ),
    (
        include_str!("fixtures/ga_create_canonical_tail.json"),
        "88ee6d5fbf2b362dfac504283a7f2becf8235d3e92e73fa5c75bbf63a61ab717",
    ),
];

#[tokio::test]
async fn original_canonical_ga_create_and_call_preserve_ids_receipts_and_reopen_profile_0() {
    canonical::replay_ga_create(GA_CREATE, 0).await;
}

#[tokio::test]
async fn original_canonical_ga_create_and_call_preserve_ids_receipts_and_reopen_profile_1() {
    canonical::replay_ga_create(GA_CREATE, 1).await;
}

#[tokio::test]
async fn original_canonical_ga_create_rosetta_operations_and_closing_balances_profile_0() {
    canonical::replay_ga_create_rosetta(GA_CREATE, 0).await;
}

#[tokio::test]
async fn original_canonical_ga_create_rosetta_operations_and_closing_balances_profile_1() {
    canonical::replay_ga_create_rosetta(GA_CREATE, 1).await;
}

#[tokio::test]
async fn original_canonical_minerva_vm3_mutates_through_fortuna_lima_and_reopens_profile_0() {
    canonical::mutable::replay(0).await;
}

#[tokio::test]
async fn original_canonical_minerva_vm3_mutates_through_fortuna_lima_and_reopens_profile_1() {
    canonical::mutable::replay(1).await;
}

#[tokio::test]
async fn original_canonical_aevm_gas_boundaries_after_reopen_profile_0() {
    canonical::mutable::replay_gas(0).await;
}

#[tokio::test]
async fn original_canonical_aevm_gas_boundaries_after_reopen_profile_1() {
    canonical::mutable::replay_gas(1).await;
}

#[tokio::test]
async fn original_canonical_ga_switch_restores_fate_across_iris_and_ceres_profile_0() {
    canonical::ga_switch::replay(0).await;
}

#[tokio::test]
async fn original_canonical_ga_switch_restores_fate_across_iris_and_ceres_profile_1() {
    canonical::ga_switch::replay(1).await;
}

#[tokio::test]
async fn original_canonical_ga_switch_restores_aevm_across_iris_and_ceres_profile_0() {
    canonical::ga_switch::replay(2).await;
}

#[tokio::test]
async fn original_canonical_ga_switch_restores_aevm_across_iris_and_ceres_profile_1() {
    canonical::ga_switch::replay(3).await;
}
