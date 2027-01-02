use ae_chain::{
    block::{Block, DecodeConfig},
    execution::{self, Parent, PreviousGeneration},
    key, rewards,
};
use ae_codec::{
    headers::{Header, HeaderMode},
    rlp::{self, Rlp},
};
use ae_consensus::headers;
use ae_crypto::blake2b_256;
use ae_execution::{contracts::aevm, transactions};
use ae_protocol::NetworkProfile;
use ae_state::{
    StateRoots, Trees, calls, contracts,
    genesis::{self, Network},
};
use ae_trie::{MemoryStore, NodeWriter, Overlay};
use ae_types::{AccountPublicKey, Hash256};
use num_bigint::BigInt;

fn bytes<'a>(field: &Rlp<'a>) -> &'a [u8] {
    let Rlp::Bytes(data) = field else {
        panic!("expected bytes")
    };
    data
}
fn root(field: &Rlp<'_>) -> Option<Hash256> {
    let data = bytes(field);
    (!data.is_empty()).then(|| Hash256(data.try_into().unwrap()))
}

#[derive(Default)]
struct SelfPayments {
    count: usize,
    isolated_blocks: usize,
    isolated_txs: usize,
    isolated_fees: u64,
}

struct Replay {
    oracle_changes: Vec<(u64, usize)>,
    oracle_cache: Option<Hash256>,
    payments: SelfPayments,
    micros: usize,
    signed: usize,
    events: usize,
    name_changes: Vec<(u64, bool)>,
    expiry_only: Vec<(u64, String)>,
    closed: BigInt,
    peak: (u64, u64, usize),
    gas_total: u64,
    finite: usize,
    wide: usize,
    high_fee: usize,
    budget_hash: String,
    cache_hash: String,
    closing: String,
    creations: Vec<(u64, u64)>,
    receipts: Vec<(u64, u64, u64, String)>,
    reward_changes: usize,
}

const KEY_33228: &str = "13f6e774c3777bf61dd99b747ac2cf571cba47cf876a7209e41fc1e05597154b";
const KEY_33048: &str = "91540ae01df671999bd16f58bc11e17ef5552cc7344b12f4922ca751c076d33d";
const KEY_32868: &str = "7424e90aa6a0a418708550a521ea0de31f879ae1bd1050e7ee616968bd8b1bfa";

#[test]
fn roma_generation_fees_and_preclaims_preserve_every_state_root() {
    let fixture = include_bytes!("fixtures/roma_32688_32868.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "d15decb46d2f8bd9b3b9c28ba0c0e8fb70a64ef2709fb6e88cf2795188982857"
    );
    let r = replay(
        fixture,
        32_688,
        "2b06698bf09ef1f27b4b81f4e5b34d00b66cb1055dca0285f49f456a641df587",
        4483,
    );
    assert_eq!((r.micros, r.signed, r.events), (949, 2096, 4187));
    assert_eq!(r.name_changes, [(32_867, true); 5]);
    assert!(r.creations.is_empty());
    assert!(r.expiry_only.is_empty());
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.closed, BigInt::from(5_005_000_043_063_440u64));
    assert_eq!(r.peak, (1_378_620, 32_746, 80));
    assert_eq!(r.gas_total, 36_113_580);
    assert_eq!((r.finite, r.wide, r.high_fee), (243, 2, 6));
    assert_eq!(
        r.budget_hash,
        "3dcd6ca16afd8881c876b74a7a7e7180a04c6b67c39302cf60cebdb38ae4e499"
    );
    assert_eq!(
        r.cache_hash,
        "5101c69b8a10cb504170e36fc37803287def8184ab45b89390db3fdb9e3cee70"
    );
    assert_eq!(r.closing, KEY_32868);
}

#[test]
fn roma_claims_and_aevm_creations_across_the_subsidy_change() {
    let fixture = include_bytes!("fixtures/roma_32868_33048.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "9352d3271cc01c51601002e8fa04fd837d55252cb068694f5b24c5937ce0fe47"
    );
    let r = replay(fixture, 32_868, KEY_32868, 196);
    assert_eq!((r.micros, r.signed, r.events), (30, 33, 64));
    // A pointer update can reuse an expiry index already written by a claim.
    assert_eq!(
        r.name_changes,
        [
            (32_869, true),
            (32_869, true),
            (32_869, false),
            (32_869, false),
            (32_871, true),
            (32_871, false),
            (32_871, false),
            (32_871, false),
            (32_872, true),
            (32_872, false),
            (32_889, true),
            (32_889, true),
            (32_890, true),
            (32_890, true),
            (32_890, false),
            (32_890, false)
        ]
    );
    assert_eq!(r.creations, [(33_018, 35), (33_027, 36)]);
    assert_eq!(r.closed, BigInt::from(3_968_540u64 + 2 * 193));
    assert!(r.expiry_only.is_empty());
    assert_eq!(r.reward_changes, 56);
    assert_eq!(r.peak, (1_680_600, 33_027, 1));
    assert_eq!(r.gas_total, 3_885_220);
    assert_eq!((r.finite, r.wide, r.high_fee), (24, 0, 0));
    assert_eq!(
        r.budget_hash,
        "6a46b026367fe2fcc62c95f436fa30674e4eb6ccb282741328f2530e45987d87"
    );
    assert_eq!(
        r.cache_hash,
        "f581d41cb687133ac12660343ae0018a0953b80a96de104d5ab948c63bec8d30"
    );
    assert_eq!(r.closing, KEY_33048);
}

// The opening witness contains only trie nodes fetched during execution.
// Child references preserve the hashes of untouched parts of mainnet state.
#[test]
fn roma_prunes_spent_preclaims_and_pays_the_lower_delayed_subsidy() {
    let fixture = include_bytes!("fixtures/roma_33048_33228.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "9b655dea3b9b09f016d0969541b68170d1d32c37e1521bca41bd30438a12a610"
    );
    let r = replay(fixture, 33_048, KEY_33048, 4_388);
    assert_eq!((r.micros, r.signed, r.events), (799, 1_897, 3_794));
    assert!(r.name_changes.is_empty() && r.creations.is_empty());
    assert_eq!(
        r.expiry_only,
        [
            (
                33_168,
                String::from("0a4efbe0ceced627e6d04be6c069fd147269f67e185ae12ea6987ae555900577")
            ),
            (
                33_172,
                String::from("8105cf184ff493cab45822f36449c21fa4f578a98284af9b9680a9b175963cfd")
            ),
            (
                33_190,
                String::from("d9e783e0d171f3c3654d8a377ad072da6d69a2a598b874e22190c53a7b0dd133")
            ),
        ]
    );
    assert_eq!(r.cache_hash, r.expiry_only[2].1);
    assert_eq!(r.closed, BigInt::from(3_000_039_143_100u64));
    assert_eq!(r.reward_changes, 124);
    assert_eq!(r.peak, (870_580, 33_198, 50));
    assert_eq!(r.gas_total, 32_761_920);
    assert_eq!((r.finite, r.wide, r.high_fee), (91, 1, 3));
    assert_eq!(
        r.budget_hash,
        "eed84a626393900e14e7d963c09ac15bfdcdcbbaae2037cceaca2b8b27c984b4"
    );
    assert_eq!(r.closing, KEY_33228);
}

#[test]
fn roma_self_payments_and_name_expiry_renewals() {
    let fixture = include_bytes!("fixtures/roma_33228_33408.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "66e65c81b40376ca3492e6cce90fc3a41fe8efdae948983d228dcf91ab3c486d"
    );
    let r = replay(fixture, 33_228, KEY_33228, 1_112);
    assert_eq!((r.micros, r.signed, r.events), (882, 3_315, 6_510));
    assert_eq!(r.payments.count, 2_837);
    assert_eq!(r.payments.isolated_blocks, 517);
    assert_eq!(r.payments.isolated_txs, 2_827);
    assert_eq!(r.payments.isolated_fees, 54_836_200);
    // A change to the name can reuse an existing expiry key.
    assert_eq!(r.name_changes.len(), 286);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, deadline)| *deadline)
            .count(),
        260
    );
    assert!(r.expiry_only.is_empty() && r.creations.is_empty());
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.closed, BigInt::from(5_000_000_064_541_690u64));
    assert_eq!(r.peak, (1_746_180, 33_337, 90));
    assert_eq!(r.gas_total, 63_084_120);
    assert_eq!((r.finite, r.wide, r.high_fee), (3_294, 3, 1));
    assert_eq!(
        r.budget_hash,
        "c3d2efd0cfd7c787884095644e9c18982dab3844e96ea88a0210da2ea2b9ff1d"
    );
    assert_eq!(
        r.cache_hash,
        "0034aab61df07d65a6f8d4655c34cb8e6976a710d653c597dd987b1116233688"
    );
    assert_eq!(
        r.closing,
        "b82488479a6d99a04ab9ed755e9faeb935f31ac0332df34072b9abaf679f82dc"
    );
}

#[test]
fn roma_calendar_calls_and_delayed_fees_match_the_original_receipts() {
    let fixture = include_bytes!("fixtures/roma_33408_33588.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "1d09ce2e08c24e67878eb8788634761a8a20c90fd2e2f99e18130f0ef957be60"
    );
    let r = replay(
        fixture,
        33_408,
        "b82488479a6d99a04ab9ed755e9faeb935f31ac0332df34072b9abaf679f82dc",
        108,
    );
    assert_eq!((r.micros, r.signed, r.events), (1_330, 9_489, 18_981));
    assert_eq!(r.creations, [(33_412, 37)]);
    // The digest covers the original serialized receipt, including the call target,
    // return value, gas price, logs and result type.
    assert_eq!(
        r.receipts,
        [
            (
                33_412,
                37,
                951,
                "dc53c09358ff916f6ee2da00e6ac07f3812938d70423b0ce15445b173daea883".to_owned()
            ),
            (
                33_413,
                38,
                21_586,
                "66592eb5a33482c398e602eded96122fe9873b5b050ec101a9786bac3f25e191".to_owned()
            ),
            (
                33_413,
                39,
                1_353,
                "63b758739b860cc05fb717a6d163c39c547a5f020cd716ac842781a9cbf888da".to_owned()
            ),
        ]
    );
    assert_eq!(
        r.closed,
        BigInt::from(5_001_000_189_713_930u64 + 951 + 21_586 + 1_353)
    );
    assert_eq!(r.payments.count, 9_473);
    assert_eq!(r.payments.isolated_blocks, 1_314);
    assert_eq!(r.payments.isolated_txs, 9_403);
    assert_eq!(r.payments.isolated_fees, 182_247_500);
    assert_eq!(r.peak, (3_102_100, 33_501, 160));
    assert_eq!(r.gas_total, 189_725_540);
    assert_eq!((r.finite, r.wide, r.high_fee), (9_481, 2, 2));
    assert_eq!(
        r.budget_hash,
        "b5a1c514dab7ee02ece31b0c52dea97b314ce18bee572a5c88bd094c0cc21a1a"
    );
    assert_eq!(r.reward_changes, 0);
    assert!(r.name_changes.is_empty() && r.expiry_only.is_empty());
    assert_eq!(
        r.cache_hash,
        "0034aab61df07d65a6f8d4655c34cb8e6976a710d653c597dd987b1116233688"
    );
    assert_eq!(
        r.closing,
        "439761b22fd10325a5b7facba01e861062d3dd955294f2f5bd65579d4409c92c"
    );
}
#[test]
fn roma_spent_preclaim_expiry_and_delayed_rewards_across_the_next_subsidy_change() {
    let fixture = include_bytes!("fixtures/roma_33588_33768.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "923423ad96556d46610f8890efaf06eded07f0eb4883c2dfd78925797cac6403"
    );
    let r = replay(
        fixture,
        33_588,
        "439761b22fd10325a5b7facba01e861062d3dd955294f2f5bd65579d4409c92c",
        4_864,
    );
    assert_eq!((r.micros, r.signed, r.events), (768, 2_006, 4_012));
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.closed, BigInt::from(10_004_000_041_330_010u64));
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.peak, (2_054_040, 33_691, 118));
    assert_eq!(r.gas_total, 34_584_760);
    assert_eq!((r.finite, r.wide, r.high_fee), (192, 0, 4));
    assert_eq!(
        r.budget_hash,
        "b2fa853537c1f30d1a5d3cb5d8ba50439bb4053244eaa6adf828d4e5942f8036"
    );
    // The scheduled subsidy falls at 33,612. Payouts still use the earning height.
    assert_eq!(r.reward_changes, 157);
    assert!(r.name_changes.is_empty());
    // The four cache-only passes remove 8, 94, 6 and 11 spent preclaims.
    assert_eq!(
        r.expiry_only,
        [
            (
                33_679,
                "c0bbe7799c18114f6390e84c470f7ff8aeacf09a5385db968de81c2293d8ef86".to_owned()
            ),
            (
                33_680,
                "bb1b1bbb013108b88ea5fd21d8ccd330c7ffb70bb6efac7cb396443ede1a761e".to_owned()
            ),
            (
                33_683,
                "170279edde7c9a975ec78a10de72fdb9e1da311b0dd9765ab2451be919490ee4".to_owned()
            ),
            (
                33_684,
                "a529537195c718977ddd5555c93b41ef7d559698ecfb9891112ad05f121eea3f".to_owned()
            )
        ]
    );
    assert_eq!(
        r.cache_hash,
        "a529537195c718977ddd5555c93b41ef7d559698ecfb9891112ad05f121eea3f"
    );
    assert_eq!(
        r.closing,
        "10332b254b002f60ed6592cbdeb7ccd4d7408e9ae11f27ba10239dfeeeba0789"
    );
}

#[test]
fn roma_delayed_subsidy_name_updates_and_contract_deposits() {
    let fixture = include_bytes!("fixtures/roma_33768_33948.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "be536c21bf05912c80f0d138c715eeb02730a3024d3dcbd210657e545cbaa943"
    );
    let r = replay(
        fixture,
        33_768,
        "10332b254b002f60ed6592cbdeb7ccd4d7408e9ae11f27ba10239dfeeeba0789",
        242,
    );
    assert_eq!((r.micros, r.signed, r.events), (1_295, 8_963, 17_921));
    assert_eq!(r.creations, [(33_852, 5), (33_854, 6), (33_940, 7)]);
    assert_eq!(
        r.receipts,
        [
            (
                33_852,
                5,
                193,
                "38713fbfe3b0271e55b547c21f9a6d2a09f5b7d9234cf17a4e7dfdc16c18c3d8".to_owned()
            ),
            (
                33_854,
                6,
                193,
                "65314e3a136ef70c2b493428369cc81b17199a7d782a69c108495875bcda2b6b".to_owned()
            ),
            (
                33_940,
                7,
                193,
                "18e1761210331ef0cebc8fb8e299a9184fc0c7c32b8b1d64fa64bf9d4a75e723".to_owned()
            )
        ]
    );
    assert_eq!(r.closed, BigInt::from(5_000_000_178_780_526u64 + 3 * 193));
    assert_eq!(r.payments.count, 8_917);
    assert_eq!(r.payments.isolated_blocks, 1_251);
    assert_eq!(r.payments.isolated_txs, 8_414);
    assert_eq!(r.payments.isolated_fees, 163_074_700);
    assert_eq!(r.peak, (2_907_300, 33_794, 150));
    assert_eq!(r.gas_total, 178_582_220);
    assert_eq!((r.finite, r.wide, r.high_fee), (8_948, 5, 1));
    assert_eq!(
        r.budget_hash,
        "26a86da4a8f60b4d17b62cb63324c450dcfeda16ed4439a871574eda2e953034"
    );
    // The last 434 AE award matures at 33,791. The others pay 433 AE.
    assert_eq!(r.reward_changes, 23);
    assert!(r.expiry_only.is_empty());
    // Updating a new claim in the same generation keeps its expiry key.
    assert_eq!(
        r.name_changes,
        [
            vec![(33_840, true); 3],
            vec![(33_846, true); 5],
            vec![(33_847, true); 4],
            vec![(33_847, false); 5]
        ]
        .concat()
    );
    assert_eq!(
        r.cache_hash,
        "f40ad867282fee8242bc579cd25dec549a5f73bcfe50b3948e9cebe95d3bec16"
    );
    assert_eq!(
        r.closing,
        "3530a18c85b649789b13a97ea6d52e8038dbfa1ee2443417145b73fe3b6b933d"
    );
}

#[test]
fn roma_continuous_execution_carries_roots_and_delayed_fees_between_windows() {
    let fixtures: &[&[u8]] = &[
        include_bytes!("fixtures/roma_32688_32868.rlp"),
        include_bytes!("fixtures/roma_32868_33048.rlp"),
        include_bytes!("fixtures/roma_33048_33228.rlp"),
        include_bytes!("fixtures/roma_33228_33408.rlp"),
        include_bytes!("fixtures/roma_33408_33588.rlp"),
        include_bytes!("fixtures/roma_33588_33768.rlp"),
        include_bytes!("fixtures/roma_33768_33948.rlp"),
        include_bytes!("fixtures/roma_33948_34128.rlp"),
        include_bytes!("fixtures/roma_34128_34308.rlp"),
        include_bytes!("fixtures/roma_34308_34488.rlp"),
        include_bytes!("fixtures/roma_34488_34668.rlp"),
        include_bytes!("fixtures/roma_34668_34848.rlp"),
        include_bytes!("fixtures/roma_34848_35028.rlp"),
        include_bytes!("fixtures/roma_35028_35208.rlp"),
        include_bytes!("fixtures/roma_35208_35388.rlp"),
        include_bytes!("fixtures/roma_35388_35568.rlp"),
        include_bytes!("fixtures/roma_35568_35748.rlp"),
        include_bytes!("fixtures/roma_35748_35928.rlp"),
        include_bytes!("fixtures/roma_35928_36108.rlp"),
        include_bytes!("fixtures/roma_36108_36288.rlp"),
        include_bytes!("fixtures/roma_36288_36468.rlp"),
        include_bytes!("fixtures/roma_36468_36648.rlp"),
        include_bytes!("fixtures/roma_36648_36828.rlp"),
        include_bytes!("fixtures/roma_36828_37008.rlp"),
        include_bytes!("fixtures/roma_37008_37188.rlp"),
        include_bytes!("fixtures/roma_37188_37368.rlp"),
        include_bytes!("fixtures/roma_37368_37548.rlp"),
        include_bytes!("fixtures/roma_37548_37728.rlp"),
        include_bytes!("fixtures/roma_37728_37908.rlp"),
        include_bytes!("fixtures/roma_37908_38088.rlp"),
        include_bytes!("fixtures/roma_38088_38268.rlp"),
        include_bytes!("fixtures/roma_38268_38448.rlp"),
        include_bytes!("fixtures/roma_38448_38628.rlp"),
        include_bytes!("fixtures/roma_38628_38808.rlp"),
        include_bytes!("fixtures/roma_38808_38988.rlp"),
        include_bytes!("fixtures/roma_38988_39168.rlp"),
        include_bytes!("fixtures/roma_39168_39348.rlp"),
        include_bytes!("fixtures/roma_39348_39528.rlp"),
        include_bytes!("fixtures/roma_39528_39708.rlp"),
        include_bytes!("fixtures/roma_39708_39888.rlp"),
        include_bytes!("fixtures/roma_39888_40068.rlp"),
        include_bytes!("fixtures/roma_40068_40248.rlp"),
        include_bytes!("fixtures/roma_40248_40428.rlp"),
        include_bytes!("fixtures/roma_40428_40608.rlp"),
        include_bytes!("fixtures/roma_40608_40788.rlp"),
        include_bytes!("fixtures/roma_40788_40968.rlp"),
        include_bytes!("fixtures/roma_40968_41148.rlp"),
        include_bytes!("fixtures/roma_41148_41328.rlp"),
        include_bytes!("fixtures/roma_41328_41508.rlp"),
        include_bytes!("fixtures/roma_41508_41688.rlp"),
        include_bytes!("fixtures/roma_41688_41868.rlp"),
    ];
    let r = replay_windows(
        fixtures,
        32_688,
        "2b06698bf09ef1f27b4b81f4e5b34d00b66cb1055dca0285f49f456a641df587",
        4483,
    );
    assert_eq!((r.micros, r.signed), (29_570, 89_503));
    assert_eq!(
        r.cache_hash,
        "3af4e95e64fcadb497c0825b1b79dfb510898379010c3f32ca0c201b744be148"
    );
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
    );
    assert_eq!(
        r.closing,
        "95d9d81d8f540656c4b676f61fabf896d776629207a67a6bd671b10340ae3104"
    );
}

#[test]
fn roma_spends_preserve_each_nonce_and_mature_prior_creation_fees() {
    let fixture = include_bytes!("fixtures/roma_33948_34128.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "2a24fd7052587bd65f6d3f63eaeb9c52fb3bd16c757f8248aa648e43f38175f4"
    );
    let r = replay(
        fixture,
        33_948,
        "3530a18c85b649789b13a97ea6d52e8038dbfa1ee2443417145b73fe3b6b933d",
        60,
    );
    assert_eq!((r.micros, r.signed, r.events), (1_139, 9_455, 18_910));
    assert_eq!(r.closed, BigInt::from(183_245_640u64));
    assert_eq!(r.payments.count, 9_450);
    assert_eq!(r.payments.isolated_blocks, 1_134);
    assert_eq!(r.payments.isolated_txs, 9_441);
    assert_eq!(r.payments.isolated_fees, 182_980_420);
    assert_eq!(r.peak, (2_695_660, 34_005, 139));
    assert_eq!(r.gas_total, 183_238_620);
    assert_eq!((r.finite, r.wide, r.high_fee), (9_451, 1, 0));
    assert_eq!(
        r.budget_hash,
        "2e6e93c3dc815a9a1c949eeae11b8eb2cc8472110235c1687b4b3cade72d19b6"
    );
    assert_eq!(r.reward_changes, 0);
    assert!(r.expiry_only.is_empty() && r.name_changes.is_empty());
    assert_eq!(
        r.cache_hash,
        "f40ad867282fee8242bc579cd25dec549a5f73bcfe50b3948e9cebe95d3bec16"
    );
    assert_eq!(
        r.closing,
        "b5489fe58c951464f2567b17325f942281e7b7f2c0bd802b9e1185ee8e03c2b9"
    );
}

#[test]
fn roma_credits_individual_spends_and_expires_five_spent_preclaims() {
    let fixture = include_bytes!("fixtures/roma_34128_34308.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "23fef9b238414b43b1295c09ce6cb97b5f32fd41075bb30057a47880122a2ba1"
    );
    let r = replay(
        fixture,
        34_128,
        "b5489fe58c951464f2567b17325f942281e7b7f2c0bd802b9e1185ee8e03c2b9",
        4_472,
    );
    assert_eq!((r.micros, r.signed, r.events), (920, 2_060, 4_120));
    assert_eq!(r.closed, BigInt::from(15_004_000_042_514_190u64));
    assert_eq!(r.payments.count, 1);
    assert_eq!(r.peak, (835_860, 34_168, 48));
    assert_eq!(r.gas_total, 35_517_040);
    assert_eq!((r.finite, r.wide, r.high_fee), (205, 3, 6));
    assert_eq!(
        r.budget_hash,
        "16e356c26ff4951f4e22b19a1190c9dc4774ea826776141980db8e2e35ce1498"
    );
    // The scheduled drop at 34,231 first affects payouts at 34,411.
    assert_eq!(r.reward_changes, 78);
    assert!(r.name_changes.is_empty());
    assert_eq!(
        r.expiry_only,
        [(
            34_147,
            "2c30d537bd3e3e7eabcbcef605c185e611bac8a5a57a7997b613abc695db7921".to_owned()
        )]
    );
    assert_eq!(r.cache_hash, r.expiry_only[0].1);
    assert_eq!(
        r.closing,
        "50c899c72db873a8d4066fdd31e8558991d52ac72dc16054aecc82983318b608"
    );
}

#[test]
fn roma_extended_oracle_refunds_only_the_expired_query_and_preserves_contract_receipts() {
    let fixture = include_bytes!("fixtures/roma_34308_34488.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "8c4944f6f5592827466dd76ec5284903897c5f420e757924b09d72c08f564036"
    );
    let r = replay(
        fixture,
        34_308,
        "50c899c72db873a8d4066fdd31e8558991d52ac72dc16054aecc82983318b608",
        191,
    );
    assert_eq!((r.micros, r.signed, r.events), (39, 46, 91));
    // Both calls consume the same budget. Tuple ordering selects the later height.
    assert_eq!(r.peak, (2_036_540, 34_471, 1));
    assert_eq!(r.gas_total, 11_651_833);
    assert_eq!((r.finite, r.wide, r.high_fee), (34, 6, 1));
    assert_eq!(
        r.budget_hash,
        "43047093de29126f22cb5b769abe834a366f7ce4a9d9bf95354dcbc2594f13df"
    );
    assert_eq!(r.closed, BigInt::from(1_000_011_898_627u64 + 14_824));
    assert_eq!(r.reward_changes, 102);
    assert_eq!(r.name_changes, [(34_419, true)]);
    assert!(r.expiry_only.is_empty());
    assert_eq!(
        r.cache_hash,
        "4498cd78116103c8b870a7bed4ec7b5c72ad01107757c915505c4c691cbefbcc"
    );
    // Registration and extension leave separate deadlines for the same oracle.
    assert_eq!(
        r.oracle_changes,
        [
            (34_421, 0),
            (34_424, 0),
            (34_424, 1),
            (34_443, 2),
            (34_450, 3),
            (34_451, 4),
            (34_455, 3)
        ]
    );
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "e1f67c279ffbad318a7a3521e7232b2f1f28879614c0cd4cec4344906eff91ad"
    );
    assert_eq!(
        r.creations,
        [(34_354, 8), (34_456, 9), (34_468, 1), (34_484, 1)]
    );
    assert_eq!(
        r.receipts,
        [
            (
                34354,
                8,
                193,
                "3b8a2e45ce6604f6059bcbf6d0065badf1d0195e3169f93edd15d3cee941a708".to_owned()
            ),
            (
                34456,
                9,
                193,
                "7b0badab3f85119e7fa574d515c00258d1a27c50ac641590308375fd7ee276e1".to_owned()
            ),
            (
                34468,
                1,
                3979,
                "8eb92b3e5b9126bc0a30935edb2e58b7d97afa3b66f9d1a110902a68c4a3d904".to_owned()
            ),
            (
                34470,
                2,
                3240,
                "89564181fcd1e7d5eab4cd7aca9e2ded289955fca782183732e9561dd961eba6".to_owned()
            ),
            (
                34471,
                3,
                3240,
                "ed170574f120cfb95c4cdc231aa08a310a8e1cacc4d8c43fc9dd392b22f2dfa8".to_owned()
            ),
            (
                34484,
                1,
                3979,
                "e503c5047658c1a9f6170b2c0e33a50ec5285d4bc7d4c845de4ae7013bf39e60".to_owned()
            )
        ]
    );
    assert_eq!(
        r.closing,
        "9e7325b4bb7b1fc3656760d0ed4c4f94ae06bb19957273dc0511b1f2efdede97"
    );
}

#[test]
fn roma_refunds_inherited_and_new_queries_and_pays_delayed_gas() {
    let fixture = include_bytes!("fixtures/roma_34488_34668.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "b014c4516c8bcc0e6f0c38d7386836545f8719f6bdf6a754a363e0cc61887860"
    );
    let r = replay(
        fixture,
        34_488,
        "9e7325b4bb7b1fc3656760d0ed4c4f94ae06bb19957273dc0511b1f2efdede97",
        4_531,
    );
    assert_eq!((r.micros, r.signed, r.events), (845, 1_975, 3_949));
    assert_eq!(r.closed, BigInt::from(5_004_000_040_992_176u64));
    assert_eq!(r.peak, (470_060, 34_654, 27));
    assert_eq!(r.gas_total, 34_118_901);
    assert_eq!((r.finite, r.wide, r.high_fee), (90, 3, 4));
    assert_eq!(
        r.budget_hash,
        "43fd4e7a4f8ccfad20c811c1a3fc5ab8b4b6e75fc4cdebff2054742988be852c"
    );
    assert_eq!(r.reward_changes, 0);
    assert!(r.name_changes.is_empty() && r.expiry_only.is_empty());
    assert_eq!(
        r.cache_hash,
        "4498cd78116103c8b870a7bed4ec7b5c72ad01107757c915505c4c691cbefbcc"
    );
    assert_eq!(
        r.oracle_changes,
        [
            (34_525, 2),
            (34_544, 1),
            (34_551, 0),
            (34_638, 1),
            (34_642, 0)
        ]
    );
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "e7010cf5e8b3a1735474088d038597ef611ba0a54ad21c80c09ef6521ebf4395"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(
        r.closing,
        "e50465d11088d9cb07662a9acba0b9b3cc955c3889465e9c5eefd10865571ca4"
    );
}

// Reconstruct only the oracle registry and a zero-balance refund recipient.
// The extended oracle still has its original registration deadline in the index.
#[test]
fn roma_reuses_an_expired_commitment_and_registers_two_oracles() {
    let fixture = include_bytes!("fixtures/roma_34668_34848.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "7e2807bb1462a9013d5c75eca8face5dc8cad27f3f47741f2ead44803dfddf18"
    );
    let r = replay(
        fixture,
        34_668,
        "e50465d11088d9cb07662a9acba0b9b3cc955c3889465e9c5eefd10865571ca4",
        652,
    );
    assert_eq!((r.micros, r.signed, r.events), (133, 170, 325));
    assert_eq!(r.closed, BigInt::from(5_002_000_003_639_320u64));
    assert_eq!(r.peak, (84_000, 34_712, 5));
    assert_eq!(r.gas_total, 2_856_266);
    assert_eq!((r.finite, r.wide, r.high_fee), (144, 3, 3));
    assert_eq!(
        r.budget_hash,
        "8c96e76a92707bdfe1eac317aa2c2d91ff6abf49fe2db91d06230accd07aa878"
    );
    assert_eq!(r.oracle_changes, [(34_779, 0), (34_796, 0)]);
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "a65ee4b615be671a3cfdc428533b271fb0ca16d204c676e593fb6345f18e94a6"
    );
    assert!(r.name_changes.iter().all(|&(_, expiry)| expiry));
    let heights: Vec<_> = r.name_changes.iter().map(|&(height, _)| height).collect();
    assert_eq!(
        heights,
        [
            34_720, 34_809, 34_814, 34_817, 34_817, 34_817, 34_817, 34_817, 34_817, 34_817, 34_817,
            34_817, 34_819, 34_819, 34_819, 34_819, 34_819, 34_819, 34_819, 34_820, 34_820, 34_820,
            34_820, 34_820, 34_820, 34_820, 34_820, 34_820, 34_836
        ]
    );
    assert!(r.expiry_only.is_empty());
    assert_eq!(
        r.cache_hash,
        "36dacad65369fc81e04765bae65d68aa27288392c597648020119eed870ef1b9"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    // At 34,847 the scheduled reward drops. Both credits still pay 432 AE.
    assert_eq!(r.reward_changes, 2);
    assert_eq!(
        r.closing,
        "3410f84fb5dd615445ab4887380a91687089a80cded5c2cbb5b592c5328c091a"
    );
}

#[test]
fn roma_revokes_an_updated_name_and_reuses_an_expired_oracle() {
    let fixture = include_bytes!("fixtures/roma_34848_35028.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "436a6525c893c014e8dbc4954b2688980b514554cd36de82c38bec2f3dd7195b"
    );
    let r = replay(
        fixture,
        34_848,
        "3410f84fb5dd615445ab4887380a91687089a80cded5c2cbb5b592c5328c091a",
        201,
    );
    assert_eq!((r.micros, r.signed, r.events), (32, 32, 64));
    assert_eq!(r.closed, BigInt::from(15_000_000_007_532_081u64));
    assert_eq!(r.peak, (2_033_300, 34_851, 1));
    assert_eq!(r.gas_total, 7_535_064);
    assert_eq!((r.finite, r.wide, r.high_fee), (7, 0, 3));
    assert_eq!(
        r.budget_hash,
        "46a02e7a8a522f7aa6e1cf744857f31d0e2d5a99d4985bd8f673a1641ca13719"
    );
    assert_eq!(r.creations, [(34_850, 2), (34_851, 3), (34_854, 5)]);
    assert_eq!(
        r.receipts,
        [
            (
                34850,
                2,
                193,
                "fc34304ecee4cb14a571826d1fc154755c0ef2b6721050213542484f7ed0e558".to_owned()
            ),
            (
                34851,
                3,
                193,
                "c2bf4a135ae91ea9ae4cabda0581c6b90e69472eeef7b863830404ac38e4bb6f".to_owned()
            ),
            (
                34851,
                4,
                192,
                "5610e3c701a59867424d00579643cf611a72daa1a032a9e4c61eb258ca301325".to_owned()
            ),
            (
                34854,
                5,
                193,
                "696b7a4f886076a17124b20a4b579c191f00b0f2a0a765f75467bdfe95f5f785".to_owned()
            )
        ]
    );
    assert_eq!(r.reward_changes, 178);
    assert_eq!(
        r.oracle_changes,
        [
            (34_903, 0),
            (34_917, 0),
            (34_920, 0),
            (34_925, 1),
            (34_929, 0)
        ]
    );
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "d15e7e56fa1d4c0819e36b6fb110d1729ae7355f5b4bbbbeb9015efef464dc0e"
    );
    assert_eq!(
        r.name_changes,
        [
            (34_922, true),
            (34_923, true),
            (34_923, false),
            (34_923, true)
        ]
    );
    assert!(r.expiry_only.is_empty());
    assert_eq!(
        r.cache_hash,
        "634ae00a30605ba6ccb26ba2f9525eb9f8b4f96e250cee7d8ca7e57d54a63adc"
    );
    assert_eq!(
        r.closing,
        "299012718cd94e7419fde5ae2a3f1671e21475d9768dd5f2f56e23970617e6a3"
    );
}

#[test]
fn roma_refunds_three_queries_and_prunes_live_and_spent_commitments() {
    let fixture = include_bytes!("fixtures/roma_35028_35208.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "8b5d3200f366a99852c2dffa466b4dcb1aee70d62f4df77c2ca4f0973807e99b"
    );
    let r = replay(
        fixture,
        35_028,
        "299012718cd94e7419fde5ae2a3f1671e21475d9768dd5f2f56e23970617e6a3",
        4660,
    );
    assert_eq!((r.micros, r.signed, r.events), (891, 2_123, 4_243));
    assert_eq!(r.closed, BigInt::from(10_003_000_043_911_400u64));
    assert_eq!(r.peak, (3_091_520, 35_170, 175));
    assert_eq!(r.gas_total, 36_981_643);
    assert_eq!((r.finite, r.wide, r.high_fee), (211, 2, 4));
    assert_eq!(
        r.budget_hash,
        "2d15b0ea226d97ea4d1061e35849d4e2e69286887f01b2163d9201dbb610e5d1"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.payments.count, 1);
    assert_eq!(r.payments.isolated_blocks, 0);
    assert_eq!(
        r.oracle_changes,
        [
            (35_041, 0),
            (35_112, 1),
            (35_116, 0),
            (35_117, 1),
            (35_121, 0),
            (35_127, 1),
            (35_131, 0)
        ]
    );
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "e7010cf5e8b3a1735474088d038597ef611ba0a54ad21c80c09ef6521ebf4395"
    );
    assert_eq!(
        r.name_changes,
        [(35_110, true), (35_115, true), (35_137, true)]
    );
    // Ten consumed preclaims lose their expiry entries together.
    assert_eq!(
        r.expiry_only,
        [(
            35_118,
            "f6b5b2838ba4dcd2c47089d665ba61ef5e8ddbda7ad7f2ebcd42c047097ffcef".to_owned()
        )]
    );
    assert_eq!(
        r.cache_hash,
        "ac2d781f32ef5ce781aadcb2d32d22f196adac35fae6f00d2fd4ab9551805977"
    );
    assert_eq!(
        r.closing,
        "81d31e6307ee46c0467bbe86b41ff109d45d0fe8ce8be1d8340eec7d0aa26953"
    );
}

#[test]
fn roma_answered_queries_reuse_or_extend_deadlines() {
    let fixture = include_bytes!("fixtures/roma_35208_35388.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "ebea93d35ceafa044224a75965cf24a456db03564d0c6aa4b07ed6646e860804"
    );
    let r = replay(
        fixture,
        35_208,
        "81d31e6307ee46c0467bbe86b41ff109d45d0fe8ce8be1d8340eec7d0aa26953",
        397,
    );
    assert_eq!((r.micros, r.signed, r.events), (105, 123, 214));
    assert_eq!(r.closed, BigInt::from(15_001_000_002_408_390u64));
    assert_eq!(r.peak, (159_840, 35_380, 9));
    assert_eq!(r.gas_total, 2_072_774);
    assert_eq!((r.finite, r.wide, r.high_fee), (104, 1, 4));
    assert_eq!(
        r.budget_hash,
        "e1d337d76b4b9bd73c2692e5a04b1cbe139762bd97415ac4c93d240d3ad79603"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.payments.count, 0);
    assert_eq!(
        r.oracle_changes,
        [
            (35_300, 1),
            (35_300, 1),
            (35_300, 2),
            (35_301, 2),
            (35_346, 3),
            (35_346, 3)
        ]
    );
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "a44dcda30d1562ff4fc03192042b28d7f0aba5fe5d35b4fdce36d3a5948039ae"
    );
    assert_eq!(r.name_changes.len(), 67);
    assert_eq!(
        r.name_changes
            .iter()
            .filter_map(|&(h, changed)| (!changed).then_some(h))
            .collect::<Vec<_>>(),
        [
            35_365, 35_369, 35_379, 35_381, 35_381, 35_381, 35_383, 35_383, 35_383
        ]
    );
    assert_eq!(
        r.expiry_only,
        [(
            35_223,
            "baf769085f7b23460d8c87f21d5aa1916c6dd9f2dec94115685af8f4262bbe19".to_owned()
        )]
    );
    assert_eq!(
        r.cache_hash,
        "344c681a2bfe5be3800536261cbdf51eff56690cb9feb26a7bc25e8b0b50faa1"
    );
    assert_eq!(
        r.closing,
        "46c5857a6d2b81a50bb8812b38541c7cf72e0d83d4087d0288ff64baf35f8adf"
    );
}

// Recreate the closing registry in isolation and advance only its expiry queue.
fn check_answered_expiry(
    live: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    owner: AccountPublicKey,
) {
    use ae_execution::oracles::prune;
    let mut sample: Trees =
        Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    let current = live.oracles.oracle(owner.0).unwrap().unwrap();
    let mut original = current.clone();
    original.expires_by = 35_421u64.into();
    sample.oracles.insert_oracle(&original).unwrap();
    sample.oracles.enter_oracle(&current).unwrap();
    for (nonce, start, until, answer) in [
        (18_462u64, 35_400u64, 35_400u64, "143"),
        (18_464, 35_400, 35_401, "520"),
        (18_466, 35_446, 35_446, "l520"),
    ] {
        let id = ae_state::oracles::query_id(owner, &nonce.into(), owner.0).0;
        let q = live.oracles.query(owner.0, id).unwrap().unwrap();
        assert_eq!(q.response.as_deref(), Some(answer.as_bytes()));
        assert_eq!(q.query, b"Is AE?");
        assert_eq!(q.expires_by.to_u64(), Ok(until));
        assert_eq!(q.response_ttl.to_u64(), Ok(100));
        assert_eq!(q.fee.to_u64(), Ok(20_000));
        let mut open = q.clone();
        open.response = None;
        open.expires_by = start.into();
        sample.oracles.insert_query(&open).unwrap();
        sample.oracles.enter_query(&q).unwrap();
    }
    assert_eq!(sample.oracles.root_hash(), live.oracles.root_hash());
    assert_eq!(
        sample.oracles.cache_root_hash(),
        live.oracles.cache_root_hash()
    );
    let (derived, mut restored) = oracle_imports(&sample);
    assert_eq!(
        hex::encode(derived.oracles.cache_root_hash().unwrap().0),
        "0bb0fdf56569ed4431dde24bda7bec54de3f852cd7801262d98aa8a5e23a2b17"
    );
    // The answer one key later leaves a stale entry beside a live deadline.
    // An answered query has already paid the oracle and must never be refunded.
    for (height, registry, cache) in [
        (
            35_401u64,
            "c6aa0060a2cbffac33ab76ef8efeab7bcdfa13c2e3d09b3305e3b1bf8af1f48c",
            "d0a5e2299a75ddfda1959ee964bdaf5202b32696cabf8d1b387cf2fcbc873f0d",
        ),
        (
            35_402u64,
            "315189cbb54498210f2328d3282d6cf594c7c2c51ce84b3a787ec9ddf6945627",
            "04f97c322a459c2b5249dd36a84af2e7922cac67b8367244765765573eb9e94c",
        ),
        (
            35_422u64,
            "315189cbb54498210f2328d3282d6cf594c7c2c51ce84b3a787ec9ddf6945627",
            "8d4f65a747d2e434f03ae7a04604b72b23ae8dab36c240a3cfd025350b8e5b27",
        ),
        (
            35_447u64,
            "ea883e7ed2a80e463fd8064694933374efb98932aa21129167ef97c74652feb0",
            "e3f595ebb97703281f62013574f154825ab590d16be2a838d85c2a82ba39f8ce",
        ),
        (35_922u64, "", ""),
    ] {
        let before = (
            restored.oracles.root_hash(),
            restored.oracles.cache_root_hash(),
        );
        assert!(
            prune(&mut restored.accounts, &mut restored.oracles, height - 1)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            (
                restored.oracles.root_hash(),
                restored.oracles.cache_root_hash()
            ),
            before
        );
        assert!(
            prune(&mut restored.accounts, &mut restored.oracles, height)
                .unwrap()
                .is_empty()
        );
        assert!(restored.accounts.lookup(owner).unwrap().is_none());
        assert_eq!(
            restored
                .oracles
                .root_hash()
                .map(|v| hex::encode(v.0))
                .unwrap_or_default(),
            registry
        );
        assert_eq!(
            restored
                .oracles
                .cache_root_hash()
                .map(|v| hex::encode(v.0))
                .unwrap_or_default(),
            cache
        );
    }
}

#[test]
fn roma_channel_creation_and_answered_query_expiry_cross_the_reward_change() {
    let fixture = include_bytes!("fixtures/roma_35388_35568.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "d0d0c97672c59867c87e4f206742b238e6909bebedc5bc770c75b2dd7a2f66a8"
    );
    let r = replay(
        fixture,
        35_388,
        "46c5857a6d2b81a50bb8812b38541c7cf72e0d83d4087d0288ff64baf35f8adf",
        131,
    );
    assert_eq!((r.micros, r.signed, r.events), (14, 14, 30));
    assert_eq!(r.closed, BigInt::from(2_282_420 + 3_240));
    assert_eq!(r.peak, (2_036_540, 35_394, 1));
    assert_eq!(r.gas_total, 2_255_240);
    assert_eq!((r.finite, r.wide, r.high_fee), (6, 1, 0));
    assert_eq!(
        r.budget_hash,
        "2d38641b77e6b376da6dc7d61d8c6896efd954743a6fea11e86d08d953cb7a2a"
    );
    assert!(r.creations.is_empty());
    assert_eq!(
        r.receipts,
        [(
            35_394,
            2,
            3_240,
            "d4c96d813af6d8003d3648020b613b31775cf4631b7be3fd7fc535dd75ac75b8".to_owned()
        )]
    );
    // The schedule falls at 35,463. All 106 remaining payments still use the earlier subsidy.
    assert_eq!(r.reward_changes, 106);
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.oracle_changes, [(35_401, 2), (35_402, 1), (35_447, 0)]);
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "e3f595ebb97703281f62013574f154825ab590d16be2a838d85c2a82ba39f8ce"
    );
    assert!(r.name_changes.is_empty() && r.expiry_only.is_empty());
    assert_eq!(
        r.cache_hash,
        "344c681a2bfe5be3800536261cbdf51eff56690cb9feb26a7bc25e8b0b50faa1"
    );
    assert_eq!(
        r.closing,
        "2bf00ebd1f25fdf47417ec586830eb943cbb78edebc8f86df4c082148493b0e5"
    );
}

#[test]
fn roma_repeated_name_updates_and_preclaim_pruning_across_the_delayed_subsidy_change() {
    let fixture = include_bytes!("fixtures/roma_35568_35748.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "cd941b623ca49472eac352de057b704dd843da98082e828c376820e6a36f50ba"
    );
    let r = replay(
        fixture,
        35_568,
        "2bf00ebd1f25fdf47417ec586830eb943cbb78edebc8f86df4c082148493b0e5",
        5_116,
    );
    assert_eq!((r.micros, r.signed, r.events), (1_247, 2_357, 4_658));
    assert_eq!(r.closed, BigInt::from(10_003_000_048_549_090u64));
    assert_eq!(r.peak, (737_660, 35_609, 43));
    assert_eq!(r.gas_total, 40_562_860);
    assert_eq!((r.finite, r.wide, r.high_fee), (385, 2, 5));
    assert_eq!(
        r.budget_hash,
        "b5838d2203524da8d7847e4fb31db039e35023762db6de41e82541ac818bfa5b"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    // The first 430 AE award arrives at 35,643. The preceding 74 still pay 431 AE.
    assert_eq!(r.reward_changes, 74);
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "e3f595ebb97703281f62013574f154825ab590d16be2a838d85c2a82ba39f8ce"
    );
    assert_eq!(r.name_changes.len(), 132);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        89
    );
    // Six pruning passes clear the expiry keys of 27 spent preclaims.
    assert_eq!(
        r.expiry_only,
        [
            (
                35_664,
                "2b1655183658bb29324525ac8f52996fb33c7fbac56291813d7889fc762b9571".to_owned()
            ),
            (
                35_668,
                "483c93f56ff3776327cfb8c152a96aab4ecede3f8d56a95e7db43777d83c36b4".to_owned()
            ),
            (
                35_677,
                "61c9226bccfd8e5818c785d64784b843884507efbdeff0c55ab842d072d6844a".to_owned()
            ),
            (
                35_679,
                "f1569e0f07f0c22e16ec61baaa6d9e51ba3bbf283b463d9f84c70206644ff8d6".to_owned()
            ),
            (
                35_680,
                "241d913f96084f3a3d1cda17274d875d2140e5f76d94c77308fa709653480125".to_owned()
            ),
            (
                35_681,
                "efa40269862679bcc77aaea64b5c2c63ca1370178388083b30cbbd0eb1a6e8ab".to_owned()
            )
        ]
    );
    assert_eq!(
        r.cache_hash,
        "a7e5ca0cf162fbf5be6b67acb9cb61d6c16480dbf5c100ba14b2e8db5d31180a"
    );
    assert_eq!(
        r.closing,
        "ccbbf190c397e6b5b9da61f3c6b503284e43e9fe307ac6907276211e393e8b51"
    );
}

#[test]
fn roma_channel_funding_and_aevm_calls_before_the_last_oracle_expires() {
    let fixture = include_bytes!("fixtures/roma_35748_35928.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "cc99d3e9019370792910fd06974a155b96a3fc4575040b67232fcb9f9f661e15"
    );
    let r = replay(
        fixture,
        35_748,
        "ccbbf190c397e6b5b9da61f3c6b503284e43e9fe307ac6907276211e393e8b51",
        530,
    );
    assert_eq!((r.micros, r.signed, r.events), (192, 216, 402));
    assert_eq!(r.closed, BigInt::from(15_001_000_008_258_420u64 + 6_480));
    assert_eq!(r.peak, (2_036_540, 35_900, 1));
    assert_eq!(r.gas_total, 7_696_220);
    assert_eq!((r.finite, r.wide, r.high_fee), (182, 1, 4));
    assert_eq!(
        r.budget_hash,
        "17b418455571dbd894d9e1cd5f4b4a7325c6f6d7297b09f4d46dc0fa761367c4"
    );
    assert!(r.creations.is_empty());
    assert_eq!(
        r.receipts,
        [
            (
                35_872,
                3,
                3_240,
                "9f0640e834b90e74345a9600d32ce5f2263d8b40de84b655deb4ae519980ad41".to_owned()
            ),
            (
                35_900,
                4,
                3_240,
                "03be2a6697394d49206820c072e26373ab72c5274b31f45f2882432adefe346a".to_owned()
            )
        ]
    );
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.oracle_changes, [(35_922, 0)]);
    assert!(r.oracle_cache.is_none());
    assert_eq!(r.name_changes.len(), 145);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        103
    );
    assert!(r.expiry_only.is_empty());
    assert_eq!(
        r.cache_hash,
        "0694128cb45230a9fa4a8f9333b703e427645188185ffae9235d3fbfa5c82244"
    );
    assert_eq!(
        r.closing,
        "2b80155120b93ed2288b3efbb21946d0b13d8f49864921debfd6765f1260ddd6"
    );
}

#[test]
fn roma_stale_preclaims_channel_reserves_and_delayed_call_gas() {
    let fixture = include_bytes!("fixtures/roma_35928_36108.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "4e557543f702ad646170193d10645b3a94fa8c3040af5c94c95000a1694b402e"
    );
    let r = replay(
        fixture,
        35_928,
        "2b80155120b93ed2288b3efbb21946d0b13d8f49864921debfd6765f1260ddd6",
        5_034,
    );
    assert_eq!((r.micros, r.signed, r.events), (1_016, 2_075, 4_114));
    assert_eq!(r.closed, BigInt::from(10_001_000_042_806_410u64));
    assert_eq!(r.peak, (574_640, 36_085, 33));
    assert_eq!(r.gas_total, 35_787_960);
    assert_eq!((r.finite, r.wide, r.high_fee), (199, 0, 3));
    assert_eq!(
        r.budget_hash,
        "23c700f198e7f139dc121743e091434cd316d9fb8693a8bac88e14c9f63ec8c8"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    // The current schedule drops to 429 AE at 36,077. All 180 payouts still use 430 AE.
    assert_eq!(r.reward_changes, 32);
    assert!(r.oracle_changes.is_empty() && r.oracle_cache.is_none());
    assert_eq!(r.name_changes.len(), 110);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        90
    );
    // All 67 consumed commitments disappear from the expiry index over 19 keys.
    // Compare the ordered height and cache root after every pruning pass.
    assert_eq!(
        r.expiry_only.iter().map(|(h, _)| *h).collect::<Vec<_>>(),
        [
            35_966, 35_968, 35_970, 36_005, 36_011, 36_014, 36_017, 36_018, 36_019, 36_021, 36_023,
            36_050, 36_069, 36_070, 36_071, 36_072, 36_073, 36_076, 36_083
        ]
    );
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "f8f2cf2a9a62c60e4c6b783c18334da84c91c8abe485cc457b663071c069c7ee"
    );
    assert_eq!(
        r.cache_hash,
        "42d8908b597b1292c7ca757375cf7b073fd10beccf6eb1d0ee4312e9ad7afaa3"
    );
    assert_eq!(
        r.closing,
        "e7ff093d054eecba89f57759988ea4493c47d8a844fdbb626a15b942e89588b7"
    );
}

#[test]
fn roma_name_protection_creation_and_call_across_the_delayed_subsidy_change() {
    let fixture = include_bytes!("fixtures/roma_36108_36288.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "72df6abb3e97c9322a846f616fe5b45f243a4abae4dc93f9e8e0622f2f768fde"
    );
    let r = replay(
        fixture,
        36_108,
        "e7ff093d054eecba89f57759988ea4493c47d8a844fdbb626a15b942e89588b7",
        2_087,
    );
    assert_eq!((r.micros, r.signed, r.events), (926, 1_073, 1_839));
    assert_eq!(
        r.closed,
        BigInt::from(10_001_000_029_198_540u64 + 193 + 192)
    );
    assert_eq!(r.peak, (2_033_300, 36_207, 1));
    assert_eq!(r.gas_total, 21_767_020);
    assert_eq!((r.finite, r.wide, r.high_fee), (1_036, 2, 3));
    assert_eq!(
        r.budget_hash,
        "00dd60bd8d84e1b76ba1e28e0d53991cbf7cd68f0c4f1c7be5365517b585c231"
    );
    assert_eq!(r.creations, [(36_207, 6)]);
    assert_eq!(
        r.receipts,
        [
            (
                36_207,
                6,
                193,
                "e2ea6f00ac01b3d651964d95d9a2662c7a108187a5ff86fd26d33ecee90ed5be".to_owned()
            ),
            (
                36_207,
                7,
                192,
                "09ae40b81650194a26be924238b19db7524a175512779c395b30a122689e14fa".to_owned()
            )
        ]
    );
    assert_eq!(r.payments.count, 0);
    // The last delayed 430 AE payout arrives at 36,256.
    assert_eq!(r.reward_changes, 148);
    assert!(r.oracle_changes.is_empty() && r.oracle_cache.is_none());
    assert_eq!(r.name_changes.len(), 780);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        638
    );
    // Thirteen pruning passes clear 41 spent commitments without a registry change.
    assert_eq!(
        r.expiry_only.iter().map(|(h, _)| *h).collect::<Vec<_>>(),
        [
            36_123, 36_124, 36_125, 36_127, 36_129, 36_140, 36_141, 36_147, 36_151, 36_153, 36_154,
            36_155, 36_157
        ]
    );
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "f74d6a6483ee6178e8d60e100b57b2fbc74aa2e1e3dcc01d8fcc48bfc5a91b27"
    );
    assert_eq!(
        r.cache_hash,
        "efedfcddedc96a8c1067093fb09ac007c78ef0743255a1b07a3f0c13bac1beaa"
    );
    assert_eq!(
        r.closing,
        "99eae0ef727a4380e394aed4a4de118b5e49b74334147624003be02069929a88"
    );
}

#[test]
fn roma_larger_channel_deposits_and_delayed_creation_and_call_gas() {
    let fixture = include_bytes!("fixtures/roma_36288_36468.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "3c345e69cfe9d01db7ef9314f9d583eb1b8e778e232961b0cd48b7ba6cc7f242"
    );
    let r = replay(
        fixture,
        36_288,
        "99eae0ef727a4380e394aed4a4de118b5e49b74334147624003be02069929a88",
        830,
    );
    assert_eq!((r.micros, r.signed, r.events), (329, 363, 650));
    assert_eq!(r.closed, BigInt::from(5_000_000_007_228_870u64));
    assert_eq!(r.peak, (124_320, 36_453, 7));
    assert_eq!(r.gas_total, 6_140_580);
    assert_eq!((r.finite, r.wide, r.high_fee), (328, 2, 1));
    assert_eq!(
        r.budget_hash,
        "2599eed7277cb77cfba753b829d1bebbd2200e9153b54b2c70c8d82582ecf414"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert!(r.oracle_changes.is_empty() && r.oracle_cache.is_none());
    assert_eq!(r.name_changes.len(), 290);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        256
    );
    // The expiry index drops 44 spent preclaims over nine keys.
    assert_eq!(
        r.expiry_only.iter().map(|(h, _)| *h).collect::<Vec<_>>(),
        [
            36_367, 36_374, 36_376, 36_377, 36_380, 36_402, 36_406, 36_408, 36_412
        ]
    );
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "55baad65323f77cb120ba3fd56795bbea316f5b521a8bb5cbb4d3b26ac44d6b2"
    );
    assert_eq!(
        r.cache_hash,
        "67232313acd0e2b61617ca64b1ee1cb55d2fdf982f817ad13cf3a39f33b1405c"
    );
    assert_eq!(
        r.closing,
        "287870bb936625128a0fc4b1e38c6975937e0a33233c28add76b7ee9a7706c92"
    );
}

#[test]
fn roma_channel_funding_amid_spends_and_name_renewals() {
    let fixture = include_bytes!("fixtures/roma_36468_36648.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "634881906a3c17d0a6ab758ec06c891ad9d1f5f4af650c6d66ffdadfbaa44b26"
    );
    let r = replay(
        fixture,
        36_468,
        "287870bb936625128a0fc4b1e38c6975937e0a33233c28add76b7ee9a7706c92",
        6_441,
    );
    assert_eq!((r.micros, r.signed, r.events), (1_396, 2_524, 4_878));
    assert_eq!(r.closed, BigInt::from(10_001_000_051_766_350u64));
    assert_eq!(r.peak, (1_496_640, 36_561, 86));
    assert_eq!(r.gas_total, 43_312_400);
    assert_eq!((r.finite, r.wide, r.high_fee), (711, 0, 3));
    assert_eq!(
        r.budget_hash,
        "1e7e4bc759a66df770fa08d81939980736986a9396918b5f3870f6712ecdfb7f"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert!(r.oracle_changes.is_empty() && r.oracle_cache.is_none());
    assert_eq!(r.name_changes.len(), 427);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        373
    );
    // These 62 keys remove 353 stale entries without changing live names.
    assert_eq!(r.expiry_only.len(), 62);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "5b333b73c201e0cbbdb4fa3db166af7ca254f942ef138e7a4d01499fffe5dd3d"
    );
    assert_eq!(
        r.cache_hash,
        "3cfa4a232a7bfa9da1c4ff8aec1982433563ce588206338ce7c3c3e3ee6268ca"
    );
    assert_eq!(
        r.closing,
        "ab8cc24e6b7186d4e2de67f3aff7431aeaf9eb4010bf6f65be00f4e9ebb145e7"
    );
}

#[test]
fn roma_delayed_subsidies_across_the_drop_to_428_ae() {
    let fixture = include_bytes!("fixtures/roma_36648_36828.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "97a6e3981dc4dd532cde005069a983c4a4acd97704c8c07d22c6fc5cb6d127f3"
    );
    let r = replay(
        fixture,
        36_648,
        "ab8cc24e6b7186d4e2de67f3aff7431aeaf9eb4010bf6f65be00f4e9ebb145e7",
        1_289,
    );
    assert_eq!((r.micros, r.signed, r.events), (132, 141, 249));
    assert_eq!(r.closed, BigInt::from(10_001_000_002_694_960u64));
    assert_eq!(r.peak, (67_260, 36_710, 4));
    assert_eq!(r.gas_total, 2_376_720);
    assert_eq!((r.finite, r.wide, r.high_fee), (112, 4, 3));
    assert_eq!(
        r.budget_hash,
        "fbbe21f4658500f470d04ce29c44ec86e83b0ee6aecc484cbaa0dcfb38094d90"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    // The current rate drops at 36,691. Every credited generation still earned 429 AE.
    assert_eq!(r.reward_changes, 138);
    assert!(r.oracle_changes.is_empty() && r.oracle_cache.is_none());
    assert_eq!(r.name_changes.len(), 90);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        83
    );
    // 216 expired commitments leave their live names unchanged.
    assert_eq!(r.expiry_only.len(), 20);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "b72d1909e57066db1df2bf146a9f79b4dfade06dbcb54d0ee58e2e23f1b88cf1"
    );
    assert_eq!(
        r.cache_hash,
        "e81989f802566caf12d472c84f997d1c2b641d702c288dfc0ea89ea0767f1167"
    );
    assert_eq!(
        r.closing,
        "fad12483e45dc635d5f8cdf1059da0f87970ef8122931f3b92fddb3b99ea8abd"
    );
}

#[test]
fn roma_delayed_rate_change_and_revoked_name_removal() {
    let fixture = include_bytes!("fixtures/roma_36828_37008.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "e26fc3183ef7d561023c3039343b3e104af9ae6044d02280a4b0bc0556d9771c"
    );
    let r = replay(
        fixture,
        36_828,
        "fad12483e45dc635d5f8cdf1059da0f87970ef8122931f3b92fddb3b99ea8abd",
        220,
    );
    assert_eq!((r.micros, r.signed, r.events), (13, 13, 25));
    assert_eq!(r.closed, BigInt::from(244_270u64));
    assert_eq!(r.peak, (17_760, 36_969, 1));
    assert_eq!(r.gas_total, 218_560);
    assert_eq!((r.finite, r.wide, r.high_fee), (8, 1, 0));
    assert_eq!(
        r.budget_hash,
        "3b7c1806c5f2d7a0dbe5d57374e1b43815abff007a9b0c4fc79839575038556d"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert!(r.oracle_changes.is_empty() && r.oracle_cache.is_none());
    // The last 42 older grants still pay 429 AE. The rest pay 428 AE.
    assert_eq!(r.reward_changes, 42);
    assert_eq!(
        r.name_changes,
        [
            (36_940, true),
            (36_968, true),
            (36_969, true),
            (36_969, false)
        ]
    );
    assert_eq!(r.expiry_only.len(), 6);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "146c866ff2de81e868be64a31329d99373b0cfbe8edca990083fb6cc228adacf"
    );
    assert_eq!(
        r.cache_hash,
        "c3705aaa808dd8859eede0dbb1c3b959d432a71916a11ef847d4c9bb5480cf0a"
    );
    assert_eq!(
        r.closing,
        "b52cdc67d5d903868c59c9f0d2bba941350cad7267f680be01d3fdb6a6f5bd43"
    );
}

fn check_revoked_name_removal(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    height: u64,
) {
    use ae_state::names::{Name, Names};
    let id = ae_state::names::hashing::name_hash(b"pppkkk.test").0;
    let removed = height >= 36_940;
    let entry = trees.names.name(id).unwrap();
    if removed {
        assert!(entry.is_none());
    } else {
        let revoked = entry.unwrap();
        assert_eq!(revoked.expires_by.to_u64(), Ok(36_939));
        assert_eq!(revoked.status, b"revoked");
    }
    // Rebuild the two expiry keys independently. The earlier update left
    // a later deadline that must survive removal of the revoked record.
    for ttl in [36_939u64, 84_923] {
        let mut sample = Names::new(MemoryStore::default(), MemoryStore::default());
        sample
            .enter_name(&Name::new(id, AccountPublicKey([0; 32]), ttl.into()))
            .unwrap();
        let (key, value) = sample.cache().iter().next().unwrap().unwrap();
        let expected = (!removed || ttl != 36_939).then_some(value);
        assert_eq!(trees.names.cache().get(&key).unwrap(), expected);
    }
}

#[test]
fn roma_repeated_name_updates_and_ordered_pointer_targets() {
    let fixture = include_bytes!("fixtures/roma_37008_37188.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "73c7446959db60c9961f5faa31ed5d42537dc1025a3f87a3da0aa8556e71d770"
    );
    let r = replay(
        fixture,
        37_008,
        "b52cdc67d5d903868c59c9f0d2bba941350cad7267f680be01d3fdb6a6f5bd43",
        5_404,
    );
    assert_eq!((r.micros, r.signed, r.events), (1_418, 2_625, 5_040));
    assert_eq!(r.closed, BigInt::from(10_002_000_055_660_360u64));
    assert_eq!(r.peak, (642_720, 37_054, 37));
    assert_eq!(r.gas_total, 45_077_300);
    assert_eq!((r.finite, r.wide, r.high_fee), (773, 0, 4));
    assert_eq!(
        r.budget_hash,
        "8176d3f803a6647ef9676aa8d7250af8978e5920129ff037b32ed8b0367e93fb"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert!(r.oracle_changes.is_empty() && r.oracle_cache.is_none());
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.name_changes.len(), 481);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        380
    );
    assert_eq!(r.expiry_only.len(), 9);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "108eaf5ce2d05aafd49f47713d6d3e99a41985513459c8aac93c94a2145b33f5"
    );
    assert_eq!(
        r.cache_hash,
        "f6030d864b2e2a08f3266d9eb6dd4bbc415460f865ae051affe38918af456bcc"
    );
    assert_eq!(
        r.closing,
        "451af0d7d29163ba5ab7534fc1e4f4ee3bfe91801707da4c74315e32ca19caed"
    );
}

#[derive(Default)]
struct PointerUpdates {
    names: std::collections::BTreeSet<[u8; 32]>,
    widths: [usize; 4],
    targets: [usize; 3],
    unchanged: usize,
    records: Vec<u8>,
}
impl PointerUpdates {
    fn record(
        &mut self,
        tx: [u8; 32],
        prior: &ae_state::names::Name,
        current: &ae_state::names::Name,
    ) {
        use ae_state::names::PointerValue;
        use ae_types::IdTag;
        assert_eq!(prior.hash, current.hash);
        self.names.insert(current.hash);
        self.unchanged += usize::from(prior == current);
        let width = match current.pointers.len() {
            1 => 0,
            2 => 1,
            3 => 2,
            7 => 3,
            n => panic!("unexpected pointer count {n}"),
        };
        self.widths[width] += 1;
        for pointer in &current.pointers {
            let PointerValue::Id(id) = &pointer.value else {
                panic!("unexpected Roma data pointer")
            };
            let index = match id.tag {
                IdTag::Account => 0,
                IdTag::Oracle => 1,
                IdTag::Contract => 2,
                other => panic!("unexpected target {other:?}"),
            };
            self.targets[index] += 1;
        }
        // Preserve the signed order and the exact stored bytes on both sides
        // of each update, including repeated writes that leave the leaf unchanged.
        self.records.extend_from_slice(&tx);
        self.records.extend_from_slice(&current.hash);
        for name in [prior, current] {
            let raw = name.serialize().unwrap();
            self.records
                .extend_from_slice(&(raw.len() as u64).to_be_bytes());
            self.records.extend_from_slice(&raw);
        }
    }

    fn check(&self) {
        assert_eq!(self.names.len(), 188);
        assert_eq!(self.unchanged, 9);
        assert_eq!(self.widths, [198, 7, 1, 4]);
        assert_eq!(self.targets, [238, 4, 1]);
        assert_eq!(
            hex::encode(ae_crypto::sha256(&self.records).0),
            "12fa1ac3d2c5de803c3c4290e7bace092e569c61d153dd0f99055f6e8f61c890"
        );
    }
}

#[test]
fn roma_delayed_subsidy_and_same_generation_name_updates() {
    let fixture = include_bytes!("fixtures/roma_37188_37368.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "aca4f9c1d9204c837a71bb4919d675286d03f81bdbcd5055101a90025eff034a"
    );
    let r = replay(
        fixture,
        37_188,
        "451af0d7d29163ba5ab7534fc1e4f4ee3bfe91801707da4c74315e32ca19caed",
        726,
    );
    assert_eq!((r.micros, r.signed, r.events), (98, 109, 193));
    assert_eq!(r.closed, BigInt::from(2_144_000u64));
    assert_eq!(r.peak, (117_640, 37_190, 7));
    assert_eq!(r.gas_total, 1_834_520);
    assert_eq!((r.finite, r.wide, r.high_fee), (90, 2, 0));
    assert_eq!(
        r.budget_hash,
        "84af3054379b705aed86b067660375291cbbb4bb4792125b16b76dba940340af"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert!(r.oracle_changes.is_empty() && r.oracle_cache.is_none());
    assert_eq!(r.payments.count, 2);
    // The rate drops at 37,303. The last 66 rewards still pay 428 AE
    // because the new rate first matures at 37,483.
    assert_eq!(r.reward_changes, 66);
    assert_eq!(r.name_changes.len(), 70);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        48
    );
    assert_eq!(r.expiry_only.len(), 26);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "053466cfceb8fd7a67b41d054010b30231e8052d7b3ba8514b079d47ccb33580"
    );
    assert_eq!(
        r.cache_hash,
        "a30636875d923cc4e6a0cbd00ad0d0c6f70f439aeae2e51a64b21e31071adeeb"
    );
    assert_eq!(
        r.closing,
        "b90a4f1c831787dd393d30c26c0753f6237ef0110cb5cfb19edc2dde4d6913f1"
    );
}

#[test]
fn roma_first_delayed_427_ae_reward_and_name_commitments() {
    let fixture = include_bytes!("fixtures/roma_37368_37548.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "5f8474c35a1518e9600eef84a6779ab78f7f907926217f8015953fc926c25495"
    );
    let r = replay(
        fixture,
        37_368,
        "b90a4f1c831787dd393d30c26c0753f6237ef0110cb5cfb19edc2dde4d6913f1",
        5_330,
    );
    assert_eq!((r.micros, r.signed, r.events), (865, 2_138, 4_181));
    assert_eq!(r.closed, BigInt::from(10_001_000_044_068_220u64));
    assert_eq!(r.peak, (1_289_760, 37_522, 74));
    assert_eq!(r.gas_total, 36_870_800);
    assert_eq!((r.finite, r.wide, r.high_fee), (307, 0, 3));
    assert_eq!(
        r.budget_hash,
        "cf293fcd307d872857f5cf743292fd4ac60f8077139cc87ef01ea8cac2f71051"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert!(r.oracle_changes.is_empty() && r.oracle_cache.is_none());
    assert_eq!(r.payments.count, 0);
    // The first 114 rewards still pay 428 AE. The 427 AE subsidy earned
    // at 37,303 first matures at 37,483.
    assert_eq!(r.reward_changes, 114);
    assert_eq!(r.name_changes.len(), 218);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        165
    );
    assert_eq!(r.expiry_only.len(), 14);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "b8ae44691d91d6d780340377e1dd5819fab4da8b473a45e06289e74e7bfdc0e0"
    );
    assert_eq!(
        r.cache_hash,
        "4f1c43ef9d027f002ae96b6f58ea0bae04475fc950eaaaadb177e3145d01c09c"
    );
    assert_eq!(
        r.closing,
        "3b3e4267881357eab8a2342c87c496d24a50d893d3863a7a816bf56dcbad7fad"
    );
}

#[test]
fn roma_self_query_replaces_its_deadline_and_pays_the_oracle_once() {
    let fixture = include_bytes!("fixtures/roma_37548_37728.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "c4d64528654c4438367f20fcb8e38665a5322abc40227c4a38a47efcfe5609e8"
    );
    let r = replay(
        fixture,
        37_548,
        "3b3e4267881357eab8a2342c87c496d24a50d893d3863a7a816bf56dcbad7fad",
        624,
    );
    assert_eq!((r.micros, r.signed, r.events), (136, 168, 334));
    assert_eq!(r.closed, BigInt::from(10_001_000_003_414_330u64));
    assert_eq!(r.peak, (185_060, 37_630, 11));
    assert_eq!(r.gas_total, 2_823_382);
    assert_eq!((r.finite, r.wide, r.high_fee), (143, 6, 3));
    assert_eq!(
        r.budget_hash,
        "985fe2e1f7f3d67722ec1645e2aea8ce27cd48df095fe3dd572156cad1e0240e"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert!(r.name_changes.is_empty());
    assert_eq!(
        r.expiry_only,
        [(
            37_552,
            "f4b5a611867395a0ca837f75459a546d3a5ba21c35dc59a492446ea8f925cade".to_owned()
        )]
    );
    assert_eq!(
        r.cache_hash,
        "f4b5a611867395a0ca837f75459a546d3a5ba21c35dc59a492446ea8f925cade"
    );
    assert_eq!(r.oracle_changes, [(37_702, 0), (37_707, 1), (37_721, 1)]);
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "058094cd4e95e58bd5b690a8a6a283ee0e335db2461dbb93e31008283717a622"
    );
    assert_eq!(
        r.closing,
        "e9dc4545952af98597bd52e1de16508f6addb2eab5e2c69e60441b6074275d85"
    );
}

#[test]
fn roma_overlapping_self_queries_refund_only_the_unanswered_query() {
    let fixture = include_bytes!("fixtures/roma_37728_37908.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "41e9e28bddc0a98dc0fa708fb85e34287e4d1d471bfa5c8fb0944d499e225390"
    );
    let r = replay(
        fixture,
        37_728,
        "e9dc4545952af98597bd52e1de16508f6addb2eab5e2c69e60441b6074275d85",
        490,
    );
    assert_eq!((r.micros, r.signed, r.events), (12, 12, 23));
    assert_eq!(r.closed, BigInt::from(243_410u64));
    assert_eq!(r.peak, (16_884, 37_753, 1));
    assert_eq!(r.gas_total, 201_524);
    assert_eq!((r.finite, r.wide, r.high_fee), (6, 0, 0));
    assert_eq!(
        r.budget_hash,
        "0a10769bda342e286c29fa5911b8dbb9a6bc4dab9f0a387cd1b72eb839a99c67"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert!(r.name_changes.is_empty());
    assert_eq!(r.expiry_only.len(), 9);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "020c43ad2fc222445123f15cad9129f190d60dead8f89a2b303c9c8c5c1f3bb9"
    );
    assert_eq!(
        r.cache_hash,
        "240ca55eb4ada7836d96345559b6e62aefe7ceddc88eeb52e1630d0d6aa4af0a"
    );
    assert_eq!(
        r.oracle_changes,
        [(37_753, 2), (37_772, 1), (37_774, 0), (37_903, 0)]
    );
    assert!(r.oracle_cache.is_none());
    assert_eq!(
        r.closing,
        "cd6b8056695b4de5c587365fa4cf4d4c2f509afe7e95fefeaab0df193bb0ea2e"
    );
}

// The response at 37,721 shortened the first query's
// lifetime. Its old index survives both queries. Check every key and micro
// so an extra credit followed by a later debit cannot cancel out unnoticed.
fn check_overlapping_queries(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    operator: AccountPublicKey,
    header: &Header,
) {
    let height = header.common().height;
    let submitted = height > 37_753 || (height == 37_753 && matches!(header, Header::Micro(_)));
    let actor = trees.accounts.lookup(operator).unwrap().unwrap();
    let (nonce, debit) = if !submitted {
        (18_487, 0u64)
    } else if height <= 37_773 {
        (18_488, 50_000)
    } else {
        (18_488, 30_000)
    };
    assert_eq!(actor.nonce().to_u64(), Ok(nonce));
    assert_eq!(
        actor.balance().add(&debit.into()),
        ae_types::Unsigned::from_decimal("82739999999617660311").unwrap()
    );

    let oracle = trees.oracles.oracle(operator.0).unwrap();
    assert_eq!(oracle.is_some(), height <= 37_902);
    if let Some(record) = oracle {
        assert_eq!(record.expires_by.to_u64(), Ok(37_902));
    }
    let mut ids = Vec::new();
    for (seq, live, expires) in [
        (18_486u64, height <= 37_771, 37_771),
        (18_488, submitted && height <= 37_773, 37_773),
    ] {
        let id = ae_state::oracles::query_id(operator, &seq.into(), operator.0).0;
        let query = trees.oracles.query(operator.0, id).unwrap();
        assert_eq!(query.is_some(), live);
        if let Some(q) = query {
            ids.push(id);
            assert_eq!(q.sender.value, operator.0);
            assert_eq!(q.oracle.value, operator.0);
            assert_eq!(q.sender_nonce.to_u64(), Ok(seq));
            assert_eq!(q.fee.to_u64(), Ok(20_000));
            assert_eq!(q.expires_by.to_u64(), Ok(expires));
            if seq == 18_488 {
                assert!(q.is_open());
                assert_eq!(q.query, b"aebtc");
                assert_eq!(q.response_ttl.to_u64(), Ok(3));
            } else {
                assert_eq!(q.response.unwrap(), b"AE:BTC:0.00023:BINANCE:15873983743");
            }
        }
    }
    ids.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(trees.oracles.query_ids(operator.0).unwrap(), ids);
    let index = trees.oracles.cache_root_hash();
    let expected = match height {
        _ if !submitted => "058094cd4e95e58bd5b690a8a6a283ee0e335db2461dbb93e31008283717a622",
        37_753..=37_771 => "478ea5cc329011f737ad0459c8d266c6bc590e3fc0ee9c52721cbbc05c992165",
        37_772..=37_773 => "8c83a76b0f7274de6c4bc4b78ff02c75367b2448131fb4527bb9236ac8fc5c74",
        37_774..=37_787 => "6f25e3782522ca7761a24426e6552f9e536431b9b9499c5c41f8249e64c0e7f7",
        37_788..=37_902 => "1f83ec19d451b012c37d32439536bdf04ecac6d12bf0e95f3241b0dc70011cba",
        _ => {
            assert!(index.is_none() && trees.oracles.root_hash().is_none());
            return;
        }
    };
    assert_eq!(hex::encode(index.unwrap().0), expected);
}

fn check_self_query_step(
    partial: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    operator: AccountPublicKey,
    height: u64,
    before: ae_types::Unsigned,
) {
    // The sender and operator coincide. The query escrows 20,000.
    // A single response releases the escrow to that same account.
    let (nonce, debit) = match height {
        37_702 => (18_485, 20_000u64),
        37_707 => (18_486, 50_000),
        37_721 => (18_487, 10_000),
        _ => panic!("unexpected oracle transaction at {height}"),
    };
    let actor = partial.accounts.lookup(operator).unwrap().unwrap();
    assert_eq!(actor.nonce().to_u64(), Ok(nonce));
    assert_eq!(actor.balance().add(&debit.into()), before);
    let current = partial.oracles.oracle(operator.0).unwrap().unwrap();
    assert_eq!(current.expires_by.to_u64(), Ok(37_902));
    assert_eq!(current.query_fee.to_u64(), Ok(20_000));
    assert_eq!(current.abi_version.to_u64(), Ok(0));
    assert_eq!(current.query_format, b"string");
    assert_eq!(current.response_format, b"string");
    let entry = partial
        .oracles
        .query(
            operator.0,
            ae_state::oracles::query_id(operator, &18_486u64.into(), operator.0).0,
        )
        .unwrap();
    if height == 37_702 {
        assert!(entry.is_none())
    } else {
        let q = entry.unwrap();
        assert_eq!(q.sender.value, operator.0);
        assert_eq!(q.oracle.value, operator.0);
        assert_eq!(q.sender_nonce.to_u64(), Ok(18_486));
        assert_eq!(q.query, b"AE:PRICE:BTC");
        assert_eq!(q.response_ttl.to_u64(), Ok(50));
        assert_eq!(q.fee.to_u64(), Ok(20_000));
        if height == 37_707 {
            assert!(q.is_open());
            assert_eq!(q.expires_by.to_u64(), Ok(37_787));
        } else {
            assert_eq!(q.response.unwrap(), b"AE:BTC:0.00023:BINANCE:15873983743");
            assert_eq!(q.expires_by.to_u64(), Ok(37_771));
        }
    }
}

// Keep this probe separate from historical execution. With no more transactions,
// the answer expires first, leaving the older query deadline in the index.
fn check_self_query_expiry(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    operator: AccountPublicKey,
) {
    use ae_execution::oracles::prune;
    let id = ae_state::oracles::query_id(operator, &18_486u64.into(), operator.0).0;
    let answer = trees.oracles.query(operator.0, id).unwrap().unwrap();
    let mut open = answer.clone();
    open.response = None;
    open.expires_by = 37_787u64.into();
    let mut sample: Trees =
        Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    sample
        .oracles
        .insert_oracle(&trees.oracles.oracle(operator.0).unwrap().unwrap())
        .unwrap();
    sample.oracles.insert_query(&open).unwrap();
    sample.oracles.enter_query(&answer).unwrap();
    assert_eq!(sample.oracles.root_hash(), trees.oracles.root_hash());
    assert_eq!(
        sample.oracles.cache_root_hash(),
        trees.oracles.cache_root_hash()
    );
    let (derived, mut restored) = oracle_imports(&sample);
    // Rebuilding uses raw leaf keys and TTLs. Only an exact restore
    // includes the superseded deadline and the original key encoding.
    assert_eq!(
        hex::encode(derived.oracles.cache_root_hash().unwrap().0),
        "30e0dc6497e7f1d0eefa8991afc81a1569ca7b963ef15fbfcfdbe4ea99aa5552"
    );
    assert_eq!(
        hex::encode(restored.oracles.cache_root_hash().unwrap().0),
        "058094cd4e95e58bd5b690a8a6a283ee0e335db2461dbb93e31008283717a622"
    );
    assert!(matches!(
        prune(&mut restored.accounts, &mut restored.oracles, 37_773),
        Err(ae_execution::Error::ReferenceException {
            class: "error",
            reason: "function_clause"
        })
    ));
    assert_eq!(restored.roots(), sample.roots());
    assert_eq!(
        restored.oracles.cache_root_hash(),
        sample.oracles.cache_root_hash()
    );
    let pair = |s: &Trees| (s.oracles.root_hash(), s.oracles.cache_root_hash());
    let root_hex = |h: Option<Hash256>| h.map(|v| hex::encode(v.0)).unwrap_or_default();
    for (height, tree, index) in [
        (
            37_772,
            "12491472f89ade7e267dda62a0ad8ea9bf2ae1f2803ead711c4ec425701b8cc7",
            "6f25e3782522ca7761a24426e6552f9e536431b9b9499c5c41f8249e64c0e7f7",
        ),
        (
            37_788,
            "12491472f89ade7e267dda62a0ad8ea9bf2ae1f2803ead711c4ec425701b8cc7",
            "1f83ec19d451b012c37d32439536bdf04ecac6d12bf0e95f3241b0dc70011cba",
        ),
        (37_903, "", ""),
    ] {
        let before = pair(&restored);
        assert!(
            prune(&mut restored.accounts, &mut restored.oracles, height - 1)
                .unwrap()
                .is_empty()
        );
        assert_eq!(pair(&restored), before);
        assert!(
            prune(&mut restored.accounts, &mut restored.oracles, height)
                .unwrap()
                .is_empty()
        );
        let (root, cache) = pair(&restored);
        assert_eq!(root_hex(root), tree);
        assert_eq!(root_hex(cache), index);
        assert!(restored.accounts.lookup(operator).unwrap().is_none());
    }
}

#[test]
fn roma_answered_queries_and_extension_across_the_426_ae_subsidy_change() {
    let fixture = include_bytes!("fixtures/roma_37908_38088.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "321a594de3b7c139d26fc92f042065715976c08ecc4ddff5adefdd72a4258ac5"
    );
    let r = replay(
        fixture,
        37_908,
        "cd6b8056695b4de5c587365fa4cf4d4c2f509afe7e95fefeaab0df193bb0ea2e",
        5_541,
    );
    assert_eq!((r.micros, r.signed, r.events), (1_375, 2_699, 5_240));
    assert_eq!(r.closed, BigInt::from(10_003_000_054_715_000u64));
    assert_eq!(r.peak, (1_818_240, 38_012, 108));
    assert_eq!(r.gas_total, 46_555_806);
    assert_eq!((r.finite, r.wide, r.high_fee), (847, 1, 4));
    assert_eq!(
        r.budget_hash,
        "c5b5de449a0b574ac3e0086beb7ba194ddbed857c494e572ecb5c1ed5171afa9"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(
        (
            r.payments.count,
            r.payments.isolated_blocks,
            r.payments.isolated_txs,
            r.payments.isolated_fees
        ),
        (4, 1, 4, 112_000)
    );
    assert_eq!(r.reward_changes, 174);
    assert_eq!(r.name_changes.len(), 379);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "f83faf017ae46df267f6655c7b04213fd9561d8a6e26a60f03d0b9d9c802f32e"
    );
    assert!(r.expiry_only.is_empty());
    assert_eq!(
        r.cache_hash,
        "9077e768b36eae65cbf84c406ee3f65614b36f7d133c4e6b0f5e4d0962deda9e"
    );
    assert_eq!(
        r.oracle_changes,
        [
            (37_985, 0),
            (37_988, 1),
            (37_988, 1),
            (37_988, 2),
            (37_991, 2),
            (38_019, 1),
            (38_022, 0),
            (38_035, 0)
        ]
    );
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "f758523560e99cbf5d9c8772f7700da326f6b3325b72a0de21575097680a1fd3"
    );
    assert_eq!(
        r.closing,
        "6ba807e859a6e05c9060b54cf4c3341070d8fe9c177e715c2ce28fd41b4c9cc1"
    );
}

// Both self-queries escrow 100,000. Each answer pays it back once and
// shortens the deadline. Pruning either answer must leave the balance alone.
fn check_extended_oracle(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    operator: AccountPublicKey,
    height: u64,
) {
    let actor = trees.accounts.lookup(operator).unwrap().unwrap();
    let nonce = actor.nonce().to_u64().unwrap();
    let debit = match nonce {
        18_488 => 0,
        18_489 => 20_000,
        18_493 => 132_000,
        18_494 => 262_000,
        18_495 => 192_000,
        18_496..=18_505 => 322_000 + (nonce - 18_496) * 42_000,
        18_506 => 630_000,
        18_507 => 660_000,
        18_508 => 690_000,
        18_509 => 720_000,
        18_510 => 3_762_000,
        _ => panic!("unexpected operator nonce {nonce}"),
    };
    assert_eq!(
        actor.balance().add(&debit.into()),
        ae_types::Unsigned::from_decimal("82739999999617630311").unwrap()
    );
    let oracle = trees.oracles.oracle(operator.0).unwrap();
    assert_eq!(oracle.is_some(), nonce >= 18_489);
    if let Some(record) = oracle {
        // Each extension adds to the previous deadline, including both at 38,132.
        let expiry = match nonce {
            18_507 => 38_285,
            18_508 => 38_385,
            18_509 | 18_510 => 38_785,
            _ => 38_185,
        };
        assert_eq!(record.expires_by.to_u64(), Ok(expiry));
    }
    let mut ids = Vec::new();
    for (n, answer, expires) in [(18_494u64, 18_495, 38_018), (18_496, 18_506, 38_021)] {
        let id = ae_state::oracles::query_id(operator, &n.into(), operator.0).0;
        let query = trees.oracles.query(operator.0, id).unwrap();
        assert_eq!(query.is_some(), nonce >= n && height <= expires);
        if let Some(q) = query {
            ids.push(id);
            assert_eq!(q.sender.value, operator.0);
            assert_eq!(q.oracle.value, operator.0);
            assert_eq!(q.sender_nonce.to_u64(), Ok(n));
            assert_eq!(q.fee.to_u64(), Ok(100_000));
            assert_eq!(q.query, b"aebtc");
            assert_eq!(q.response_ttl.to_u64(), Ok(30));
            assert_eq!(q.is_open(), nonce < answer);
            assert_eq!(
                q.expires_by.to_u64(),
                Ok(if nonce < answer { 38_088 } else { expires })
            );
        }
    }
    ids.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(trees.oracles.query_ids(operator.0).unwrap(), ids);
}

#[test]
fn roma_name_transfer_protection_expiry_and_consecutive_oracle_extensions() {
    let fixture = include_bytes!("fixtures/roma_38088_38268.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "c52929ae9d552a0daf25298bdb2fb4d5253c4cccc279dab4fb4e385b4cac4964"
    );
    let r = replay(
        fixture,
        38_088,
        "6ba807e859a6e05c9060b54cf4c3341070d8fe9c177e715c2ce28fd41b4c9cc1",
        383,
    );
    assert_eq!((r.micros, r.signed, r.events), (76, 91, 165));
    assert_eq!(r.closed, BigInt::from(10_000_000_004_729_600u64));
    assert_eq!(r.peak, (213_120, 38_217, 12));
    assert_eq!(r.gas_total, 1_690_193);
    assert_eq!((r.finite, r.wide, r.high_fee), (63, 4, 2));
    assert_eq!(
        r.budget_hash,
        "a8eca24865446e2fcbbfe9537e353662b6949dce38ddaab0e0368ce0cc97eaf8"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 6);
    assert_eq!(r.name_changes.len(), 29);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "bc7cf2d783975138aac104d986a7225d957776fb9d9be858ab748f8378ec5623"
    );
    assert!(r.expiry_only.is_empty());
    assert_eq!(
        r.cache_hash,
        "5c4da3968ef57da1c612204387b63aa875e2b4b56d79a615cb9088d954c6eca0"
    );
    assert_eq!(r.oracle_changes, [(38_132, 0), (38_132, 0)]);
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "a4ccbb9b7bbca4859569a3d4cec5f33013442a522b5891b7caee22a04c441cad"
    );
    assert_eq!(
        r.closing,
        "21f1ada6ef5bbe98e0e15ff3c4e5fbeac5ab4d142e330d8a4dcbd9e0b4953d37"
    );
}

#[test]
fn roma_channel_funding_preserves_oracle_and_prunes_superseded_deadlines() {
    let fixture = include_bytes!("fixtures/roma_38268_38448.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "413f5f19c8b845285db94948a99dc771affbe60d957c3a69c07dc8b74cd2267b"
    );
    let r = replay(
        fixture,
        38_268,
        "21f1ada6ef5bbe98e0e15ff3c4e5fbeac5ab4d142e330d8a4dcbd9e0b4953d37",
        750,
    );
    assert_eq!((r.micros, r.signed, r.events), (18, 18, 35));
    assert_eq!(r.closed, BigInt::from(344_460u64));
    assert_eq!(r.peak, (17_760, 38_428, 1));
    assert_eq!(r.gas_total, 303_440);
    assert_eq!((r.finite, r.wide, r.high_fee), (12, 1, 0));
    assert_eq!(
        r.budget_hash,
        "76279de71b1714a4d68e5518dbe56a6edd97f41c8d8cc3b39c82ab7ca5ae6ac2"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.name_changes.len(), 6);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "0b58828d6fc321dcbf61e70a1a6157ed1b5987266fd958dfb3e464f208d994c6"
    );
    // The 147 spent preclaims retain expiry entries at twenty heights.
    assert_eq!(r.expiry_only.len(), 20);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "8fd254ec52cc93a3c6323086c32da1f73c38c5f4481f2864695a824c576ef8c9"
    );
    assert_eq!(
        r.cache_hash,
        "282cc3bcba516c25fd4fae908370d4d5ed2372e42b82de60a1b5d897c7fcb426"
    );
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "0967cd12566893fee88bf6d9ed0f603bdb25d63025a8b98b2a18159075bfa58a"
    );
    assert_eq!(
        r.closing,
        "f3a947042c00e838af21bfd3357e3acd6562a2b45b837d454515f4a18591d2b4"
    );
}

#[test]
fn roma_live_commitment_expiry_and_ordered_utf8_pointers_across_the_subsidy_drop() {
    let fixture = include_bytes!("fixtures/roma_38448_38628.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "19c0d04e4ebd1ce2d41794089873622fc4eb4e3ada9473ef3bb926bcc0970480"
    );
    let r = replay(
        fixture,
        38_448,
        "f3a947042c00e838af21bfd3357e3acd6562a2b45b837d454515f4a18591d2b4",
        4661,
    );
    assert_eq!((r.micros, r.signed, r.events), (927, 2097, 4180));
    assert_eq!(r.closed, BigInt::from(15_213_000_044_867_860u64));
    assert_eq!(r.peak, (739_900, 38_485, 44));
    assert_eq!(r.gas_total, 36_114_420);
    assert_eq!((r.finite, r.wide, r.high_fee), (254, 2, 7));
    assert_eq!(
        r.budget_hash,
        "c050060e8d2f424d5703759dafda52a54c19edb17b01dbd2e57d2ecec0ffb5dd"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    // Earning keys still paid 426 AE for all 104 keys on the new schedule.
    assert_eq!(r.reward_changes, 104);
    assert_eq!(r.name_changes.len(), 37);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "85206f624c083acb26d8363be707b689717d09d1d7fb786b47f1b1e0e2c3c8de"
    );
    assert_eq!(
        r.expiry_only,
        vec![
            (
                38_515,
                "78b6f66e892c044ba333420c08cba72cff9b73136d1cac5309acc9011d9bdf87".into()
            ),
            (
                38_524,
                "588b2071bf1924039eb826c14dbea6161b07bc5d69d84e50cd55646d2206bc05".into()
            )
        ]
    );
    assert_eq!(
        r.cache_hash,
        "3f5b63542c95c3dea4406691c68be11f6973bd92a83e4e4ed7853d78d7b32352"
    );
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "0967cd12566893fee88bf6d9ed0f603bdb25d63025a8b98b2a18159075bfa58a"
    );
    assert_eq!(
        r.closing,
        "444c0bbcb13633bd0015c1cdd1d0dc9ce3d27176c6c00b33f7219aac498bfef1"
    );
}

#[test]
fn roma_repeated_pointer_replacements_and_last_oracle_expiry() {
    let fixture = include_bytes!("fixtures/roma_38628_38808.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "4fca3263311a23d280a6ee401bdc7fee74f2aba813584f2d3fb7da5de147e766"
    );
    let r = replay(
        fixture,
        38_628,
        "444c0bbcb13633bd0015c1cdd1d0dc9ce3d27176c6c00b33f7219aac498bfef1",
        308,
    );
    assert_eq!((r.micros, r.signed, r.events), (54, 57, 94));
    assert_eq!(r.closed, BigInt::from(5_000_000_001_198_730u64));
    assert_eq!(r.peak, (48_980, 38_657, 3));
    assert_eq!(r.gas_total, 1_029_540);
    assert_eq!((r.finite, r.wide, r.high_fee), (49, 2, 1));
    assert_eq!(
        r.budget_hash,
        "421bfbbd77e61e679e852e78c93bd1f7d1b5e47c92c7cfcd9d7ec4f49bcf9175"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    // The earning key first paid the lower subsidy at height 38,705.
    assert_eq!(r.reward_changes, 76);
    assert_eq!(r.name_changes.len(), 37);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "3480e761861c708d82a011035d0d99a45207408d66f28d56a591aa89f1758c86"
    );
    assert_eq!(r.expiry_only.len(), 6);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "1b461f5d1c9049b969f4c68d5443f4d6be2f212a1471592beaec3c31c0e5efd3"
    );
    assert_eq!(
        r.cache_hash,
        "45ebb0888cf5d4f7f25e77c54e84096e3c215678dc2837ef700b2138bd21ba33"
    );
    assert_eq!(r.oracle_changes, [(38_786, 0)]);
    assert!(r.oracle_cache.is_none());
    assert_eq!(
        r.closing,
        "97816b93ccb3cec9b4d7d800c30e7ee00044ac4c0e272a6de750cd2be484b43a"
    );
}

#[test]
fn roma_abi_one_oracle_reregistration_and_pointer_renewal() {
    let fixture = include_bytes!("fixtures/roma_38808_38988.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "77ed99e1af250aace03ea31ef03fea6044395314099584953730e6dbbea8ba0d"
    );
    let r = replay(
        fixture,
        38_808,
        "97816b93ccb3cec9b4d7d800c30e7ee00044ac4c0e272a6de750cd2be484b43a",
        4527,
    );
    assert_eq!((r.micros, r.signed, r.events), (864, 1930, 3858));
    assert_eq!(r.closed, BigInt::from(5_001_000_039_880_750u64));
    assert_eq!(r.peak, (626_940, 38_953, 36));
    assert_eq!(r.gas_total, 33_321_627);
    assert_eq!((r.finite, r.wide, r.high_fee), (96, 0, 2));
    assert_eq!(
        r.budget_hash,
        "db67328d9e0bee3457e323585e15081466122edfee93a7a253e7fffa50486d71"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.name_changes, [(38_956, true)]);
    assert_eq!(r.expiry_only.len(), 6);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "619dbcca506cbe6e1694b8b4745336d7b84f8364142cdbdb342dc7ac69a5b2a5"
    );
    assert_eq!(
        r.cache_hash,
        "4cc30c273b14810a58e687eefda83eb26e8d1f5274a1cc9a4a6a5f267f06eb51"
    );
    assert_eq!(r.oracle_changes, [(38_932, 0)]);
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "49f2dcacded8ec3eb7fa30327cc9ff9b194f0e3c0bcd1728269a7a08007d3931"
    );
    assert_eq!(
        r.closing,
        "5bdfd1f2c724e50c05f0e927392ff63c9cc59c286065bf3614a59a0bcfc9fa55"
    );
}

#[test]
fn roma_unchanged_name_updates_and_self_payments_across_the_subsidy_change() {
    let fixture = include_bytes!("fixtures/roma_38988_39168.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "b553d496a1b2fd98f3d82bb549a755fe60301a12d53e7fb55a15b4be93581eb7"
    );
    let r = replay(
        fixture,
        38_988,
        "5bdfd1f2c724e50c05f0e927392ff63c9cc59c286065bf3614a59a0bcfc9fa55",
        1139,
    );
    assert_eq!((r.micros, r.signed, r.events), (514, 1398, 2690));
    assert_eq!(r.closed, BigInt::from(10_001_000_027_470_960u64));
    assert_eq!(r.peak, (1_357_140, 39_156, 70));
    assert_eq!(r.gas_total, 25_949_220);
    assert_eq!((r.finite, r.wide, r.high_fee), (1375, 2, 3));
    assert_eq!(
        r.budget_hash,
        "a13ebfce2958c447567916cb5c3f1a8cc3f7ce484e5908a698b7dff7a71f965f"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 942);
    assert_eq!(
        (
            r.payments.isolated_blocks,
            r.payments.isolated_txs,
            r.payments.isolated_fees
        ),
        (177, 796, 15_437_420)
    );
    assert_eq!(r.reward_changes, 34);
    assert_eq!(r.name_changes.len(), 208);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        171
    );
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "96c41b57ea3a9ed7792fa2e9ac6a8a5d52b307efacf6c9e1901c45a2201a72f4"
    );
    assert!(r.expiry_only.is_empty() && r.oracle_changes.is_empty());
    assert_eq!(
        r.cache_hash,
        "ca5118f53c5fc9e733853b074f686efaf57d90c1eb3a220c32a4648e223cf836"
    );
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "49f2dcacded8ec3eb7fa30327cc9ff9b194f0e3c0bcd1728269a7a08007d3931"
    );
    assert_eq!(
        r.closing,
        "31714d105aa510683918d9d8197bf362b6c7fcd2fc6332ab1634aed87d163ede"
    );
}

#[test]
fn roma_name_revocation_and_delayed_subsidy_reduction() {
    let fixture = include_bytes!("fixtures/roma_39168_39348.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "9d2997c6567f4197bdc6a8a34e1a833a7fb666c9b976d000024dfe05aad5fa72"
    );
    let r = replay(
        fixture,
        39_168,
        "31714d105aa510683918d9d8197bf362b6c7fcd2fc6332ab1634aed87d163ede",
        378,
    );
    assert_eq!((r.micros, r.signed, r.events), (1_781, 10_154, 20_274));
    assert_eq!(r.closed, BigInt::from(197_061_890u64));
    assert_eq!(r.peak, (2_523_480, 39_185, 130));
    assert_eq!(r.gas_total, 196_719_140);
    assert_eq!((r.finite, r.wide, r.high_fee), (10_145, 0, 0));
    assert_eq!(
        r.budget_hash,
        "32d491e45b9c7cc0bb0fdf6e81814dd17fac2575e61bf50e50d76c9338e50065"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 10_038);
    assert_eq!(
        (
            r.payments.isolated_blocks,
            r.payments.isolated_txs,
            r.payments.isolated_fees
        ),
        (1_674, 9_269, 179_843_060)
    );
    assert_eq!(r.reward_changes, 146);
    assert_eq!(r.name_changes.len(), 91);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        62
    );
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "00c83c3878488e0bbd6cd6223c28663d172f0a06b3861f7e85667b811a0b538b"
    );
    assert!(r.expiry_only.is_empty() && r.oracle_changes.is_empty());
    assert_eq!(
        r.cache_hash,
        "0005a2d30103c2c0b1521c496373f320440085e0bb7c1282032b1cc0ca9ed775"
    );
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "49f2dcacded8ec3eb7fa30327cc9ff9b194f0e3c0bcd1728269a7a08007d3931"
    );
    assert_eq!(
        r.closing,
        "c362dafa265bb8da27ba577be5ac09faf2cc2c6a33ccb8d1b7c368d6e1269349"
    );
}

fn check_roma_expiring_name(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    height: u64,
) {
    check_roma_name_deadlines(
        trees,
        height,
        "55c675aec5f3c302472169af5fcff94ca6c042559a73f64173287f98845d67b8",
        [39_208, 41_224, 53_203],
        [
            "77e902ced8ac8cd9259a3bc9e4faf04d78df1e42275cfddd5fd1ae90ab4e6a72",
            "f875c522f7ab6ca0a7f2b91023b5082b00a15916ac5cc4bdc41500b0db76997d",
        ],
    );
}

fn check_roma_second_expiry(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    height: u64,
) {
    check_roma_name_deadlines(
        trees,
        height,
        "cf3ee96f796051ab084b76433a39be5c07a74ef26d0528efab89e8c143450b15",
        [40_054, 42_070, 54_054],
        [
            "fd75b41b29da87b1ae6a55ba9a89e979a77cf13f50f6595b645d624b156c7f69",
            "88b0426818350248452959e0f0c49a35457142c706a5959a6ec7c62da0ff663b",
        ],
    );
}

fn check_roma_name_deadlines(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    height: u64,
    key: &str,
    [deadline, protection, stale]: [u64; 3],
    [claimed, protected]: [&str; 2],
) {
    let id = hex::decode(key).unwrap().try_into().unwrap();
    let revoked = height > deadline;
    let on_chain = trees.names.name(id).unwrap();
    if height > protection {
        assert!(on_chain.is_none());
    } else {
        let name = on_chain.as_ref().unwrap();
        let (status, expires, record) = if revoked {
            (b"revoked".as_slice(), protection, protected)
        } else {
            (b"claimed".as_slice(), deadline, claimed)
        };
        assert_eq!(name.status, status);
        assert_eq!(name.expires_by.to_u64(), Ok(expires));
        assert_eq!(
            hex::encode(blake2b_256(&name.serialize().unwrap()).0),
            record
        );
    }
    // Expiry keys depend only on the name hash, deadline and entry type.
    // Check them separately even after the protected record disappears.
    for (expiry, present) in [
        (deadline, !revoked),
        (protection, revoked && height <= protection),
        (stale, height <= stale),
    ] {
        let mut sample = ae_state::names::Names::default();
        let entry = ae_state::names::Name::new(id, AccountPublicKey([0; 32]), expiry.into());
        sample.enter_name(&entry).unwrap();
        let (key, value) = sample.cache().iter().next().unwrap().unwrap();
        assert_eq!(
            trees.names.cache().get(&key).unwrap(),
            present.then_some(value)
        );
    }
}

#[test]
fn roma_spent_commitment_expiry_and_delayed_fees() {
    let fixture = include_bytes!("fixtures/roma_39348_39528.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "78b1f7e70f54d8dda7bdbc61a6c614be9034552e57972e36b98147fba1f46e85"
    );
    let r = replay(
        fixture,
        39_348,
        "c362dafa265bb8da27ba577be5ac09faf2cc2c6a33ccb8d1b7c368d6e1269349",
        5_451,
    );
    assert_eq!((r.micros, r.signed, r.events), (1_149, 2_309, 4_534));
    assert_eq!(r.closed, BigInt::from(5_002_000_047_461_690u64));
    assert_eq!(r.peak, (609_360, 39_439, 35));
    assert_eq!(r.gas_total, 39_723_820);
    assert_eq!((r.finite, r.wide, r.high_fee), (432, 1, 3));
    assert_eq!(
        r.budget_hash,
        "681ed091e4f7a0da53d8961340628a5b8320f9421e3ddcd29c919768ba687ea8"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.name_changes.len(), 191);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        141
    );
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "785823107b713b22081e481b349b704abfc8a0deb303aeac8da4827bafe92e15"
    );
    // All 131 consumed commitments leave the index over 25 keys.
    assert_eq!(r.expiry_only.len(), 25);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "c6378de6a71e3b144726e8fba768ffa16ef33b68ab64e7bf23b45a70e52d69f3"
    );
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        r.cache_hash,
        "056e5e3f143638471c56833bddbd3b9efddf71719f4c01ae2c05a40687664c32"
    );
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "49f2dcacded8ec3eb7fa30327cc9ff9b194f0e3c0bcd1728269a7a08007d3931"
    );
    assert_eq!(
        r.closing,
        "0f55f18d9ee5f7c86890b1c975fba25ed1dfd8d5abb471daea86e0a6a5264a2a"
    );
}

#[test]
fn roma_inherited_claims_and_coalesced_rewards() {
    let fixture = include_bytes!("fixtures/roma_39528_39708.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "b9add11d311363f4ad6fa3ee9dafae2088f3aa6a80c275e425c1cfc0fea3fdcb"
    );
    let r = replay(
        fixture,
        39_528,
        "0f55f18d9ee5f7c86890b1c975fba25ed1dfd8d5abb471daea86e0a6a5264a2a",
        660,
    );
    assert_eq!((r.micros, r.signed, r.events), (64, 65, 125));
    assert_eq!(r.closed, BigInt::from(10_000_000_001_182_660u64));
    assert_eq!(r.peak, (34_500, 39_530, 2));
    assert_eq!(r.gas_total, 1_094_220);
    assert_eq!((r.finite, r.wide, r.high_fee), (38, 7, 2));
    assert_eq!(
        r.budget_hash,
        "d22a4468a8a7f437ee40c6bdfb1cda5445ace646a554c62b4d45faa8380bb229"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 1);
    assert_eq!(
        (
            r.payments.isolated_blocks,
            r.payments.isolated_txs,
            r.payments.isolated_fees
        ),
        (1, 1, 17_940)
    );
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.name_changes.len(), 23);
    assert_eq!(
        r.name_changes
            .iter()
            .filter(|(_, changed)| *changed)
            .count(),
        16
    );
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "8e3d3097f6f6069b0e4cbee9c3920074873299abea1b6b44e26c082d90af71ff"
    );
    assert!(r.expiry_only.is_empty() && r.oracle_changes.is_empty());
    assert_eq!(
        r.cache_hash,
        "c3d7f8c291d3b8aae50beae1ec7a794dfc39e09fc5af52f9a9ba5851b42a91fa"
    );
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "49f2dcacded8ec3eb7fa30327cc9ff9b194f0e3c0bcd1728269a7a08007d3931"
    );
    assert_eq!(
        r.closing,
        "a2b239cc55ad6e85ae52f6c5b04d3b30cfec7d862714229545c9d847a9c8f022"
    );
}

#[test]
fn roma_oracle_expiry_and_scheduled_subsidy_reduction() {
    let fixture = include_bytes!("fixtures/roma_39708_39888.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "5144c589f23a8147b431b789662a91dacd37dbf88e35b665256372ada4be3e0f"
    );
    let r = replay(
        fixture,
        39_708,
        "a2b239cc55ad6e85ae52f6c5b04d3b30cfec7d862714229545c9d847a9c8f022",
        555,
    );
    assert_eq!((r.micros, r.signed, r.events), (37, 37, 73));
    assert_eq!(r.closed, BigInt::from(10_001_000_000_763_749u64));
    assert_eq!(r.peak, (17_760, 39_733, 1));
    assert_eq!(r.gas_total, 621_700);
    assert_eq!((r.finite, r.wide, r.high_fee), (15, 5, 3));
    assert_eq!(
        r.budget_hash,
        "7bc02ec53edafb69c9583840599c0fc92bb11f4dc0dd670d7b72b4e7b586d746"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 144);
    assert_eq!(
        r.name_changes,
        [(39_728, true), (39_733, true), (39_733, false)]
    );
    assert_eq!(r.expiry_only.len(), 15);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "03a6ae3515d8e68e1998f4ed7b53315b47c0a97ef93a83b556169bb161b1176b"
    );
    assert_eq!(r.oracle_changes, [(39_733, 0)]);
    assert!(r.oracle_cache.is_none());
    assert_eq!(
        r.cache_hash,
        "5c58de23c4dcc8231a2399f5dcc2404aa68522c4e72f10188df19263bb6d44d3"
    );
    assert_eq!(
        r.closing,
        "20a79c3261d7678779c0fa97576975b4aed7bad2bd35d7a32e687c5c5dec5ff8"
    );
}

#[test]
fn roma_name_revocation_and_delayed_subsidy_change() {
    let fixture = include_bytes!("fixtures/roma_39888_40068.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "21877d4ea3fa7eedd74b7bf1dd07cfb2d591b8ce281051ebe30462babb86d482"
    );
    let r = replay(
        fixture,
        39_888,
        "20a79c3261d7678779c0fa97576975b4aed7bad2bd35d7a32e687c5c5dec5ff8",
        4_724,
    );
    assert_eq!((r.micros, r.signed, r.events), (979, 2_161, 4_321));
    assert_eq!(r.closed, BigInt::from(5_001_000_044_448_870u64));
    assert_eq!(r.peak, (571_060, 39_914, 33));
    assert_eq!(r.gas_total, 37_234_040);
    assert_eq!((r.finite, r.wide, r.high_fee), (223, 6, 2));
    assert_eq!(
        r.budget_hash,
        "3fee3a9829655d1801958265841091415fbfbb80cf0a5bf15510eb18fa9659a4"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 36);
    assert_eq!(
        r.name_changes,
        [
            (40_002, true),
            (40_003, true),
            (40_003, false),
            (40_055, true)
        ]
    );
    assert_eq!(r.expiry_only.len(), 1);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "a3211849b032bee0cd795ef68af5ff591a743c501fa43a7e1164c29c0c6b6def"
    );
    assert!(r.oracle_changes.is_empty());
    assert!(r.oracle_cache.is_none());
    assert_eq!(
        r.cache_hash,
        "346941010ab21f93bee08bc23fb72653bc016c080f5f662f326464d97edda9cb"
    );
    assert_eq!(
        r.closing,
        "02ab593c496908e942c1299c5c5ae9669fd54db6f879e8953723630643f05816"
    );
}

#[test]
fn roma_oracle_registration_and_ordered_name_pointers() {
    let fixture = include_bytes!("fixtures/roma_40068_40248.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "5da3ef2b6f37fd528d5c2c625083050558cbde3312278e9e1ea21b876da80f66"
    );
    let r = replay(
        fixture,
        40_068,
        "02ab593c496908e942c1299c5c5ae9669fd54db6f879e8953723630643f05816",
        255,
    );
    assert_eq!((r.micros, r.signed, r.events), (44, 47, 92));
    assert_eq!(r.closed, BigInt::from(20_000_000_002_626_573u64));
    assert_eq!(r.peak, (50_400, 40_142, 3));
    assert_eq!(r.gas_total, 797_969);
    assert_eq!((r.finite, r.wide, r.high_fee), (32, 14, 4));
    assert_eq!(
        r.budget_hash,
        "60f176e98cfcedea8f9ecac81de4f8c90c5160f5537dbdb5edf3bdfb02ca2a10"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.name_changes, [(40_190, true), (40_196, true)]);
    assert!(r.expiry_only.is_empty());
    assert_eq!(r.oracle_changes, [(40_102, 0)]);
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
    );
    assert_eq!(
        r.cache_hash,
        "746c33eabb9fa47394f4c895e5d534267993f1a0d00de1bd317ec06bae2bb853"
    );
    assert_eq!(
        r.closing,
        "e175d00b11fdcf3e570d66a973ee832421955f0cdb6d6d6d6b1d016f5088e3ea"
    );
}
#[test]
fn roma_repeated_pointer_updates_and_spent_commitment_expiry() {
    let fixture = include_bytes!("fixtures/roma_40248_40428.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "0be0e3a4bb210407a5cdb44d3f8d8b4e9ed9ea00b3ec8d7d80292eda76ca1fb7"
    );
    let r = replay(
        fixture,
        40_248,
        "e175d00b11fdcf3e570d66a973ee832421955f0cdb6d6d6d6b1d016f5088e3ea",
        3_871,
    );
    assert_eq!((r.micros, r.signed, r.events), (638, 1_660, 3_313));
    assert_eq!(r.closed, BigInt::from(34_082_410u64));
    assert_eq!(r.peak, (1_899_640, 40_408, 113));
    assert_eq!(r.gas_total, 28_624_040);
    assert_eq!((r.finite, r.wide, r.high_fee), (149, 0, 0));
    assert_eq!(
        r.budget_hash,
        "fc2ce456b8414ffd2a6c0ee264e021a962fa7963623798f293d05175e09b7112"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 75);
    assert_eq!(
        r.name_changes,
        [
            (40_370, true),
            (40_408, true),
            (40_412, true),
            (40_412, false)
        ]
    );
    assert_eq!(
        r.expiry_only,
        [(
            40_303,
            "5134e9cc8fe47abf92bc03d95caba65296750f3bd9e2b4e5119bdb1b50829e32".to_string()
        )]
    );
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
    );
    assert_eq!(
        r.cache_hash,
        "be86c0e82845f656e06f39f830f8ac8a054bc0c91f9ccfbc0a57807e04790289"
    );
    assert_eq!(
        r.closing,
        "1ed53af2d52d5602175c3979cd73ed2bf72deff7dc6ff54db17b32cde1e18902"
    );
}

#[test]
fn roma_claim_batches_and_delayed_subsidy_change() {
    let fixture = include_bytes!("fixtures/roma_40428_40608.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "4e29d5fe33067d74526f6f2d186d210d92737396dd11ddfef3f7e0c51b4035d7"
    );
    let r = replay(
        fixture,
        40_428,
        "1ed53af2d52d5602175c3979cd73ed2bf72deff7dc6ff54db17b32cde1e18902",
        1_734,
    );
    assert_eq!((r.micros, r.signed, r.events), (373, 719, 1_399));
    assert_eq!(r.closed, BigInt::from(1_010_000_000_014_801_550u64));
    assert_eq!(r.peak, (424_160, 40_467, 24));
    assert_eq!(r.gas_total, 12_562_280);
    assert_eq!((r.finite, r.wide, r.high_fee), (311, 3, 3));
    assert_eq!(
        r.budget_hash,
        "a5bc615f1c98a7d5cc4f60e592fe5c3a032dac74ba5f68a9cc1d8f28e5556c05"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 55);
    assert_eq!(
        (
            r.payments.isolated_blocks,
            r.payments.isolated_txs,
            r.payments.isolated_fees
        ),
        (32, 55, 1_066_600)
    );
    assert_eq!(r.reward_changes, 105);
    assert_eq!(r.name_changes.len(), 94);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "9a096b7c740ed01b00580e5df5130da87c4dbb4259d753776db495c9bf3f368e"
    );
    assert!(r.expiry_only.is_empty() && r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
    );
    assert_eq!(
        r.cache_hash,
        "8db1d51689244df0cde85b9c62d19896de894309fd1f5f1308bfe0b55f0c70a6"
    );
    assert_eq!(
        r.closing,
        "1d970db54716d55042345e0689382ece0fed2e1667f182bbad86691942b0a537"
    );
}

#[test]
fn roma_delayed_subsidy_and_shared_beneficiary_fees() {
    let fixture = include_bytes!("fixtures/roma_41688_41868.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "f542e63bc81f9fbff94729e8d0615c682c40ff227774212a135ede9a80c28af6"
    );
    let r = replay(
        fixture,
        41_688,
        "1b6042d60ac2d1e067b8daf91dfd310a2cb211ca2c8ab7c9406f0c48008e12e8",
        5_796,
    );
    assert_eq!((r.micros, r.signed, r.events), (695, 2_029, 3_656));
    assert_eq!(r.closed, BigInt::from(5_001_000_045_933_260u64));
    assert_eq!(r.peak, (2_193_800, 41_842, 126));
    assert_eq!(r.gas_total, 35_394_760);
    assert_eq!((r.finite, r.wide, r.high_fee), (480, 0, 2));
    assert_eq!(
        r.budget_hash,
        "4628d72124030b4ec75eb54f7b91914f0f30bab377821691c4ee737d491fb1d1"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 61);
    assert_eq!(r.name_changes.len(), 146);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "021bce26fde07aa13d4846ade83f96f30ab9b032cf89c36108889f1f806d1aab"
    );
    assert_eq!(r.expiry_only.len(), 0);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"
    );
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
    );
    assert_eq!(
        r.cache_hash,
        "3af4e95e64fcadb497c0825b1b79dfb510898379010c3f32ca0c201b744be148"
    );
    assert_eq!(
        r.closing,
        "95d9d81d8f540656c4b676f61fabf896d776629207a67a6bd671b10340ae3104"
    );
}

#[test]
fn roma_shared_large_fee_and_mixed_preclaim_deadlines() {
    let fixture = include_bytes!("fixtures/roma_41508_41688.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "9d160479564219fd89111297d67679bd50f677f727582c86f819e977d8486b1e"
    );
    let r = replay(
        fixture,
        41_508,
        "c6d9d73fa421f5cd71050f961dd70db596fea5be478e85f1fd6c357ae8a5641d",
        229,
    );
    assert_eq!((r.micros, r.signed, r.events), (28, 29, 58));
    assert_eq!(r.closed, BigInt::from(5_000_063_504_460_790u64));
    assert_eq!(r.peak, (34_760, 41_522, 2));
    assert_eq!(r.gas_total, 491_540);
    assert_eq!((r.finite, r.wide, r.high_fee), (9, 0, 3));
    assert_eq!(
        r.budget_hash,
        "df90e0d16e1c6c3e87b528b2bae4131a09ee371edd63d36bf72aa2b9cff642ad"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 1);
    assert_eq!(r.payments.isolated_blocks, 1);
    assert_eq!(r.payments.isolated_txs, 1);
    assert_eq!(r.payments.isolated_fees, 16_760);
    assert_eq!(r.reward_changes, 119);
    assert_eq!(r.name_changes.len(), 2);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "69bd8f6de057dfc66345ecf6e1f0edbc442d99ceddf298144ad934afa236548b"
    );
    assert_eq!(r.expiry_only.len(), 1);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "71f906b310d137c68a60d95b110ed735306b3f2b567eb173360106d5f97bf40c"
    );
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
    );
    assert_eq!(
        r.cache_hash,
        "8e1687502a004755cb75117ffd9e57d7dcc3076df9122d937687e027b5e4e209"
    );
    assert_eq!(
        r.closing,
        "1b6042d60ac2d1e067b8daf91dfd310a2cb211ca2c8ab7c9406f0c48008e12e8"
    );
}

#[test]
fn roma_preclaim_deadlines_and_delayed_name_fees() {
    let fixture = include_bytes!("fixtures/roma_41328_41508.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "1eb4bd099cb8beb2ff0a2ed2422a28e10f0bd265b50578b5932a48ced415fbc3"
    );
    let r = replay(
        fixture,
        41_328,
        "a90bbe529325907b4f057bb0ee4f78c01df1b6593c843a030161d830ca88d805",
        4_692,
    );
    assert_eq!((r.micros, r.signed, r.events), (967, 2_098, 4_194));
    assert_eq!(r.closed, BigInt::from(10_002_000_043_260_720u64));
    assert_eq!(r.peak, (470_140, 41_355, 27));
    assert_eq!(r.gas_total, 36_165_760);
    assert_eq!((r.finite, r.wide, r.high_fee), (182, 1, 4));
    assert_eq!(
        r.budget_hash,
        "c734d00de6aabd862f9a4e29965a44a6fe4e696414b9d75d850685653b12b3dc"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.name_changes.len(), 5);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "78b915c8119a5e08641667aa11d58792b572ba4fd1bd22b6e72289a691743a19"
    );
    assert!(r.expiry_only.is_empty());
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"
    );
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
    );
    assert_eq!(
        r.cache_hash,
        "bb2c2ba9bc9df45016f9c04b162b9bacff4c4147d9fa6a40bfef787ad989db32"
    );
    assert_eq!(
        r.closing,
        "c6d9d73fa421f5cd71050f961dd70db596fea5be478e85f1fd6c357ae8a5641d"
    );
}

#[test]
fn roma_protected_name_expiry_and_same_beneficiary_rewards() {
    let fixture = include_bytes!("fixtures/roma_41148_41328.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "c20d0243fc892a46b03526f019041a0f1362d2c9c269e44823063648060f9e57"
    );
    let r = replay(
        fixture,
        41_148,
        "8521ca446e6acdab509452a09e3aa92040d9edb9e9392acc023ebdd42c76b3d4",
        144,
    );
    assert_eq!((r.micros, r.signed, r.events), (14, 14, 24));
    assert_eq!(r.closed, BigInt::from(324_950u64));
    assert_eq!(r.peak, (17_760, 41_320, 1));
    assert_eq!(r.gas_total, 234_660);
    assert_eq!((r.finite, r.wide, r.high_fee), (8, 0, 0));
    assert_eq!(
        r.budget_hash,
        "e19f379b1a888884fc754d81accfd804ff5b8f4f798b366e7bf866694c05da3f"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.name_changes.len(), 7);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "afd2cb305cd3fd824067957804163b8680fbc0ffe643a8932b3a67df00fd93ce"
    );
    assert_eq!(r.expiry_only.len(), 1);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "60c46789a06b2661385058ab9915c461be199a6fc41e02bc2c1426464c9e484b"
    );
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
    );
    assert_eq!(
        r.cache_hash,
        "77f6102fe232b438e42e4daa58099e50de7f6b877b6b0e4e8b1841f8692796c1"
    );
    assert_eq!(
        r.closing,
        "a90bbe529325907b4f057bb0ee4f78c01df1b6593c843a030161d830ca88d805"
    );
}

#[test]
fn roma_delayed_subsidy_reduction_and_large_fee_payouts() {
    let fixture = include_bytes!("fixtures/roma_40968_41148.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "e55b2dd5202348ab5d3a8ea2160f64a1ab181ab66b8ad2b1688b54b5c3d131a9"
    );
    let r = replay(
        fixture,
        40_968,
        "29c51a84bacb8a838cfb1fe277035a0cf1a0fbdd22ee3865b88cf9f86716935d",
        297,
    );
    assert_eq!((r.micros, r.signed, r.events), (32, 33, 67));
    assert_eq!(r.closed, BigInt::from(1_000_002_284_029u64));
    assert_eq!(r.peak, (1_712_060, 41_096, 1));
    assert_eq!(r.gas_total, 2_249_400);
    assert_eq!((r.finite, r.wide, r.high_fee), (15, 1, 1));
    assert_eq!(
        r.budget_hash,
        "2b3241843608455fa2477d972d71f36985fda90968361b1abe16abba8884d5a5"
    );
    assert_eq!(r.creations, [(41_096, 10)]);
    assert_eq!(
        r.receipts,
        [(
            41_096,
            10,
            629,
            "63341836cb4b6eaf673e72f2106f6fb3b3eb6dd9bffb9f6953b7f86ada9dd904".to_string()
        )]
    );
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 173);
    assert_eq!(r.name_changes.len(), 0);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"
    );
    assert_eq!(r.expiry_only.len(), 4);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "9a6302b2a759cf20275023934d632917ebf9418f931b5b9fcb9ea17ae0393920"
    );
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
    );
    assert_eq!(
        r.cache_hash,
        "32e3f533814be5afee0d8eec0287a1b84d449b1a48a4fdcd7c5a3ba52cce9bdf"
    );
    assert_eq!(
        r.closing,
        "8521ca446e6acdab509452a09e3aa92040d9edb9e9392acc023ebdd42c76b3d4"
    );
}

#[test]
fn roma_contract_fee_maturity_and_subsidy_schedule() {
    let fixture = include_bytes!("fixtures/roma_40788_40968.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "c551725419a25303ec6b189074ac0d76d936c47a557f0c40975f58e715dc6d56"
    );
    let r = replay(
        fixture,
        40_788,
        "4c1a2c2cefaa47ec112c3b799fe8ea94b86b544c73ff0b954e59bd93bb5086d3",
        4850,
    );
    assert_eq!((r.micros, r.signed, r.events), (888, 2_136, 4_271));
    assert_eq!(r.closed, BigInt::from(5_004_000_043_920_370u64));
    assert_eq!(r.peak, (2_350_480, 40_878, 135));
    assert_eq!(r.gas_total, 36_812_100);
    assert_eq!((r.finite, r.wide, r.high_fee), (235, 1, 5));
    assert_eq!(
        r.budget_hash,
        "70d7194ef0b86c01f1575813647c79504d13975bf93f343b1d57b9171f7a4836"
    );
    assert!(r.creations.is_empty() && r.receipts.is_empty());
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 7);
    assert_eq!(r.name_changes.len(), 3);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "20e7afc9115844aa1b7ab9052900f69cf9c3780bc1fead20875bea289725e1b2"
    );
    assert_eq!(r.expiry_only.len(), 12);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "532f71020439d56814b2f76d43193639172a8d171b6486b95f6aedf0e535e003"
    );
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
    );
    assert_eq!(
        r.cache_hash,
        "91e6150fb060ffd7c96ef96ff33d36d50de1990ed0fd336c1dd464d38574082e"
    );
    assert_eq!(
        r.closing,
        "29c51a84bacb8a838cfb1fe277035a0cf1a0fbdd22ee3865b88cf9f86716935d"
    );
}

#[test]
fn roma_contract_creation_and_spent_commitment_expiry() {
    let fixture = include_bytes!("fixtures/roma_40608_40788.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "66195759c7dc0a880d5a72809707865d230ccf6659bea665c58488164ba256d6"
    );
    let r = replay(
        fixture,
        40_608,
        "1d970db54716d55042345e0689382ece0fed2e1667f182bbad86691942b0a537",
        474,
    );
    assert_eq!((r.micros, r.signed, r.events), (102, 111, 193));
    assert_eq!(r.closed, BigInt::from(13_509_973u64));
    assert_eq!(r.peak, (1_677_280, 40_681, 1));
    assert_eq!(r.gas_total, 3_532_380);
    assert_eq!((r.finite, r.wide, r.high_fee), (101, 1, 1));
    assert_eq!(
        r.budget_hash,
        "cc404caa7cd1ba739ab321ad28b5f1c0e2606b1f66720638edb2562a7ecc6bb8"
    );
    assert_eq!(r.creations, [(40_681, 20)]);
    assert_eq!(
        r.receipts,
        [(
            40_681,
            20,
            193,
            "b06797efa714f776f1dc9707110d7b855dffc2977f3209c8bd16a5a172204337".to_string()
        )]
    );
    assert_eq!(r.payments.count, 0);
    assert_eq!(r.reward_changes, 0);
    assert_eq!(r.name_changes.len(), 79);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.name_changes).unwrap()).0),
        "7dbf07fd3256e50e9f6d209cd5a15e54939350567ca58f24513536766ef7b10d"
    );
    assert_eq!(r.expiry_only.len(), 3);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&serde_json::to_vec(&r.expiry_only).unwrap()).0),
        "dee2b8cd8dba6111870adfeb2e7d81899f0be71f2e26493959d3fb52cfa69d74"
    );
    assert!(r.oracle_changes.is_empty());
    assert_eq!(
        hex::encode(r.oracle_cache.unwrap().0),
        "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
    );
    assert_eq!(
        r.cache_hash,
        "24a18ae62b8262e341cd4a14f9fb8d6704292b5870f51ec0e99c2df67bb1ef9f"
    );
    assert_eq!(
        r.closing,
        "4c1a2c2cefaa47ec112c3b799fe8ea94b86b544c73ff0b954e59bd93bb5086d3"
    );
}

fn check_roma_fourth_expiry(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    height: u64,
) {
    check_roma_name_deadlines(
        trees,
        height,
        "add2353222a8a55dbbf70ecf49f6c522c77e5813d8a351ad48f8b1e8421acdbd",
        [40_537, 42_553, 54_536],
        [
            "101515b7d5fef8ab97c799c28b908205e805c5c2d035b77ff1076ea5b99cdb9c",
            "08b5fb201a24f1cd32476ce4f5ca96090927105b2498d14e6d7ce20e97df0339",
        ],
    );
}

fn check_roma_third_expiry(trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>, height: u64) {
    check_roma_name_deadlines(
        trees,
        height,
        "ceeac057312004b4407f025cdc796d0b61c35e29371bf9a57431a41e5b62b83e",
        [40_195, 42_211, 54_189],
        [
            "e5d683db891ce31eaf530fb1a65fbfcbeef0e45de02b5f034a36f21159924c35",
            "e99aa758bf8c8ad4e77f79bb3d77b2739752351e5fec060883fe685bdc8f1c76",
        ],
    );
}

fn append_roma_event(out: &mut Vec<u8>, event: &transactions::batch::Event) {
    use ae_execution::Event;
    if let transactions::Event::Channel {
        channel,
        transaction_hash,
        transaction_type,
    } = &event.value
    {
        assert_eq!(*transaction_hash, event.transaction_hash);
        assert_eq!(*transaction_type, event.transaction_type);
        out.extend_from_slice(transaction_type.native_name().as_bytes());
        out.push(5);
        out.extend_from_slice(&transaction_hash.0);
        out.extend_from_slice(channel);
        out.extend_from_slice(&[0; 33]); // No recipient or amount accompanies the channel notification.
        return;
    }
    let (tag, from, to, amount) = match &event.value {
        transactions::Event::Contract(ae_execution::contracts::Event::Delta {
            account,
            amount,
            debit,
            info,
        }) => {
            let tag = match (*info, *debit) {
                ("Contract.amount", true) => 6,
                ("Contract.amount", false) => 7,
                ("Chain.refund", false) => 8,
                _ => panic!("unexpected contract change {info}"),
            };
            (tag, account.0, [0; 32], amount)
        }
        transactions::Event::Primitive(value) => match value {
            Event::FeeDebit { account, amount } => (0, account.0, [0; 32], amount),
            Event::Spend { from, to, amount } => (1, from.0, to.0, amount),
            Event::NameDebit { account, amount } => (2, account.0, [0; 32], amount),
            Event::NameFeeLocked { amount } => (3, [0; 32], [0; 32], amount),
            Event::OracleQueryFee { account, amount } => (4, account.0, [0; 32], amount),
            _ => panic!("unexpected event {value:?}"),
        },
        _ => panic!("unexpected event {:?}", event.value),
    };
    out.extend_from_slice(event.transaction_type.native_name().as_bytes());
    out.push(tag);
    out.extend_from_slice(&event.transaction_hash.0);
    out.extend_from_slice(&from);
    out.extend_from_slice(&to);
    out.push(u8::try_from(amount.as_bytes().len()).unwrap());
    out.extend_from_slice(amount.as_bytes());
}

fn append_roots(out: &mut Vec<u8>, trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>) {
    let roots = trees.roots();
    for root in [
        roots.accounts,
        roots.calls,
        roots.channels,
        roots.contracts,
        roots.names,
        roots.oracles,
        trees.names.cache_root_hash(),
        trees.oracles.cache_root_hash(),
    ] {
        out.extend_from_slice(&root.unwrap_or(Hash256::ZERO).0);
    }
}

fn check_roma_name_protection(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    height: u64,
) {
    let id = ae_state::names::hashing::name_hash(b"philipp.test").0;
    if height > 38_232 {
        assert!(trees.names.name(id).unwrap().is_none());
        // Expiry keys use the deadline and name hash, independently of the owner.
        // Only the superseded deadline survives deletion of the protected record.
        for (deadline, retained) in [(38_232u64, false), (50_194, true)] {
            let mut sample = ae_state::names::Names::default();
            sample
                .enter_name(&ae_state::names::Name::new(
                    id,
                    AccountPublicKey([0; 32]),
                    deadline.into(),
                ))
                .unwrap();
            let (key, value) = sample.cache().iter().next().unwrap().unwrap();
            assert_eq!(
                trees.names.cache().get(&key).unwrap(),
                retained.then_some(value)
            );
        }
        return;
    }
    let current = trees.names.name(id).unwrap().unwrap();
    let protected = height >= 36_217;
    let expected = if protected {
        "556eb20c90d7e1285265e4ca4ae7dc1e717a672d832b2250c18cca863ffb9254"
    } else {
        "5291634220cb1c624a572c4994d87e56fa487196f9ba0b3dc1257ac8b0d34a61"
    };
    assert_eq!(
        hex::encode(blake2b_256(&current.serialize().unwrap()).0),
        expected
    );
    assert_eq!(current.pointers.len(), 1);
    assert_eq!(current.client_ttl.to_u64(), Ok(36_000));

    // A prior TTL left a second entry. Rebuild only this name and its two deadlines.
    let mut sample = ae_state::names::Names::new(MemoryStore::default(), MemoryStore::default());
    let mut record = current.clone();
    record.status = b"claimed".to_vec();
    record.expires_by = 50_194u64.into();
    sample.enter_name(&record).unwrap();
    record.expires_by = 36_216u64.into();
    sample.enter_name(&record).unwrap();
    let prune = |names: &mut ae_state::names::Names, h| {
        assert!(
            names
                .prune(h, ae_protocol::Protocol::Roma)
                .unwrap()
                .is_empty()
        )
    };
    prune(&mut sample, height.min(36_217));
    assert_eq!(sample.name(id).unwrap(), Some(current));
    assert_eq!(sample.cache().iter().count(), 2);
    for kv in sample.cache().iter() {
        let (key, value) = kv.unwrap();
        assert_eq!(trees.names.cache().get(&key).unwrap(), Some(value));
    }
    if height == 36_217 {
        assert_eq!(
            hex::encode(trees.names.cache_root_hash().unwrap().0),
            "dab53dddfadaa2b8e2c58a151aa4a96a859c9b92b95d0a788a6aee73c240b337"
        );
        // Advance the isolated copy through deletion and the later stale deadline.
        for (h, exists, count) in [
            (38_232, true, 2),
            (38_233, false, 1),
            (50_194, false, 1),
            (50_195, false, 0),
        ] {
            prune(&mut sample, h);
            assert_eq!(sample.name(id).unwrap().is_some(), exists);
            assert_eq!(sample.cache().iter().count(), count);
        }
    }
}

fn check_roma_channel(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    initiator: AccountPublicKey,
    responder: AccountPublicKey,
    nonce: u64,
) -> ae_state::channels::Channel {
    use ae_state::channels::{Nonce, channel_id};
    let id = channel_id(initiator, Nonce::Number(&nonce.into()), responder);
    if nonce == 40 {
        assert_eq!(
            hex::encode(id.0),
            "cfb785b0861e932ed641721c243cae5da63fa54dcc9a8c7978cccebf6f37be48"
        );
    }
    let channel = trees.channels.lookup(id.0).unwrap().unwrap();
    assert_eq!(
        (channel.initiator, channel.responder),
        (initiator, responder)
    );
    let (first, second, period, state) = match nonce {
        40..=73 => (
            700u64,
            400u64,
            10u64,
            "13393bcd22237d2d885eeeae0c6d1a3c3abafa494d180d773b68fd624deee44c",
        ),
        74..=112 => {
            // The larger deposits use a one-block lock at nonce 75 and again from 101.
            let lock = u64::from(matches!(nonce, 75 | 101..=112));
            (
                70_000,
                40_000,
                lock,
                "bd732e4df5305f3a9e54b2ddada028c8fcbaac4a398383c959a6a2325e43f036",
            )
        }
        _ => panic!("unexpected channel nonce {nonce}"),
    };
    assert_eq!(channel.channel_amount.to_u64(), Ok(first + second));
    assert_eq!(channel.initiator_amount.to_u64(), Ok(first));
    assert_eq!(channel.responder_amount.to_u64(), Ok(second));
    assert_eq!(
        channel.channel_reserve.to_u64(),
        Ok(if nonce == 69 { 200 } else { 2 })
    );
    assert_eq!(channel.lock_period.to_u64(), Ok(period));
    assert_eq!(channel.round.to_u64(), Ok(1));
    assert_eq!(channel.locked_until.to_u64(), Ok(0));
    assert_eq!(hex::encode(&channel.state_hash), state);
    channel
}

fn check_roma_name_revoke(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    operator: AccountPublicKey,
    height: u64,
) {
    let commitment =
        hex::decode("571eec7b38d8633ccb35279245647b14151fcdbd42c4248741981d0ca7dc653f")
            .unwrap()
            .try_into()
            .unwrap();
    let key = hex::decode("09055c3f6d5532405569ef8c95e096a8e4073adadaa658496db6b76ee1dd584e")
        .unwrap()
        .try_into()
        .unwrap();
    let reservation = trees.names.commitment(commitment).unwrap();
    let name = trees.names.name(key).unwrap();
    if height == 34_922 {
        let entry = reservation.unwrap();
        assert_eq!(entry.owner.value, operator.0);
        assert_eq!(entry.created.to_u64(), Ok(height));
        assert_eq!(entry.expires_by.to_u64(), Ok(height + 300));
        assert!(name.is_none());
        return;
    }
    assert!(reservation.is_none());
    let name = name.unwrap();
    assert_eq!(name.owner.value, operator.0);
    let nonce = trees
        .accounts
        .lookup(operator)
        .unwrap()
        .unwrap()
        .nonce()
        .to_u64()
        .unwrap();
    // Claim and update share one expiry entry. Revocation keeps the pointer
    // and client TTL, adding a separate deadline for the protection period.
    let revoked = nonce == 18_457;
    assert!((18_455..=18_457).contains(&nonce));
    assert_eq!(
        name.expires_by.to_u64(),
        Ok(if revoked { 36_939 } else { 84_923 })
    );
    assert_eq!(name.status, if revoked { b"revoked" } else { b"claimed" });
    if nonce == 18_455 {
        assert!(name.pointers.is_empty());
        assert_eq!(name.client_ttl.to_u64(), Ok(0));
    } else {
        assert_eq!(name.client_ttl.to_u64(), Ok(1));
        assert_eq!(name.pointers.len(), 1);
        assert_eq!(name.pointers[0].key, b"account_pubkey");
        assert_eq!(
            name.pointers[0].value,
            ae_state::names::PointerValue::Id(name.owner)
        );
    }
}

fn check_reissued_commitment(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    owner: AccountPublicKey,
    created: Option<u64>,
) {
    let hash = hex::decode("6c9cf140c7f01e9bb031b313a7a0c785697ba3a6b68cdc2825340114a2c71eaf")
        .unwrap()
        .try_into()
        .unwrap();
    let expected =
        created.map(|at| ae_state::names::Commitment::new(hash, owner, 300u64.into(), at.into()));
    assert_eq!(trees.names.commitment(hash).unwrap(), expected);
}

fn registered_oracle(
    trees: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    height: u64,
) -> ae_state::oracles::Oracle {
    let (operator, expires) = match height {
        34_917 => (
            "513e54c1341dd4b7d019e4c5a28f6a0e6ddc3fee579b181acfc8abe847e69c17",
            35_040,
        ),
        34_779 => (
            "513e54c1341dd4b7d019e4c5a28f6a0e6ddc3fee579b181acfc8abe847e69c17",
            34_902,
        ),
        34_796 => (
            "6b15fdcd7c1ba7549e43bb95af62da98564bffcbcc05d7676b2a32f59fd054bf",
            34_919,
        ),
        _ => unreachable!(),
    };
    let key = hex::decode(operator).unwrap().try_into().unwrap();
    let oracle = trees.oracles.oracle(key).unwrap().unwrap();
    assert_eq!(oracle.public_key, key);
    assert_eq!(oracle.expires_by.to_u64(), Ok(expires));
    assert_eq!(oracle.query_fee.to_u64(), Ok(20_000));
    assert_eq!(oracle.query_format, b"string()");
    assert_eq!(oracle.response_format, b"string()");
    assert_eq!(oracle.abi_version.to_u64(), Ok(0));
    oracle
}

fn oracle_imports(sample: &Trees) -> (Trees, Trees) {
    use ae_state::transport::{Config, Error, ExpiryKeys, Limits};
    let wire = sample.serialize_to_binary(Limits::default()).unwrap();
    // These samples contain only accounts and the oracle registry.
    let entries = |tree: &ae_trie::Trie<MemoryStore>| {
        tree.iter().fold(0, |count, entry| {
            entry.unwrap();
            count + 1usize
        })
    };
    let registry = entries(sample.oracles.tree());
    let leaves = entries(sample.accounts.tree()) + registry;
    let limits = |max_entries| Limits {
        max_entries,
        ..Limits::default()
    };
    let rebuild = |max_entries| {
        Trees::deserialize_from_binary(
            &wire,
            MemoryStore::default(),
            MemoryStore::default(),
            Config {
                limits: limits(max_entries),
                ..Config::default()
            },
        )
    };
    // Each registry leaf is decoded, visited again, and indexed.
    let budget = leaves + 2 * registry;
    assert_eq!(rebuild(budget - 1).unwrap_err(), Error::ResourceLimit);
    let derived: Trees = rebuild(budget).unwrap();
    assert_eq!(entries(derived.oracles.cache()), registry);
    assert_eq!(derived.roots(), sample.roots());
    let keys: Vec<Vec<u8>> = sample
        .oracles
        .cache()
        .iter()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            assert_eq!(value, ae_trie::Value::Bytes(vec![0]));
            assert_eq!(key.as_slice().len() % 2, 0);
            key.as_slice()
                .chunks_exact(2)
                .map(|n| n[0] * 16 + n[1])
                .collect()
        })
        .collect();
    let restore = |max_entries| {
        Trees::deserialize_with_expiry_indexes(
            &wire,
            &sample.roots(),
            ExpiryKeys {
                root: None,
                keys: &[],
            },
            ExpiryKeys {
                root: sample.oracles.cache_root_hash(),
                keys: &keys,
            },
            limits(max_entries),
        )
    };
    let budget = leaves + keys.len();
    assert_eq!(restore(budget - 1).unwrap_err(), Error::ResourceLimit);
    let restored = restore(budget).unwrap();
    assert_eq!(restored.roots(), sample.roots());
    assert_eq!(
        restored.oracles.cache_root_hash(),
        sample.oracles.cache_root_hash()
    );

    (derived, restored)
}

// Probe the closing registry in isolation with no subsequent transactions.
fn check_registration_expiry(
    live: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    owner: AccountPublicKey,
) {
    use ae_execution::oracles::prune;
    let mut sample: Trees =
        Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    // Reconstruct both expiry entries for the original extended registration.
    let current = live.oracles.oracle(owner.0).unwrap().unwrap();
    let mut original = current.clone();
    original.expires_by = 35_421u64.into();
    sample.oracles.insert_oracle(&original).unwrap();
    sample.oracles.enter_oracle(&current).unwrap();
    for height in [34_779, 34_796] {
        let registration = registered_oracle(live, height);
        sample.oracles.insert_oracle(&registration).unwrap();
    }
    assert_eq!(sample.oracles.root_hash(), live.oracles.root_hash());
    assert_eq!(
        sample.oracles.cache_root_hash(),
        live.oracles.cache_root_hash()
    );
    let (mut derived, mut restored) = oracle_imports(&sample);
    assert_eq!(
        hex::encode(derived.oracles.cache_root_hash().unwrap().0),
        "80d9a9551fa1f513a6660c7b43bbd092ab1eedf2d5523da343fd5542320aee19"
    );
    for (height, expected, cache) in [
        (
            34_903u64,
            "02b5560eac4273be1313a93b54feb971e2040aef839c204f7c2936c236059f86",
            "62fdd7393f5643e99c9cbfa13abd1b82b7a0b943f7c7bd0699d94e650385e5fb",
        ),
        (
            34_920u64,
            "ea883e7ed2a80e463fd8064694933374efb98932aa21129167ef97c74652feb0",
            "e7010cf5e8b3a1735474088d038597ef611ba0a54ad21c80c09ef6521ebf4395",
        ),
        (
            35_422u64,
            "ea883e7ed2a80e463fd8064694933374efb98932aa21129167ef97c74652feb0",
            "e3f595ebb97703281f62013574f154825ab590d16be2a838d85c2a82ba39f8ce",
        ),
        (35_922u64, "", ""),
    ] {
        let before = (
            restored.oracles.root_hash(),
            restored.oracles.cache_root_hash(),
        );
        assert!(
            prune(&mut restored.accounts, &mut restored.oracles, height - 1)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            before,
            (
                restored.oracles.root_hash(),
                restored.oracles.cache_root_hash()
            )
        );
        assert!(
            prune(&mut derived.accounts, &mut derived.oracles, height)
                .unwrap()
                .is_empty()
        );
        assert_eq!(derived.oracles.root_hash(), sample.oracles.root_hash());
        assert!(
            prune(&mut restored.accounts, &mut restored.oracles, height)
                .unwrap()
                .is_empty()
        );
        // At 35,422 only the obsolete index entry is removed.
        let root_hex = |root: Option<Hash256>| root.map(|v| hex::encode(v.0)).unwrap_or_default();
        assert_eq!(root_hex(restored.oracles.root_hash()), expected);
        assert_eq!(root_hex(restored.oracles.cache_root_hash()), cache);
    }
}

fn check_oracle_snapshot(
    live: &Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>,
    owner: AccountPublicKey,
    height: u64,
    fee: &ae_types::Unsigned,
    rebuilt_hash: &str,
) -> (Option<Hash256>, Option<Hash256>) {
    use ae_execution::oracles::prune;
    use ae_state::accounts::Account;
    let mut sample: Trees =
        Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    sample
        .accounts
        .enter(&Account::new(owner, 0u64.into()))
        .unwrap();
    let current = live.oracles.oracle(owner.0).unwrap().unwrap();
    let mut original = current.clone();
    original.expires_by = 35_421u64.into();
    sample.oracles.insert_oracle(&original).unwrap();
    sample.oracles.enter_oracle(&current).unwrap();
    for id in live.oracles.query_ids(owner.0).unwrap() {
        let q = live.oracles.query(owner.0, id).unwrap().unwrap();
        sample.oracles.insert_query(&q).unwrap();
    }
    assert_eq!(sample.oracles.root_hash(), live.oracles.root_hash());
    assert_eq!(
        sample.oracles.cache_root_hash(),
        live.oracles.cache_root_hash()
    );

    let (mut derived, mut restored) = oracle_imports(&sample);
    assert_eq!(
        hex::encode(derived.oracles.cache_root_hash().unwrap().0),
        rebuilt_hash
    );
    assert!(
        prune(&mut derived.accounts, &mut derived.oracles, height)
            .unwrap()
            .is_empty()
    );
    assert_eq!(derived.roots(), sample.roots());

    assert!(
        prune(&mut restored.accounts, &mut restored.oracles, height - 1)
            .unwrap()
            .is_empty()
    );
    assert_eq!(restored.roots(), sample.roots());
    assert_eq!(
        prune(&mut restored.accounts, &mut restored.oracles, height)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        restored.accounts.lookup(owner).unwrap().unwrap().balance(),
        fee
    );
    (
        restored.oracles.root_hash(),
        restored.oracles.cache_root_hash(),
    )
}

fn replay(fixture: &[u8], opening: u64, opening_hash: &str, node_count: usize) -> Replay {
    replay_windows(&[fixture], opening, opening_hash, node_count)
}

// Keep only reachable writes from this batch of windows. Each trie has
// its own overlay, but the next batch uses a shared sparse backing store.
// Never seed a checkpoint with the next fixture's expected roots.
fn checkpoint_roma(trees: &mut Trees<Overlay<MemoryStore>, Overlay<MemoryStore>>) {
    use ae_trie::NodeReader;

    let mut store = trees.accounts.tree().store().base().clone();
    for tree in [
        trees.accounts.tree(),
        trees.calls.tree(),
        trees.channels.tree(),
        trees.contracts.tree(),
        trees.names.tree(),
        trees.names.cache(),
        trees.oracles.tree(),
        trees.oracles.cache(),
    ] {
        let overlay = tree.store();
        let mut pending: Vec<_> = tree.root_hash().into_iter().collect();
        let mut seen = std::collections::BTreeSet::new();
        while let Some(hash) = pending.pop() {
            let Some(raw) = overlay.pending_node(&hash) else {
                continue;
            };
            if seen.insert(hash) {
                pending.extend(
                    ae_trie::scan::inspect_node(hash, raw, overlay.decode_limits()).unwrap(),
                );
                store.put_node(hash, raw.to_vec()).unwrap();
            }
        }
    }
    *trees = Trees::from_roots_lazy(
        &trees.roots(),
        trees.names.cache_root_hash(),
        trees.oracles.cache_root_hash(),
        Overlay::new(store, Default::default()),
    );
}

// Each witness contains sparse trie nodes and an opening snapshot. Only the
// first snapshot seeds execution. Later snapshots are independent assertions
// about the state and reward history produced by the previous blocks.
fn replay_windows(
    fixtures: &[&[u8]],
    opening: u64,
    opening_hash: &str,
    node_count: usize,
) -> Replay {
    let first_header = opening - ae_protocol::coinbase::REWARD_DELAY;
    let mut store = MemoryStore::default();
    let mut windows = Vec::new();
    for fixture in fixtures {
        let Rlp::List(parts) = rlp::decode(fixture).unwrap() else {
            panic!()
        };
        let fields: [Rlp<'_>; 4] = parts.try_into().unwrap();
        let [
            Rlp::List(roots),
            Rlp::List(nodes),
            Rlp::List(ancestors),
            Rlp::List(blocks),
        ] = fields
        else {
            panic!()
        };
        assert_eq!(roots.len(), 8);
        assert_eq!(ancestors.len(), 181);
        if windows.is_empty() {
            assert_eq!(nodes.len(), node_count);
        }
        for item in &nodes {
            let node = bytes(item);
            store.put_node(blake2b_256(node), node.to_vec()).unwrap();
        }
        if windows.is_empty() {
            assert_eq!(store.nodes().len(), node_count);
        }
        let state = StateRoots {
            accounts: root(&roots[0]),
            calls: root(&roots[1]),
            channels: root(&roots[2]),
            contracts: root(&roots[3]),
            names: root(&roots[4]),
            oracles: root(&roots[5]),
        };
        windows.push((state, root(&roots[6]), root(&roots[7]), ancestors, blocks));
    }
    let (opening, name_index, oracle_index, ancestors, _) = &windows[0];
    let mut trees = Trees::from_roots_lazy(
        opening,
        *name_index,
        *oracle_index,
        Overlay::new(store, Default::default()),
    );
    let net = NetworkProfile::mainnet();
    let vm = aevm::Config {
        control: None,
        environment: aevm::Environment {
            genesis_height: 0,
            key_hash: [0; 32],
            history: Default::default(),
            beneficiary: AccountPublicKey::ZERO,
            difficulty: 0.into(),
            timestamp_ms: 0.into(),
            block_gas_limit: 6_000_000.into(),
            auth_tx_hash: None,
        },
        network_id: net.network_id().into(),
        event_context: ae_execution::aevm_chain::EventContext::None,
        float_profile: ae_vm_aevm::gas::FloatProfile::Otp26Word64,
        store_order: ae_vm_aevm::store::OrderProfile::Otp26Word64Jenkins,
    };
    let mut config = transactions::Config::primitives(&net);
    config.aevm = Some(&vm);
    let rules = key::Rules::new(
        execution::Rules {
            edge_bits: Default::default(),
            now_ms: u64::MAX - 600_000,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            body_limits: Default::default(),
        },
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
    );
    let mut history = rewards::History::new();
    let mut keys = Vec::new();
    assert_eq!(ancestors.len(), 181);
    for (i, row) in ancestors.iter().enumerate() {
        let Rlp::List(pair) = row else { panic!() };
        let [header, fee] = pair.as_slice() else {
            panic!()
        };
        let Header::Key(k) = Header::decode(bytes(header), HeaderMode::ProofOfWork).unwrap() else {
            panic!()
        };
        assert_eq!(k.common.height, first_header + i as u64);
        let total = u64::from_be_bytes(bytes(fee).try_into().unwrap());
        history.insert(
            k.hash().unwrap(),
            rewards::Record {
                header: k.clone(),
                fees: Some(total.into()),
                reported_fraud: Some(false),
            },
        );
        keys.push(k);
    }
    for pair in keys.windows(2) {
        assert_eq!(pair[0].hash().unwrap().0, pair[1].common.previous_key_hash);
    }
    let mut previous = Header::Key(keys.last().unwrap().clone());
    assert_eq!(hex::encode(previous.hash().unwrap().0), opening_hash);
    assert_eq!(previous.common().state_hash, trees.roots().hash().0);
    let mut fees = BigInt::ZERO;
    let mut closed = BigInt::ZERO;
    // The original node emitted one JSON row of [height, limit, gas, TTLs]
    // per microblock, with zero for unlimited TTL. Preserve transaction order.
    let mut budget = Vec::new();
    let mut gas_total = 0u64;
    let mut peak = (0u64, 0u64, 0usize);
    let (mut finite, mut wide, mut high_fee) = (0, 0, 0);
    let (mut micros, mut signed, mut events) = (0, 0, 0);
    let mut name_changes = Vec::new();
    let mut expiry_only = Vec::new();
    let mut creations = Vec::new();
    let mut receipts = Vec::new();
    let mut gas_fees = 0u64;
    let mut reward_changes = 0;
    let mut payments = SelfPayments::default();
    let mut spend_prefixes = Vec::new();
    let mut transfers = 0;
    let mut signed_prefixes = Vec::new();
    let mut block_roots = Vec::new();
    let mut channel_records = Vec::new();
    let mut next_channel_nonce = match first_header + ae_protocol::coinbase::REWARD_DELAY {
        35_928 => 66u64,
        36_288 => 74,
        36_468 => 108,
        _ => 41,
    };
    let mut updated_names = std::collections::BTreeSet::new();
    let mut repeated_updates = Vec::new();
    let mut oracle_changes = Vec::new();
    let operator = AccountPublicKey(
        hex::decode("8c2d0fabc6704c7abcda4f000eafee4009525d2ca9b0ed1b73dd65d305a8a9eb")
            .unwrap()
            .try_into()
            .unwrap(),
    );
    let query_id = |nonce: u64| ae_state::oracles::query_id(operator, &nonce.into(), operator.0).0;
    let mut carried = std::collections::BTreeMap::new();
    for (index, (state, name_index, oracle_index, parents, blocks)) in windows.iter().enumerate() {
        if index > 0 && index % 8 == 0 {
            checkpoint_roma(&mut trees);
        }
        assert_eq!(trees.roots(), *state);
        assert_eq!(trees.names.cache_root_hash(), *name_index);
        assert_eq!(trees.oracles.cache_root_hash(), *oracle_index);
        if index > 0 {
            for (key, entry) in keys[keys.len() - 181..].iter().zip(parents) {
                let Rlp::List(pair) = entry else { panic!() };
                let [hdr, fee] = pair.as_slice() else {
                    panic!()
                };
                let id = key.hash().unwrap();
                assert_eq!(
                    Header::decode(bytes(hdr), HeaderMode::ProofOfWork).unwrap(),
                    Header::Key(key.clone())
                );
                assert_eq!(
                    history[&id].fees.as_ref().unwrap().to_u64(),
                    Ok(u64::from_be_bytes(bytes(fee).try_into().unwrap()))
                );
            }
        }
        let start_height = keys.last().unwrap().common.height;
        let detailed = matches!(
            start_height,
            36_648
                | 36_828
                | 37_008
                | 37_188
                | 37_368
                | 37_548
                | 37_728
                | 37_908
                | 38_088
                | 38_268
                | 38_448
                | 38_628
                | 38_808
                | 38_988
                | 39_168
                | 39_348
                | 39_528
                | 39_708
                | 39_888
                | 40_068
                | 40_248
                | 40_428
                | 40_608
                | 40_788
                | 40_968
                | 41_148
                | 41_328
                | 41_508
                | 41_688
        );
        let mut pointer_updates = PointerUpdates::default();
        let mut commitments = std::collections::BTreeMap::new();
        let mut inherited = Vec::new();
        let mut transferred_name = None;
        let mut claimed = std::collections::BTreeSet::new();
        let prefix_start = signed_prefixes.len();
        let block_start = block_roots.len();
        let spent_before = transfers;
        let names_before = updated_names.len();
        let mut ordered_events = Vec::new();
        let mut header_hashes = Vec::new();
        let mut reused_deadlines = 0;
        let mut self_nonce = if start_height == 40_428 {
            110_234u64
        } else if start_height == 39_168 {
            100_196u64
        } else {
            99_254u64
        };
        let mut self_fees = [0usize; 5];
        let mut delayed_fees = [0u64; 3];
        let mut beneficiaries = [0usize; 2];
        if start_height == 38_988 {
            assert_eq!(
                hex::encode(previous.hash().unwrap().0),
                "5bdfd1f2c724e50c05f0e927392ff63c9cc59c286065bf3614a59a0bcfc9fa55"
            );
            assert_eq!(blocks.len(), 694);
        }
        if start_height == 39_168 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "31714d105aa510683918d9d8197bf362b6c7fcd2fc6332ab1634aed87d163ede"
            );
            assert_eq!(
                history[&opening].fees.as_ref().unwrap().to_u64(),
                Ok(4_735_280)
            );
            assert_eq!(blocks.len(), 1961);
            check_roma_expiring_name(&trees, start_height);
        }
        let mut removed_indexes = Vec::new();
        if start_height == 39_348 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "c362dafa265bb8da27ba577be5ac09faf2cc2c6a33ccb8d1b7c368d6e1269349"
            );
            assert_eq!(history[&opening].fees.as_ref().unwrap().to_u64(), Ok(0));
            assert_eq!(blocks.len(), 1_329);
            check_roma_expiring_name(&trees, start_height);
        }
        let mut payment_bytes = Vec::new();
        if start_height == 39_528 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "0f55f18d9ee5f7c86890b1c975fba25ed1dfd8d5abb471daea86e0a6a5264a2a"
            );
            assert_eq!(
                history[&opening].fees.as_ref().unwrap().to_u64(),
                Ok(300_000)
            );
            assert_eq!(blocks.len(), 244);
            check_roma_expiring_name(&trees, start_height);
        }
        if start_height == 39_708 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "a2b239cc55ad6e85ae52f6c5b04d3b30cfec7d862714229545c9d847a9c8f022"
            );
            assert_eq!(history[&opening].fees.as_ref().unwrap().to_u64(), Ok(0));
            assert_eq!(blocks.len(), 217);
            check_roma_expiring_name(&trees, start_height);
        }
        if start_height == 41_688 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "1b6042d60ac2d1e067b8daf91dfd310a2cb211ca2c8ab7c9406f0c48008e12e8"
            );
            assert_eq!(history[&opening].fees.as_ref().unwrap().to_u64(), Ok(0));
            assert_eq!(blocks.len(), 875);
            assert!(carried.is_empty());
        }
        if start_height == 41_508 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "c6d9d73fa421f5cd71050f961dd70db596fea5be478e85f1fd6c357ae8a5641d"
            );
            assert_eq!(
                history[&opening].fees.as_ref().unwrap().to_u64(),
                Ok(20_260)
            );
            assert_eq!(blocks.len(), 208);
            // The opening tree carries two unclaimed commitments and two spent indexes.
            for (key, created) in [
                "111b6c8dc4f7d9d6824f5e9d9b8bb30f4b68ed4b2b9af9f4fa63e684e6a178c6",
                "5d4fdffceae4ecf1019c5c8d6ff4a28119de26eafac0d76a000a6e8d214ce8fc",
            ]
            .into_iter()
            .zip([41_331, 41_343])
            {
                let id: [u8; 32] = hex::decode(key).unwrap().try_into().unwrap();
                let preclaim = ae_state::names::Commitment::new(
                    id,
                    operator,
                    300u64.into(),
                    (created as u64).into(),
                );
                assert_eq!(trees.names.commitment(id).unwrap(), Some(preclaim));
                if index == 0 {
                    assert!(carried.insert(id, operator).is_none());
                }
                assert_eq!(carried.get(&id), Some(&operator));
            }
            assert_eq!(carried.len(), 2);
        }
        if start_height == 41_328 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "a90bbe529325907b4f057bb0ee4f78c01df1b6593c843a030161d830ca88d805"
            );
            assert_eq!(history[&opening].fees.as_ref().unwrap().to_u64(), Ok(0));
            assert_eq!(blocks.len(), 1_147);
            check_roma_expiring_name(&trees, start_height);
            check_roma_second_expiry(&trees, start_height);
            check_roma_third_expiry(&trees, start_height);
            check_roma_fourth_expiry(&trees, start_height);
            // In the standalone case only the opening tree supplies these preclaims.
            for key in [
                "1d693a7aef30d39458178b3a7b6a18aeab281e0b027ff3dad16ba678a1418ec4",
                "6644134b060d766f261b35acb138dbadcc4c9b185e0f41df997477193682b4f5",
                "9d71782193253133842dc140f2ab422f4b49cbcd8717496511641183557e8ec8",
            ] {
                let id: [u8; 32] = hex::decode(key).unwrap().try_into().unwrap();
                let preclaim =
                    ae_state::names::Commitment::new(id, operator, 300u64.into(), 41_152u64.into());
                assert_eq!(trees.names.commitment(id).unwrap(), Some(preclaim));
                if index == 0 {
                    assert!(carried.insert(id, operator).is_none());
                }
                assert_eq!(carried.get(&id), Some(&operator));
            }
            assert_eq!(carried.len(), 3);
        }
        if start_height == 41_148 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "8521ca446e6acdab509452a09e3aa92040d9edb9e9392acc023ebdd42c76b3d4"
            );
            assert_eq!(history[&opening].fees.as_ref().unwrap().to_u64(), Ok(0));
            assert_eq!(blocks.len(), 194);
            assert_eq!(
                hex::encode(trees.oracles.cache_root_hash().unwrap().0),
                "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
            );
            check_roma_expiring_name(&trees, start_height);
            check_roma_second_expiry(&trees, start_height);
            check_roma_third_expiry(&trees, start_height);
            check_roma_fourth_expiry(&trees, start_height);
        }
        if start_height == 40_968 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "29c51a84bacb8a838cfb1fe277035a0cf1a0fbdd22ee3865b88cf9f86716935d"
            );
            assert_eq!(history[&opening].fees.as_ref().unwrap().to_u64(), Ok(0));
            assert_eq!(blocks.len(), 212);
            assert_eq!(
                hex::encode(trees.oracles.cache_root_hash().unwrap().0),
                "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
            );
            check_roma_expiring_name(&trees, start_height);
            check_roma_second_expiry(&trees, start_height);
            check_roma_third_expiry(&trees, start_height);
            check_roma_fourth_expiry(&trees, start_height);
        }
        if start_height == 40_788 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "4c1a2c2cefaa47ec112c3b799fe8ea94b86b544c73ff0b954e59bd93bb5086d3"
            );
            assert_eq!(history[&opening].fees.as_ref().unwrap().to_u64(), Ok(0));
            assert_eq!(blocks.len(), 1068);
            assert_eq!(
                hex::encode(trees.oracles.cache_root_hash().unwrap().0),
                "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
            );
            check_roma_expiring_name(&trees, start_height);
            check_roma_second_expiry(&trees, start_height);
            check_roma_third_expiry(&trees, start_height);
            check_roma_fourth_expiry(&trees, start_height);
        }
        if start_height == 40_608 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "1d970db54716d55042345e0689382ece0fed2e1667f182bbad86691942b0a537"
            );
            assert_eq!(history[&opening].fees.as_ref().unwrap().to_u64(), Ok(0));
            assert_eq!(blocks.len(), 282);
            assert_eq!(
                hex::encode(trees.oracles.cache_root_hash().unwrap().0),
                "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
            );
            check_roma_expiring_name(&trees, start_height);
            check_roma_second_expiry(&trees, start_height);
            check_roma_third_expiry(&trees, start_height);
            check_roma_fourth_expiry(&trees, start_height);
        }
        if start_height == 40_428 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "1ed53af2d52d5602175c3979cd73ed2bf72deff7dc6ff54db17b32cde1e18902"
            );
            assert_eq!(history[&opening].fees.as_ref().unwrap().to_u64(), Ok(0));
            assert_eq!(blocks.len(), 553);
            assert_eq!(
                hex::encode(trees.oracles.cache_root_hash().unwrap().0),
                "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
            );
            check_roma_expiring_name(&trees, start_height);
            check_roma_second_expiry(&trees, start_height);
            check_roma_third_expiry(&trees, start_height);
            check_roma_fourth_expiry(&trees, start_height);
        }
        if start_height == 40_248 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "e175d00b11fdcf3e570d66a973ee832421955f0cdb6d6d6d6b1d016f5088e3ea"
            );
            assert_eq!(history[&opening].fees.as_ref().unwrap().to_u64(), Ok(0));
            assert_eq!(blocks.len(), 818);
            assert_eq!(
                hex::encode(trees.oracles.cache_root_hash().unwrap().0),
                "545b6fdc688d5e5fd0ddc16f7ae0a9ee0e5f3912c2336b004f31dc777965c99f"
            );
            check_roma_expiring_name(&trees, start_height);
            check_roma_second_expiry(&trees, start_height);
            check_roma_third_expiry(&trees, start_height);
        }
        if start_height == 40_068 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "02ab593c496908e942c1299c5c5ae9669fd54db6f879e8953723630643f05816"
            );
            assert_eq!(
                history[&opening].fees.as_ref().unwrap().to_u64(),
                Ok(17_870)
            );
            assert_eq!(blocks.len(), 224);
            assert!(trees.oracles.cache_root_hash().is_none());
            check_roma_expiring_name(&trees, start_height);
            check_roma_second_expiry(&trees, start_height);
            check_roma_third_expiry(&trees, start_height);
        }
        if start_height == 39_888 {
            let opening = previous.hash().unwrap();
            assert_eq!(
                hex::encode(opening.0),
                "20a79c3261d7678779c0fa97576975b4aed7bad2bd35d7a32e687c5c5dec5ff8"
            );
            assert_eq!(history[&opening].fees.as_ref().unwrap().to_u64(), Ok(0));
            assert_eq!(blocks.len(), 1_159);
            check_roma_expiring_name(&trees, start_height);
            check_roma_second_expiry(&trees, start_height);
        }
        if start_height == 38_268 {
            // The next creation follows nonce 111, even when starting from the sparse fixture.
            next_channel_nonce = 112;
        }
        for row in blocks {
            let raw = bytes(row);
            let block = Block::decode(raw, DecodeConfig::default()).unwrap();
            assert_eq!(block.encode().unwrap(), raw);
            let parent = Parent {
                headers: headers::Context {
                    previous: &previous,
                    previous_key: keys.last().unwrap(),
                    recent_keys: &keys[keys.len() - 18..],
                },
                previous_generation: PreviousGeneration::Found(&keys[keys.len() - 2]),
                fees: fees.clone(),
                reported_fraud: false,
            };
            let old_names = trees.roots().names;
            let old_registry = trees.roots().oracles;
            let answered = match &block {
                Block::Key(k) if matches!(k.common.height, 35_401 | 35_402 | 35_422 | 35_447) => {
                    Some(trees.accounts.lookup(operator).unwrap().unwrap())
                }
                _ => None,
            };
            let old_cache = trees.oracles.cache_root_hash();
            let old_expiry = trees.names.cache_root_hash();
            match &block {
                Block::Key(k) => {
                    // The timeout is inclusive. Refund the query on the following key.
                    let refund = match k.common.height {
                        34_455 => Some((18_449, 20_000)),
                        34_525 => Some((18_444, 40_000)),
                        34_544 => Some((18_445, 40_000)),
                        34_551 => Some((18_448, 20_000)),
                        34_642 => Some((18_450, 20_000)),
                        34_929 => Some((18_458, 20_000)),
                        35_116 => Some((18_459, 20_000)),
                        35_121 => Some((18_460, 20_000)),
                        35_131 => Some((18_461, 20_000)),
                        _ => None,
                    }
                    .map(|(nonce, expected_fee)| {
                        let id = query_id(nonce);
                        let q = trees.oracles.query(operator.0, id).unwrap().unwrap();
                        assert!(q.is_open());
                        assert_eq!(q.expires_by.to_u64(), Ok(k.common.height - 1));
                        assert_eq!(q.fee.to_u64(), Ok(expected_fee));
                        (trees.accounts.lookup(operator).unwrap().unwrap(), q.fee, id)
                    });
                    let rebuilt = match k.common.height {
                        34_525 => {
                            Some("f8d51569b621bb2aa67a2ea97851288e6d88c06bd53ed6b27d5163b659ed9bf4")
                        }
                        34_544 => {
                            Some("768fb57dac1a0a177c99a8995ebfb638d191fe13716968ea519248165a106cc7")
                        }
                        34_551 => {
                            Some("2218aea63390654f3f33947941b3aef4f179e46e357a6e3ab3f99382f4c6ed09")
                        }
                        34_642 => {
                            Some("83cf8625039290fee2c5d5073c4e6cafebc2a83c136dc0edd85a253241ccc877")
                        }
                        _ => None,
                    };
                    let restored = rebuilt.map(|hash| {
                        check_oracle_snapshot(
                            &trees,
                            operator,
                            k.common.height,
                            &refund.as_ref().unwrap().1,
                            hash,
                        )
                    });
                    // Spent commitments remain in the ordered expiry
                    // index until their individual deadlines. Each pruning pass
                    // must remove its exact prefix and preserve the next entry.
                    let due = match k.common.height {
                        37_795 => 27,
                        37_799 | 37_818 => 3,
                        37_808 => 7,
                        37_809 => 9,
                        37_811 => 17,
                        37_812 => 4,
                        37_813 => 18,
                        37_823 => 1,
                        39_431 => 25,
                        39_432 | 39_439 | 39_456 | 39_478 | 39_486 | 39_491 => 1,
                        39_433 | 39_458 => 10,
                        39_435 | 39_490 | 39_493 => 3,
                        39_443 | 39_494 => 8,
                        39_444 | 39_495 => 4,
                        39_452 => 7,
                        39_453 | 39_454 | 39_466 | 39_467 | 39_468 | 39_492 => 2,
                        39_463 => 22,
                        39_475 => 6,
                        39_815 | 39_830 | 39_832 => 2,
                        39_817 => 8,
                        39_818 => 15,
                        39_820 => 21,
                        39_821 => 3,
                        39_822 | 39_825 => 4,
                        39_823 => 6,
                        39_824 | 39_827 => 7,
                        39_826 | 39_828 | 39_881 | 40_029 | 40_303 | 40_709 => 1,
                        40_730 => 14,
                        40_787 => 2,
                        40_800 | 40_952 | 40_964 => 3,
                        40_804 | 40_899 | 40_967 => 4,
                        40_808 | 40_810 | 40_966 => 1,
                        40_895 => 9,
                        40_963 | 40_968 => 5,
                        40_969 => 2,
                        40_971 | 40_974 | 41_225 | 41_259 => 1,
                        41_453 => 3,
                        41_618 | 41_644 => 1,
                        41_632 => 2,
                        40_972 => 4,
                        _ => 0,
                    };
                    let expiring = (due != 0).then(|| {
                        trees
                            .names
                            .cache()
                            .iter()
                            .take(due + 1)
                            .collect::<Result<Vec<_>, _>>()
                            .unwrap()
                    });
                    let earning = k.common.height - ae_protocol::coinbase::REWARD_DELAY;
                    let payees = matches!(
                        start_height,
                        39_528
                            | 39_708
                            | 39_888
                            | 40_068
                            | 40_248
                            | 40_428
                            | 40_608
                            | 40_788
                            | 40_968
                            | 41_148
                            | 41_328
                            | 41_508
                            | 41_688
                    )
                    .then(|| {
                        let i = (earning - first_header) as usize;
                        let first = keys[i - 1].beneficiary;
                        let second = keys[i].beneficiary;
                        let mut accounts = vec![first, second];
                        accounts.dedup();
                        accounts
                            .into_iter()
                            .map(|key| {
                                let key = AccountPublicKey(key);
                                (key, trees.accounts.lookup(key).unwrap().unwrap())
                            })
                            .collect::<Vec<_>>()
                    });
                    if k.common.height == 41_453 {
                        assert_eq!(carried.len(), 3);
                        for (&id, &owner) in &carried {
                            let preclaim = ae_state::names::Commitment::new(
                                id,
                                owner,
                                300u64.into(),
                                41_152u64.into(),
                            );
                            assert_eq!(trees.names.commitment(id).unwrap(), Some(preclaim));
                        }
                    }
                    let effect =
                        key::pow_key(k, &mut trees, &parent, &history, &config, &rules).unwrap();
                    if matches!(
                        start_height,
                        39_348
                            | 39_528
                            | 39_708
                            | 40_788
                            | 40_968
                            | 41_148
                            | 41_328
                            | 41_508
                            | 41_688
                    ) {
                        assert_eq!(
                            old_names != trees.roots().names,
                            matches!(k.common.height, 41_225 | 41_453 | 41_632 | 41_644)
                        );
                        assert_eq!(old_expiry != trees.names.cache_root_hash(), due != 0);
                    }
                    if let Some(entries) = expiring {
                        assert_eq!(entries.len(), due + 1);
                        assert_eq!(
                            old_names != trees.roots().names,
                            matches!(k.common.height, 41_225 | 41_453 | 41_632 | 41_644)
                        );
                        for (i, (key, value)) in entries.into_iter().enumerate() {
                            if matches!(start_height, 39_348 | 39_708 | 39_888) && i < due {
                                removed_indexes.extend_from_slice(key.as_slice());
                            }
                            assert_eq!(
                                trees.names.cache().get(&key).unwrap(),
                                (i == due).then_some(value)
                            );
                        }
                    }
                    if matches!(k.common.height, 41_618 | 41_632 | 41_644) {
                        // At 41,632 only one of the two removed indexes still points to a commitment.
                        carried.retain(|id, _| trees.names.commitment(*id).unwrap().is_some());
                        assert_eq!(
                            carried.len(),
                            match k.common.height {
                                41_618 => 2,
                                41_632 => 1,
                                _ => 0,
                            }
                        );
                    }
                    if k.common.height == 41_453 {
                        for id in carried.keys() {
                            assert!(trees.names.commitment(*id).unwrap().is_none());
                        }
                        carried.clear();
                    }
                    assert_eq!(effect.hash(), block.hash().unwrap());
                    match k.common.height {
                        36_216 | 36_217 | 36_289 | 36_468 | 36_648 | 36_828 | 37_008 | 37_188
                        | 37_368 | 37_548 | 37_728 | 37_908 | 38_088 | 38_232 | 38_233 | 38_268 => {
                            check_roma_name_protection(&trees, k.common.height);
                            if k.common.height >= 37_008 {
                                check_revoked_name_removal(&trees, k.common.height);
                            }
                            if k.common.height == 37_728 {
                                check_self_query_expiry(&trees, operator);
                            }
                        }
                        36_939 | 36_940 => check_revoked_name_removal(&trees, k.common.height),
                        39_732 | 39_733 => {
                            // The registration is still valid at its deadline. The next key
                            // removes both entries before the claim and pointer update.
                            let live = k.common.height == 39_732;
                            let key=ae_trie::Nibbles::from_bytes(&hex::decode("10000000020a0001366810000000020cb7dcac363b65940812c64b61fabe35c2997ade76a9f00876bfdd4084d4abb2cd4ec3db1bb9f76cbd382ea353eb0008").unwrap());
                            assert_eq!(trees.oracles.cache().get(&key).unwrap().is_some(), live);
                            let entry = trees.oracles.oracle(operator.0).unwrap();
                            assert_eq!(entry.is_some(), live);
                            if let Some(record) = entry {
                                assert_eq!(record.expires_by.to_u64(), Ok(39_732));
                                assert_eq!(record.abi_version.to_u64(), Ok(1));
                                assert_eq!(record.query_fee.to_u64(), Ok(500_000));
                            } else {
                                assert!(old_registry.is_some() && old_cache.is_some());
                                assert!(
                                    trees.roots().oracles.is_none()
                                        && trees.oracles.cache_root_hash().is_none()
                                );
                            }
                        }
                        38_785 | 38_786 => {
                            // The auxiliary expiry entry is necessary even though
                            // only the object root contributes to the state hash.
                            let index = hex::decode(concat!(
                                "10000000020a00012f0210000000020cb7dcac363b65940812c64b61fabe35c2",
                                "997ade76a9f00876bfdd4084d4abb2cd4ec3db1bb9f76cbd382ea353eb0008"
                            ))
                            .unwrap();
                            let present = k.common.height == 38_785;
                            let key = ae_trie::Nibbles::from_bytes(&index);
                            assert_eq!(trees.oracles.cache().get(&key).unwrap().is_some(), present);
                            let registration = trees.oracles.oracle(operator.0).unwrap();
                            assert_eq!(registration.is_some(), present);
                            if let Some(entry) = registration {
                                assert_eq!(entry.expires_by.to_u64(), Ok(38_785));
                            } else {
                                assert!(trees.roots().oracles.is_none());
                                assert!(trees.oracles.cache_root_hash().is_none());
                            }
                        }
                        38_469 | 38_470 => {
                            // This unclaimed preclaim expires together with its index.
                            let hash = hex::decode(
                                "17c314a2505219b1bdb096ae4b3946bc3675bbadad7f8140401c5e4401114a94",
                            )
                            .unwrap()
                            .try_into()
                            .unwrap();
                            let index=hex::decode(concat!("10000000030a00012c8a128bf0e29a2a854a33b1deec32daea5ce68dbc9b5d777add6d","ff0340a0472bd4480c46959400080cb0d96dd73afd8edf6db6da6e96db2dbae9730008")).unwrap();
                            let present = k.common.height == 38_469;
                            let commitment = trees.names.commitment(hash).unwrap();
                            assert_eq!(commitment.is_some(), present);
                            if let Some(entry) = commitment {
                                assert_eq!(entry.created.to_u64(), Ok(38_169));
                                assert_eq!(entry.expires_by.to_u64(), Ok(38_469));
                            } else {
                                assert_ne!(old_names, trees.roots().names);
                            }
                            let key = ae_trie::Nibbles::from_bytes(&index);
                            assert_eq!(trees.names.cache().get(&key).unwrap().is_some(), present);
                        }
                        37_551 | 37_552 => {
                            let commitment = hex::decode(
                                "a91ad725dcce15a9c50326f2dc8918d0b0f97bf2b95fecaa0f9e0f6aa7398642",
                            )
                            .unwrap()
                            .try_into()
                            .unwrap();
                            let index = hex::decode(concat!(
                                "10000000030a0001255e12d4c6baf25ee73a2ba9e2c0e4df2ee62631d0d87e6f7f2dcd",
                                "7fd9aa87e7a1f6ad3ce70d4200080cb0d96dd73afd8edf6db6da6e96db2dbae9730008"
                            ))
                            .unwrap();
                            assert!(trees.names.commitment(commitment).unwrap().is_none());
                            let path = ae_trie::Nibbles::from_bytes(&index);
                            assert_eq!(
                                trees.names.cache().get(&path).unwrap().is_some(),
                                k.common.height == 37_551
                            );
                        }
                        35_921 | 35_922 => {
                            // The last oracle remains usable through its expiry height. No queries await a refund.
                            assert!(trees.oracles.query_ids(operator.0).unwrap().is_empty());
                            if k.common.height == 35_921 {
                                let oracle = trees.oracles.oracle(operator.0).unwrap().unwrap();
                                assert_eq!(oracle.expires_by.to_u64(), Ok(35_921));
                                assert_eq!(oracle.query_fee.to_u64(), Ok(20_000));
                                assert!(trees.oracles.cache_root_hash().is_some());
                            } else {
                                assert!(trees.oracles.root_hash().is_none());
                                assert!(trees.oracles.cache_root_hash().is_none());
                            }
                        }
                        35_655 | 35_656 => {
                            // The commitment remains live through its last valid key.
                            let hash = hex::decode(
                                "e272e0bd232fc009d167b1367fb6dea2fac494a0fd3731d4f179fa32a59a7a13",
                            )
                            .unwrap()
                            .try_into()
                            .unwrap();
                            let expected = (k.common.height == 35_655).then(|| {
                                ae_state::names::Commitment::new(
                                    hash,
                                    operator,
                                    300u64.into(),
                                    35_355u64.into(),
                                )
                            });
                            assert_eq!(trees.names.commitment(hash).unwrap(), expected);
                            if k.common.height == 35_656 {
                                assert_ne!(old_names, trees.roots().names);
                                assert_eq!(
                                    hex::encode(trees.names.cache_root_hash().unwrap().0),
                                    "03926e46cd5f70df4c85fcfe94e0d0a4da0e332487dc8f48d5e0d4fe6d507d22"
                                );
                            }
                        }
                        34_719 => check_reissued_commitment(&trees, operator, Some(34_419)),
                        34_720 => {
                            check_reissued_commitment(&trees, operator, None);
                            assert_eq!(
                                hex::encode(trees.names.cache_root_hash().unwrap().0),
                                "2c30d537bd3e3e7eabcbcef605c185e611bac8a5a57a7997b613abc695db7921"
                            );
                        }
                        34_809 => check_reissued_commitment(&trees, operator, None),
                        34_810 => check_reissued_commitment(&trees, operator, Some(34_809)),
                        34_848 => {
                            check_reissued_commitment(&trees, operator, Some(34_809));
                            check_registration_expiry(&trees, operator);
                        }
                        _ => {}
                    }
                    if let Some(before) = answered {
                        // Answered queries have already paid their fee. A stale deadline can only change the index.
                        assert_eq!(trees.accounts.lookup(operator).unwrap(), Some(before));
                        let expected = match k.common.height {
                            35_401 => {
                                "d0a5e2299a75ddfda1959ee964bdaf5202b32696cabf8d1b387cf2fcbc873f0d"
                            }
                            35_402 => {
                                "04f97c322a459c2b5249dd36a84af2e7922cac67b8367244765765573eb9e94c"
                            }
                            35_422 => {
                                "8d4f65a747d2e434f03ae7a04604b72b23ae8dab36c240a3cfd025350b8e5b27"
                            }
                            35_447 => {
                                "e3f595ebb97703281f62013574f154825ab590d16be2a838d85c2a82ba39f8ce"
                            }
                            _ => unreachable!(),
                        };
                        assert_eq!(
                            hex::encode(trees.oracles.cache_root_hash().unwrap().0),
                            expected
                        );
                        assert_eq!(
                            old_registry == trees.roots().oracles,
                            k.common.height == 35_422
                        );
                        let ids = trees.oracles.query_ids(operator.0).unwrap();
                        let mut expected: Vec<_> =
                            [(18_462, 35_401), (18_464, 35_402), (18_466, 35_447)]
                                .into_iter()
                                .filter(|&(_, prune)| k.common.height < prune)
                                .map(|(n, _)| query_id(n))
                                .collect();
                        // The original iterator prepends each query to the result.
                        expected.sort_unstable_by(|left, right| right.cmp(left));
                        assert_eq!(ids, expected);
                    }
                    if let Some(expected) = restored {
                        assert_eq!(
                            (trees.oracles.root_hash(), trees.oracles.cache_root_hash()),
                            expected
                        );
                    }
                    if let Some((before, fee, id)) = refund {
                        let after = trees.accounts.lookup(operator).unwrap().unwrap();
                        assert_eq!(after.nonce(), before.nonce());
                        assert_eq!(*after.balance(), before.balance().add(&fee));
                        assert!(trees.oracles.query(operator.0, id).unwrap().is_none());
                        let oracle = trees.oracles.oracle(operator.0).unwrap().unwrap();
                        assert_eq!(oracle.expires_by.to_u64(), Ok(35_921));
                        for (nonce, expires, fee) in [
                            (18_444, 34_524, 40_000),
                            (18_445, 34_543, 40_000),
                            (18_448, 34_550, 20_000),
                        ] {
                            if expires < k.common.height {
                                assert!(
                                    trees
                                        .oracles
                                        .query(operator.0, query_id(nonce))
                                        .unwrap()
                                        .is_none()
                                );
                                continue;
                            }
                            let q = trees
                                .oracles
                                .query(operator.0, query_id(nonce))
                                .unwrap()
                                .unwrap();
                            assert!(q.is_open());
                            assert_eq!(q.expires_by.to_u64(), Ok(expires));
                            assert_eq!(q.fee.to_u64(), Ok(fee));
                        }
                    }
                    let amount = effect.closed_generation_fees().clone();
                    if k.common.height == 39_169 {
                        // All 27 microblocks announced at the earlier closing key
                        // precede this key. Their fees close here.
                        assert_eq!(header_hashes.len(), 27 * 32);
                        assert_eq!(
                            hex::encode(ae_crypto::sha256(&header_hashes).0),
                            "eed6d15a797e3dd24fefe2c25d75a3d52a19a3460bb78920da26794de485dc33"
                        );
                        assert_eq!(
                            signed_prefixes.len() - prefix_start,
                            137 * (32 + 8 * 32 + 8)
                        );
                        assert_eq!(amount.to_u64(), Ok(2_660_640));
                    }
                    match k.common.height {
                        // Four one-transaction microblocks follow the preceding window's closing key.
                        36_109 => assert_eq!(amount.to_u64(), Ok(80_000)),
                        // Fourteen microblocks at 36,288 each contain one preclaim.
                        36_289 => assert_eq!(amount.to_u64(), Ok(14 * 20_000)),
                        // Four preclaims close together. Their fees mature at 36,669.
                        36_489 => assert_eq!(amount.to_u64(), Ok(4 * 20_000)),
                        36_571 => assert_eq!(amount.to_u64(), Ok(5_000_000_000_640_260)),
                        36_575 => assert_eq!(amount.to_u64(), Ok(5_000_000_000_913_160)),
                        36_576 => assert_eq!(amount.to_u64(), Ok(1_000_000_277_000)),
                        36_675 => assert_eq!(amount.to_u64(), Ok(1_000_000_035_950)),
                        36_719 => assert_eq!(amount.to_u64(), Ok(5_000_000_000_000_000)),
                        36_815 => assert_eq!(amount.to_u64(), Ok(5_000_000_000_017_000)),
                        36_208 => {
                            assert_eq!(gas_fees, 193 + 192);
                            assert_eq!(
                                amount.to_u64(),
                                Ok(60_000 + 3_192_360 + 2_899_380 + 193 + 192)
                            );
                        }
                        // The escrow is separate from the query transaction fee.
                        37_754 => assert_eq!(amount.to_u64(), Ok(30_000)),
                        39_349 => assert_eq!(amount.to_u64(), Ok(0)),
                        39_454 => assert_eq!(amount.to_u64(), Ok(1_000_000_678_080)),
                        39_463 => assert_eq!(amount.to_u64(), Ok(5_000_000_000_000_000)),
                        39_526 => assert_eq!(amount.to_u64(), Ok(1_000_000_100_000)),
                        39_529 | 39_706 => assert_eq!(amount.to_u64(), Ok(0)),
                        39_531 => assert_eq!(amount.to_u64(), Ok(236_020)),
                        39_537 | 39_634 => assert_eq!(amount.to_u64(), Ok(5_000_000_000_000_000)),
                        39_643 => assert_eq!(amount.to_u64(), Ok(18_080)),
                        39_709 | 39_733 => assert_eq!(amount.to_u64(), Ok(0)),
                        39_714 | 39_865 => assert_eq!(amount.to_u64(), Ok(5_000_000_000_000_000)),
                        39_729 => assert_eq!(amount.to_u64(), Ok(20_000)),
                        39_734 => assert_eq!(amount.to_u64(), Ok(40_000)),
                        39_872 => assert_eq!(amount.to_u64(), Ok(1_000_000_000_000)),
                        39_924 => assert_eq!(amount.to_u64(), Ok(400_000)),
                        39_925 => assert_eq!(amount.to_u64(), Ok(1_000_000_517_000)),
                        40_033 => assert_eq!(amount.to_u64(), Ok(5_000_000_000_017_940)),
                        40_149 | 40_170 | 40_187 | 40_194 => {
                            assert_eq!(amount.to_u64(), Ok(5_000_000_000_000_000))
                        }
                        40_068 => assert_eq!(amount.to_u64(), Ok(17_870)),
                        40_882 => assert_eq!(amount.to_u64(), Ok(5_000_000_000_408_000)),
                        40_958 => assert_eq!(amount.to_u64(), Ok(4_000_000_000_000)),
                        41_097 => {
                            assert_eq!(gas_fees, 629);
                            assert_eq!(amount.to_u64(), Ok(1_712_140 + 629));
                        }
                        40_682 => {
                            // The call is cleared as the key closes the previous generation.
                            assert_eq!(gas_fees, 193);
                            assert_eq!(amount.to_u64(), Ok(9_573_553));
                        }
                        _ => {}
                    }
                    assert_eq!(BigInt::from(amount.to_u64().unwrap()), &fees + gas_fees);
                    closed += BigInt::from(amount.to_u64().unwrap());
                    gas_fees = 0;
                    assert!(trees.calls.root_hash().is_none());
                    // Check the current schedule separately from the delayed credit.
                    let source = keys[(earning - first_header) as usize].hash().unwrap();
                    let earned_fees = history[&source].fees.as_ref().unwrap().to_u64().unwrap();
                    let award = &effect.reward().unwrap().distribution;
                    if let Some(accounts) = payees {
                        // A single account can receive both fee shares and the subsidy.
                        payment_bytes.extend_from_slice(&k.common.height.to_be_bytes());
                        for (i, (key, before)) in accounts.iter().enumerate() {
                            let after = trees.accounts.lookup(*key).unwrap().unwrap();
                            let mut expected = before.balance().clone();
                            if i == 0 {
                                expected = expected.add(&award.first);
                            }
                            if i + 1 == accounts.len() {
                                expected = expected.add(&award.second);
                            }
                            assert_eq!(after.balance(), &expected);
                            assert_eq!(after.nonce(), before.nonce());
                            payment_bytes.extend_from_slice(&key.0);
                            payment_bytes.extend_from_slice(&before.serialize().unwrap());
                            payment_bytes.extend_from_slice(&after.serialize().unwrap());
                        }
                    }
                    let subsidy = |height| {
                        let ae = if height < 32_993 {
                            435u64
                        } else if height < 33_612 {
                            434
                        } else if height < 34_231 {
                            433
                        } else if height < 34_847 {
                            432
                        } else if height < 35_463 {
                            431
                        } else if height < 36_077 {
                            430
                        } else if height < 36_691 {
                            429
                        } else if height < 37_303 {
                            428
                        } else if height < 37_915 {
                            427
                        } else if height < 38_525 {
                            426
                        } else if height < 39_135 {
                            425
                        } else if height < 39_745 {
                            424
                        } else if height < 40_354 {
                            423
                        } else if height < 40_962 {
                            422
                        } else if height < 41_570 {
                            421
                        } else {
                            420
                        };
                        ae_types::Unsigned::from(ae).mul_u64(1_000_000_000_000_000_000)
                    };
                    assert_eq!(award.first.to_u64(), Ok(earned_fees * 2 / 5));
                    assert_eq!(
                        award.second,
                        subsidy(earning)
                            .add(&ae_types::Unsigned::from(earned_fees - earned_fees * 2 / 5))
                    );
                    assert_eq!(
                        ae_protocol::coinbase::mining_reward(&k.common.height.into()),
                        subsidy(k.common.height)
                    );
                    reward_changes += usize::from(subsidy(earning) != subsidy(k.common.height));
                    if matches!(
                        start_height,
                        38_988
                            | 39_168
                            | 39_348
                            | 39_528
                            | 39_708
                            | 39_888
                            | 40_068
                            | 40_248
                            | 40_428
                            | 40_608
                            | 40_788
                            | 40_968
                            | 41_148
                            | 41_328
                            | 41_508
                            | 41_688
                    ) {
                        let first = award.first.to_u64().unwrap();
                        let prior = &keys[(earning - first_header - 1) as usize];
                        let distinct = prior.beneficiary != history[&source].header.beneficiary;
                        match k.common.height {
                            41_703 => {
                                assert_eq!(
                                    (earning, earned_fees, distinct),
                                    (41_523, 63_504_000_000, true)
                                );
                                assert_eq!(
                                    (first, earned_fees - first),
                                    (25_401_600_000, 38_102_400_000)
                                );
                            }
                            41_725 => {
                                assert_eq!(
                                    (earning, earned_fees, distinct),
                                    (41_545, 5_000_000_000_000_000, false)
                                );
                                assert_eq!(
                                    (first, earned_fees - first),
                                    (2_000_000_000_000_000, 3_000_000_000_000_000)
                                );
                            }
                            41_749..=41_751 => {
                                // The first reduced reward is credited 180 keys after it was scheduled.
                                assert_eq!(
                                    subsidy(earning) == subsidy(k.common.height),
                                    k.common.height >= 41_750
                                );
                            }
                            41_545 => {
                                assert_eq!(
                                    (earning, earned_fees, distinct),
                                    (41_365, 1_000_000_912_000, true)
                                );
                                assert_eq!(
                                    (first, earned_fees - first),
                                    (400_000_364_800, 600_000_547_200)
                                );
                            }
                            41_579 => {
                                assert_eq!(
                                    (earning, earned_fees, distinct),
                                    (41_399, 1_000_000_017_870, true)
                                );
                                assert_eq!(
                                    (first, earned_fees - first),
                                    (400_000_007_148, 600_000_010_722)
                                );
                            }
                            41_664 | 41_665 => {
                                assert_eq!(earned_fees, 5_000_000_000_000_000);
                                assert_eq!(distinct, k.common.height == 41_665);
                                assert_eq!(
                                    (first, earned_fees - first),
                                    (2_000_000_000_000_000, 3_000_000_000_000_000)
                                );
                            }
                            41_333 => {
                                assert_eq!(
                                    (earning, earned_fees, distinct),
                                    (41_153, 3 * 16_680, true)
                                );
                                assert_eq!((first, earned_fees - first), (20_016, 30_024));
                            }
                            41_498 | 41_499 | 41_501 => {
                                assert_eq!(earned_fees, 40_000);
                                assert_eq!(distinct, k.common.height == 41_501);
                                assert_eq!((first, earned_fees - first), (16_000, 24_000));
                            }
                            41_161 => {
                                assert_eq!(
                                    (earning, earned_fees, distinct),
                                    (40_981, 1_000_000_000_000, false)
                                );
                                assert_eq!(
                                    (first, earned_fees - first),
                                    (400_000_000_000, 600_000_000_000)
                                );
                            }
                            41_277 => {
                                assert_eq!(
                                    (earning, earned_fees, distinct),
                                    (41_097, 1_712_140 + 629, false)
                                );
                                assert_eq!((first, earned_fees - first), (685_107, 1_027_662));
                            }
                            41_062 => {
                                assert_eq!(
                                    (earning, earned_fees, distinct),
                                    (40_882, 5_000_000_000_408_000, true)
                                );
                                assert_eq!(
                                    (first, earned_fees - first),
                                    (2_000_000_000_163_200, 3_000_000_000_244_800)
                                );
                            }
                            41_138 => {
                                assert_eq!(
                                    (earning, earned_fees, distinct),
                                    (40_958, 4_000_000_000_000, true)
                                );
                                assert_eq!(
                                    (first, earned_fees - first),
                                    (1_600_000_000_000, 2_400_000_000_000)
                                );
                            }
                            41_141..=41_148 => {
                                // The lower subsidy reaches the beneficiary 180 keys after it is scheduled.
                                assert_eq!(
                                    subsidy(earning) == subsidy(k.common.height),
                                    k.common.height >= 41_142
                                );
                            }
                            40_862 => {
                                // The prior creation fee and its execution gas mature together.
                                assert_eq!(
                                    (earning, earned_fees, distinct),
                                    (40_682, 9_573_360 + 193, true)
                                );
                                assert_eq!((first, earned_fees - first), (3_829_421, 5_744_132));
                            }
                            40_961..=40_968 => {
                                // The subsidy paid here is still the rate at the earning height.
                                assert_eq!(subsidy(earning), subsidy(40_961));
                                assert_eq!(
                                    subsidy(earning) != subsidy(k.common.height),
                                    k.common.height >= 40_962
                                );
                            }
                            40_647 | 40_680 | 40_703 => {
                                assert!(!distinct);
                                assert_eq!(
                                    earned_fees,
                                    match k.common.height {
                                        40_647 => 1_000_000_000_006_660_350,
                                        40_680 => 5_000_000_000_060_000,
                                        _ => 5_000_000_000_000_000,
                                    }
                                );
                            }
                            40_533 | 40_534 => {
                                // The lower subsidy first earned at 40,354 is paid 180 keys later.
                                assert_eq!(earned_fees, 0);
                                assert_eq!(
                                    award.second == subsidy(k.common.height),
                                    k.common.height == 40_534
                                );
                            }
                            40_280 => assert_eq!(
                                (earning, earned_fees, first, distinct),
                                (40_100, 58_963, 23_585, true)
                            ),
                            40_329 | 40_350 | 40_367 | 40_374 => {
                                assert_eq!(earned_fees, 5_000_000_000_000_000);
                                assert_eq!(distinct, k.common.height == 40_329);
                            }
                            40_353 | 40_354 => {
                                assert_eq!(earned_fees, 0);
                                assert_eq!(
                                    award.second,
                                    ae_types::Unsigned::from(423u64)
                                        .mul_u64(1_000_000_000_000_000_000)
                                );
                                assert_eq!(
                                    award.second == subsidy(k.common.height),
                                    k.common.height == 40_353
                                );
                            }
                            39_894 => assert_eq!(
                                (earning, earned_fees, distinct),
                                (39_714, 5_000_000_000_000_000, true)
                            ),
                            40_045 => assert_eq!(
                                (earning, earned_fees, distinct),
                                (39_865, 5_000_000_000_000_000, false)
                            ),
                            40_052 => assert_eq!(
                                (earning, earned_fees, distinct),
                                (39_872, 1_000_000_000_000, false)
                            ),
                            40_105 => assert_eq!(
                                (earning, earned_fees, distinct),
                                (39_925, 1_000_000_517_000, false)
                            ),
                            40_213 => assert_eq!(
                                (earning, earned_fees, distinct),
                                (40_033, 5_000_000_000_017_940, true)
                            ),
                            39_924 | 39_925 => {
                                // The lower subsidy first reaches a beneficiary 180 keys
                                // after the schedule changed. Both source blocks were fee-free.
                                assert_eq!(earned_fees, 0);
                                assert_eq!(
                                    award.second == subsidy(k.common.height),
                                    k.common.height == 39_925
                                );
                            }
                            39_717 => assert_eq!(
                                (earning, earned_fees, distinct),
                                (39_537, 5_000_000_000_000_000, true)
                            ),
                            39_814 => assert_eq!(
                                (earning, earned_fees, distinct),
                                (39_634, 5_000_000_000_000_000, false)
                            ),
                            39_744 | 39_745 => {
                                // Only the current schedule changes here. Both credits
                                // were earned 180 key blocks earlier, without any fees.
                                assert_eq!(earned_fees, 0);
                                assert_eq!(
                                    award.second,
                                    ae_types::Unsigned::from(424u64)
                                        .mul_u64(1_000_000_000_000_000_000)
                                );
                                assert_eq!(
                                    award.second == subsidy(k.common.height),
                                    k.common.height == 39_744
                                );
                            }
                            // 39,634 pays two beneficiaries from 39,454 while closing
                            // a much larger fee for a later award.
                            39_634 => assert_eq!(
                                (earning, earned_fees, distinct),
                                (39_454, 1_000_000_678_080, true)
                            ),
                            39_643 => assert_eq!(
                                (earning, earned_fees, distinct),
                                (39_463, 5_000_000_000_000_000, false)
                            ),
                            39_706 => assert_eq!(
                                (earning, earned_fees, distinct),
                                (39_526, 1_000_000_100_000, false)
                            ),
                            _ => {}
                        }
                        delayed_fees[0] += earned_fees;
                        delayed_fees[1] += first;
                        delayed_fees[2] += earned_fees - first;
                        beneficiaries[0] += 1 + usize::from(distinct);
                        beneficiaries[1] += 1 + usize::from(distinct && first != 0);
                    }
                    match k.common.height {
                        // The first key closes an empty generation but pays the
                        // fees from 39,169. Three later keys show the reverse.
                        39_349 => {
                            assert_eq!(earning, 39_169);
                            assert_eq!(earned_fees, 2_660_640);
                            assert_eq!(award.first.to_u64(), Ok(1_064_256));
                        }
                        39_454 | 39_463 | 39_526 => {
                            assert_eq!(earned_fees, 0);
                            assert_eq!(award.first.to_u64(), Ok(0));
                        }
                        39_132 => assert_eq!(earned_fees, 5_000_000_002_474_870),
                        39_134 => assert_eq!(earned_fees, 5_733_000),
                        39_135 => {
                            // The current schedule falls to 424 AE. The fee-free
                            // generation earned 425 AE exactly 180 keys earlier.
                            assert_eq!(earning, 38_955);
                            assert_eq!(earned_fees, 0);
                            assert_eq!(award.first.to_u64(), Ok(0));
                            assert_eq!(
                                award.second,
                                ae_types::Unsigned::from(425u64).mul_u64(1_000_000_000_000_000_000)
                            );
                            assert_ne!(award.second, subsidy(k.common.height));
                        }
                        39_146 => assert_eq!(earned_fees, 1_000_001_149_080),
                        39_178 => assert_eq!(earned_fees, 5_000_000_000_018_080),
                        39_192 => assert_eq!(earned_fees, 1_000_000_000_000),
                        39_288 => assert_eq!(earned_fees, 5_000_000_000_000_000),
                        39_314 | 39_315 => {
                            // The earning height crosses 39,135. The scheduled
                            // subsidy at both payment heights is already 424 AE.
                            let (height, ae, first, second) = if k.common.height == 39_314 {
                                (39_134, 425u64, 56_000, 84_000u64)
                            } else {
                                (39_135, 424u64, 88_000, 132_000u64)
                            };
                            assert_eq!(earning, height);
                            assert_eq!(earned_fees, first + second);
                            let prior = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(prior.beneficiary, history[&source].header.beneficiary);
                            assert_eq!(award.first.to_u64(), Ok(first));
                            assert_eq!(
                                award.second,
                                ae_types::Unsigned::from(ae)
                                    .mul_u64(1_000_000_000_000_000_000)
                                    .add(&second.into())
                            );
                        }
                        36_855 => assert_eq!(earned_fees, 1_000_000_035_950),
                        37_715 | 37_716 => {
                            let (total, first, shared) = if k.common.height == 37_715 {
                                (5_000_000_000_080_000, 2_000_000_000_032_000, false)
                            } else {
                                (5_000_000_000_637_000, 2_000_000_000_254_800, true)
                            };
                            assert_eq!(earned_fees, total);
                            assert_eq!(award.first.to_u64(), Ok(first));
                            let prior = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(
                                prior.beneficiary == history[&source].header.beneficiary,
                                shared
                            );
                        }
                        37_482 | 37_483 => {
                            let (source_height, amount) = if k.common.height == 37_482 {
                                (37_302, 428u64)
                            } else {
                                (37_303, 427)
                            };
                            assert_eq!(earning, source_height);
                            assert_eq!(earned_fees, 0);
                            assert_eq!(award.first.to_u64(), Ok(0));
                            assert_eq!(
                                award.second,
                                ae_types::Unsigned::from(amount).mul_u64(1_000_000_000_000_000_000)
                            );
                        }
                        36_870 | 36_871 => {
                            assert_eq!(earned_fees, 0);
                            assert_eq!(earning, k.common.height - 180);
                            assert_eq!(
                                award.second,
                                ae_types::Unsigned::from(if k.common.height == 36_870 {
                                    429u64
                                } else {
                                    428
                                })
                                .mul_u64(1_000_000_000_000_000_000)
                            );
                        }
                        36_899 => assert_eq!(earned_fees, 5_000_000_000_000_000),
                        36_995 => assert_eq!(earned_fees, 5_000_000_000_017_000),
                        // Each closing fee total includes 193 gas paid for a creation.
                        33_199 => assert_eq!(earned_fees, 1_680_680 + 193),
                        33_208 => assert_eq!(earned_fees, 1_698_760 + 193),
                        // Two 10^12 fees matured together, then another five keys later.
                        33_385 => assert_eq!(earned_fees, 2_000_000_740_000),
                        33_390 => assert_eq!(earned_fees, 1_000_000_857_000),
                        // The creation and two calls from the preceding window mature here.
                        33_593 => assert_eq!(earned_fees, 1_835_200 + 951),
                        33_594 => assert_eq!(earned_fees, 4_066_760 + 21_586 + 1_353),
                        33_684 => assert_eq!(earned_fees, 5_000_000_003_897_270),
                        33_690 => assert_eq!(earned_fees, 1_000_002_501_660),
                        // A generation pays for the gas actually consumed 180 keys earlier.
                        34_535 => assert_eq!(earned_fees, 1_655_760 + 193),
                        34_603 => assert_eq!(earned_fees, 1_000_000_000_000),
                        34_677 | 34_710 | 34_839 | 34_843 => {
                            let (total, shared) = match k.common.height {
                                34_677 => (70_256, true),
                                34_710 => (5_000_000_000_000_000, false),
                                34_839 => (2_000_000_000_000, true),
                                _ => (2_000_000_000_000 + 1_450_080, false),
                            };
                            assert_eq!(earned_fees, total);
                            let prior = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(
                                prior.beneficiary == history[&source].header.beneficiary,
                                shared
                            );
                        }
                        34_637 => assert_eq!(earned_fees, 1_677_400 + 193),
                        34_849 | 34_950 | 34_972 => {
                            let (amount, merged) = match k.common.height {
                                34_849 => (1_000_000_000_000, false),
                                34_950 => (5_000_000_000_000_000, false),
                                _ => (1_000_000_017_870, true),
                            };
                            assert_eq!(earned_fees, amount);
                            assert_eq!(
                                keys[(earning - first_header - 1) as usize].beneficiary
                                    == history[&source].header.beneficiary,
                                merged
                            );
                        }
                        35_031 | 35_032 | 35_035 => {
                            // Creation and call charges mature with the gas actually consumed.
                            let (total, shared) = match k.common.height {
                                35_031 => (1_677_360 + 193, true),
                                35_032 => (1_677_360 + 193 + 2_033_380 + 192, true),
                                _ => (5_000_000_000_000_000 + 1_677_360 + 193, false),
                            };
                            assert_eq!(earned_fees, total);
                            let prior = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(
                                prior.beneficiary == history[&source].header.beneficiary,
                                shared
                            );
                        }
                        36_357 | 36_388 | 36_404 | 36_406 | 36_481 | 36_669 | 36_751 | 36_755
                        | 36_756 => {
                            let (amount, shared) = match k.common.height {
                                36_357 => (5_000_000_000_017_870u64, true),
                                // The creation and call at 36,207 used 193 and 192 gas respectively.
                                36_388 => (6_151_740 + 193 + 192, true),
                                36_404 => (1_000_000_159_900, true),
                                36_481 => (5_000_000_000_000_000, true),
                                36_669 => (80_000, false),
                                36_751 => (5_000_000_000_640_260, false),
                                36_755 => (5_000_000_000_913_160, true),
                                36_756 => (1_000_000_277_000, true),
                                _ => (5_000_000_000_000_000, false),
                            };
                            assert_eq!(earned_fees, amount);
                            let prior = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(
                                prior.beneficiary == history[&source].header.beneficiary,
                                shared
                            );
                        }
                        36_277 | 36_278 => {
                            assert_eq!(
                                earned_fees,
                                if k.common.height == 36_277 {
                                    5_000_000_001_673_870u64
                                } else {
                                    5_001_000_002_143_320
                                }
                            );
                            let prior = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(prior.beneficiary, history[&source].header.beneficiary);
                        }
                        35_972 | 35_987 | 36_003 | 36_040 | 36_053 | 36_081 => {
                            let expected = match k.common.height {
                                35_972 | 35_987 => 5_000_000_000_000_000u64,
                                36_003 => 5_000_000_000_100_000,
                                36_040 => 1_000_000_040_000,
                                // Both calls consumed 3,240 gas. Only the first pays a single beneficiary.
                                _ => 2_036_620 + 3_240,
                            };
                            assert_eq!(earned_fees, expected);
                            let prior = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(
                                prior.beneficiary == history[&source].header.beneficiary,
                                matches!(k.common.height, 35_987 | 36_040 | 36_053)
                            );
                        }
                        35_751 | 35_790 | 35_793 | 35_796 | 35_855 => {
                            let expected = match k.common.height {
                                35_751 | 35_855 => 5_000_000_000_000_000u64,
                                35_790 => 1_000_001_578_160,
                                35_793 => 1_000_001_587_000,
                                _ => 1_000_000_640_000,
                            };
                            assert_eq!(earned_fees, expected);
                            let prior = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(
                                prior.beneficiary == history[&source].header.beneficiary,
                                k.common.height != 35_790
                            );
                        }
                        35_415 | 35_441 | 35_471 | 35_575 | 35_598 => {
                            let total = match k.common.height {
                                35_415 => 5_000_000_000_000_000u64,
                                35_441 => 1_000_000_000_000,
                                // Two large fees mature under the same beneficiary alongside three ordinary payments.
                                35_471 => 10_000_000_000_053_160,
                                // The call pays for consumed gas at 35,575. Channel funding matures separately.
                                35_575 => 2_036_620 + 3_240,
                                _ => 20_000,
                            };
                            assert_eq!(earned_fees, total);
                            let prior = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(
                                prior.beneficiary == history[&source].header.beneficiary,
                                matches!(k.common.height, 35_471 | 35_575)
                            );
                        }
                        35_358 | 35_364 | 35_368 | 35_372 => {
                            let (total, merged) = match k.common.height {
                                35_358 => (1_000_000_462_000u64, true),
                                35_364 => (5_000_000_001_574_080, false),
                                35_368 => (5_000_000_000_000_000, true),
                                _ => (2_000_000_000_000, true),
                            };
                            assert_eq!(earned_fees, total);
                            let prior = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(
                                prior.beneficiary == history[&source].header.beneficiary,
                                merged
                            );
                        }
                        35_026..=35_028 => {
                            assert_eq!(earned_fees, 0);
                            assert_eq!(
                                award.second,
                                ae_types::Unsigned::from(if k.common.height == 35_026 {
                                    432u64
                                } else {
                                    431u64
                                })
                                .mul_u64(1_000_000_000_000_000_000)
                            );
                        }
                        34_640 => assert_eq!(earned_fees, 165_977),
                        34_649 => assert_eq!(earned_fees, 1_776_380 + 3_979),
                        34_651 | 34_652 => assert_eq!(earned_fees, 2_036_620 + 3_240),
                        34_665 => assert_eq!(earned_fees, 1_793_380 + 3_979),
                        34_320 => assert_eq!(earned_fees, 5_000_000_000_000_000),
                        34_349 | 34_351 | 34_359 | 34_453 => {
                            let total = match k.common.height {
                                34_349 => 2_000_002_205_000,
                                34_351 => 5_000_000_003_924_080,
                                34_359 => 2_000_002_631_000,
                                _ => 5_000_000_000_170_000,
                            };
                            assert_eq!(earned_fees, total);
                            let predecessor = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(
                                predecessor.beneficiary == history[&source].header.beneficiary,
                                matches!(k.common.height, 34_351 | 34_359)
                            );
                        }
                        33_822 => assert_eq!(earned_fees, 5_000_000_000_000_000),
                        33_866 => assert_eq!(earned_fees, 1_000_000_693_000),
                        33_867 => assert_eq!(earned_fees, 1_000_002_016_000),
                        33_884 => {
                            // Three large fees and 55 ordinary spends matured together.
                            assert_eq!(earned_fees, 5_002_000_000_000_000 + 1_100_000);
                            assert_eq!(award.first.to_u64(), Ok(2_000_800_000_440_000));
                            let predecessor = &keys[(earning - first_header - 1) as usize];
                            assert_ne!(
                                predecessor.beneficiary,
                                history[&source].header.beneficiary
                            );
                        }
                        33_975 => {
                            // The exceptional fee matured with 270 ordinary sibling payments.
                            assert_eq!(earned_fees, 5_000_000_000_000_000 + 5_232_340);
                            assert_eq!(award.first.to_u64(), Ok(2_000_000_002_092_936));
                            let predecessor = &keys[(earning - first_header - 1) as usize];
                            assert_ne!(
                                predecessor.beneficiary,
                                history[&source].header.beneficiary
                            );
                        }
                        34_011 | 34_014 | 34_015 | 34_033 | 34_035 | 34_121 => {
                            // Rounding belongs to the second share, even when both shares
                            // eventually credit the same account.
                            let expected = match k.common.height {
                                34_011 => 8_309_734,
                                34_014 => 4_189_464,
                                34_015 => 998_818,
                                34_033 => 3_767_800 + 193,
                                34_035 => 2_856_640 + 193,
                                34_121 => 1_677_400 + 193,
                                _ => unreachable!(),
                            };
                            assert_eq!(earned_fees, expected);
                            assert_ne!(earned_fees % 5, 0);
                            let first = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(
                                first.beneficiary == history[&source].header.beneficiary,
                                k.common.height >= 34_033
                            );
                        }
                        33_494 => {
                            // These three fees mature together. Both shares go to one beneficiary.
                            assert_eq!(earned_fees, 17_000 + 5_000_000_000_000_000 + 17_870);
                            assert_eq!(award.first.to_u64(), Ok(2_000_000_000_013_948));
                            let predecessor = &keys[(earning - first_header - 1) as usize];
                            assert_eq!(
                                predecessor.beneficiary,
                                history[&source].header.beneficiary
                            );
                        }
                        _ => {}
                    }
                    fees = BigInt::ZERO;
                    history.insert(
                        effect.hash(),
                        rewards::Record {
                            header: k.clone(),
                            fees: Some(amount),
                            reported_fraud: Some(false),
                        },
                    );
                    keys.push(k.clone());
                }
                Block::Micro(m) => {
                    let height = m.header.common.height;
                    let gas = u64::try_from(ae_chain::admission::gas(m).unwrap()).unwrap();
                    let limit =
                        u64::try_from(rules.admission.configured_gas_limit.clone()).unwrap();
                    assert!(gas <= limit);
                    gas_total += gas;
                    if matches!(height, 34_470 | 34_471) {
                        assert_eq!((gas, m.transactions.len()), (2_036_540, 1));
                    }
                    peak = peak.max((gas, height, m.transactions.len()));
                    let mut expiry = Vec::new();
                    let mut charged = 0u64;
                    let mut sole_sender = None;
                    let mut self_count = 0;
                    for signed_tx in &m.transactions {
                        if let ae_tx::TransactionLeaf::Spend(spend) = signed_tx.transaction().leaf()
                            && spend.recipient()
                                == ae_types::Id::new(ae_types::IdTag::Account, spend.sender().0)
                        {
                            payments.count += 1;
                            if *sole_sender.get_or_insert(spend.sender()) == spend.sender() {
                                self_count += 1;
                            }
                        }
                        let tx = signed_tx.transaction().view();
                        let ttl = tx.ttl().map_or(0, |v| v.to_u64().unwrap());
                        assert!(ttl == 0 || ttl >= height);
                        finite += usize::from(ttl != 0);
                        wide += usize::from(ttl == (1u64 << 53) - 1);
                        expiry.push(ttl);
                        charged += tx.declared_deep_fee().to_u64().unwrap();
                    }
                    let spend_only = (33_948..34_308).contains(&height);
                    let mut expected_events = Vec::new();
                    if detailed
                        || (fixtures.len() == 1
                            && (spend_only || (34_488..36_648).contains(&height)))
                    {
                        // Compare the original node's state after every signed transaction.
                        // The expiry roots are not committed by the header's aggregate hash.
                        let ctx =
                            ae_execution::Context::transaction(height, ae_protocol::Protocol::Roma);
                        let mut partial = trees.clone();
                        let mut running = fees.clone();
                        for signed in &m.transactions {
                            let mut relocation = None;
                            if matches!(
                                start_height,
                                37_368
                                    | 37_908
                                    | 38_088
                                    | 38_268
                                    | 38_448
                                    | 38_628
                                    | 38_808
                                    | 38_988
                                    | 39_168
                                    | 39_348
                                    | 39_528
                                    | 39_708
                                    | 39_888
                                    | 40_068
                                    | 40_248
                                    | 40_428
                                    | 40_608
                                    | 40_788
                                    | 41_148
                                    | 41_328
                                    | 41_508
                                    | 41_688
                            ) && let ae_tx::TransactionLeaf::Name(tx) =
                                signed.transaction().leaf()
                            {
                                use ae_state::names::hashing::{commitment_hash, name_hash};
                                use ae_tx::NameOperation;
                                if start_height == 39_708 {
                                    let (expected, nonce) = match tx.operation() {
                                        NameOperation::Preclaim { .. } => (39_728, 3_273),
                                        NameOperation::Claim { .. } => (39_733, 3_274),
                                        NameOperation::Update { .. } => (39_733, 3_275),
                                        _ => panic!("unexpected name transaction at {height}"),
                                    };
                                    assert_eq!(
                                        hex::encode(tx.account().0),
                                        "338f92f271c8a85b4de2a792ba4f620053cc422a39b73558cd6e574b4cc59c40"
                                    );
                                    assert_eq!(
                                        (height, tx.nonce().to_u64()),
                                        (expected, Ok(nonce))
                                    );
                                    assert_eq!(
                                        partial.oracles.cache_root_hash().is_none(),
                                        height == 39_733
                                    );
                                }
                                if start_height == 39_888 {
                                    let (expected, nonce) = match tx.operation() {
                                        NameOperation::Preclaim { .. } => (40_002, 3_279),
                                        NameOperation::Claim { .. } => (40_003, 3_280),
                                        NameOperation::Update { .. } => (40_003, 3_281),
                                        _ => panic!("unexpected name transaction at {height}"),
                                    };
                                    assert_eq!(
                                        hex::encode(tx.account().0),
                                        "c45f435568e8dd8884714a37f72d16f8ee5a65409e1948d77eaa1edcf397fab7"
                                    );
                                    assert_eq!(
                                        (height, tx.nonce().to_u64()),
                                        (expected, Ok(nonce))
                                    );
                                    assert!(partial.oracles.cache_root_hash().is_none());
                                }
                                match tx.operation() {
                                    NameOperation::Preclaim { commitment } => {
                                        assert!(
                                            commitments.insert(*commitment, tx.account()).is_none()
                                        );
                                    }
                                    NameOperation::Claim {
                                        name,
                                        salt,
                                        name_fee,
                                    } => {
                                        assert!(name_fee.is_none());
                                        let id = commitment_hash(name, salt).unwrap().0;
                                        if let Some(owner) = commitments.remove(&id) {
                                            assert_eq!(owner, tx.account());
                                        } else {
                                            // Claims can consume commitments from the preceding
                                            // window. Check the stored owner in either replay.
                                            assert!(matches!(start_height, 39_168 | 39_528));
                                            let entry =
                                                partial.names.commitment(id).unwrap().unwrap();
                                            assert_eq!(entry.owner.value, tx.account().0);
                                            let created = entry.created.to_u64().unwrap();
                                            assert_eq!(
                                                entry.expires_by.to_u64(),
                                                Ok(created + 300)
                                            );
                                            inherited.push((created, height));
                                            if index > 0 {
                                                assert_eq!(carried.remove(&id), Some(tx.account()));
                                            }
                                        }
                                        assert!(claimed.insert(name_hash(name).0));
                                    }
                                    NameOperation::Update { name, .. } => {
                                        if matches!(
                                            height,
                                            38_548 | 38_720..=38_744 | 38_956 | 40_190 | 40_370
                                        ) || (height == 40_500 && tx.account() == operator)
                                        {
                                            assert!(!claimed.contains(name));
                                            assert_eq!(
                                                hex::encode(name),
                                                "bc98ebdee4f45a484bbeedd02fb69bd98690db23582882da9c64d1f242e666f8"
                                            );
                                        } else if start_height == 41_688 {
                                            // All 347 names were registered before this window.
                                            // Repeated updates still have to use the stored owner.
                                            assert!(!claimed.contains(name));
                                            let prior = partial.names.name(*name).unwrap().unwrap();
                                            assert_eq!(prior.status, b"claimed");
                                            assert_eq!(prior.owner.value, tx.account().0);
                                            assert!(prior.expires_by.to_u64().unwrap() >= height);
                                        } else {
                                            assert!(claimed.contains(name));
                                        }
                                    }
                                    NameOperation::Transfer { name, recipient } => {
                                        assert_eq!(height, 38_227);
                                        assert!(pointer_updates.names.contains(name));
                                        assert_eq!(recipient.tag, ae_types::IdTag::Account);
                                        let previous = partial.names.name(*name).unwrap().unwrap();
                                        assert_eq!(previous.owner.value, tx.account().0);
                                        assert_ne!(previous.owner, *recipient);
                                        let before =
                                            partial.accounts.lookup(tx.account()).unwrap().unwrap();
                                        relocation = Some((
                                            tx,
                                            previous,
                                            *recipient,
                                            before,
                                            partial.names.cache_root_hash(),
                                        ));
                                    }
                                    other => panic!("unexpected name operation {other:?}"),
                                }
                            }
                            let transfer = match signed.transaction().leaf() {
                                ae_tx::TransactionLeaf::Spend(spend)
                                    if spend_only || height >= 36_468 =>
                                {
                                    let key = spend.sender();
                                    let before = partial.accounts.lookup(key).unwrap().unwrap();
                                    assert_eq!(spend.recipient().tag, ae_types::IdTag::Account);
                                    let recipient = AccountPublicKey(spend.recipient().value);
                                    let receiver = partial.accounts.lookup(recipient).unwrap();

                                    if !spend_only && recipient == key {
                                        // Transfers to self use the ordinary nonce and fee path.
                                        // Only the fee should be debited, regardless of the amount.
                                        let expected = match height {
                                            37_235 => (1_000_000_000_000_000_000, 17_000, 2),
                                            41_549 => {
                                                assert_eq!(key, operator);
                                                (20_000, 16_760, 18_539)
                                            }
                                            37_276 => (10_000_000_000_000_000, 17_870, 19),
                                            37_985 => {
                                                assert_eq!(key, operator);
                                                let nonce = spend.nonce().to_u64().unwrap();
                                                assert!((18_490..=18_493).contains(&nonce));
                                                (
                                                    20_000,
                                                    if nonce == 18_490 { 22_000 } else { 30_000 },
                                                    nonce,
                                                )
                                            }
                                            39_155..=39_157
                                            | 39_165..=39_275
                                            | 40_590
                                            | 40_596..=40_597 => {
                                                assert_eq!(
                                                    hex::encode(key.0),
                                                    "91138c7fe2a046d08f4d465d64b23fa65225aa24b768781445b654cbb8124377"
                                                );
                                                let fee = spend.fee().to_u64().unwrap();
                                                let slot = match fee {
                                                    19_360 => 0,
                                                    19_380 => 1,
                                                    19_400 => 2,
                                                    19_420 => 3,
                                                    19_440 => 4,
                                                    other => panic!(
                                                        "unexpected self-payment fee {other}"
                                                    ),
                                                };
                                                self_fees[slot] += 1;
                                                let expected_nonce = self_nonce;
                                                self_nonce += 1;
                                                (20_000, fee, expected_nonce)
                                            }
                                            39_624 => {
                                                assert_eq!(
                                                    hex::encode(key.0),
                                                    "b3371c81c4843ea13d3bd9b9929fed8ed818443b528643b4c8913e1b3f4ce2ac"
                                                );
                                                (1_000_000_000_000_000_000, 17_940, 7)
                                            }
                                            _ => panic!("unexpected self-payment at {height}"),
                                        };
                                        assert_eq!(
                                            (
                                                spend.amount().to_u64().unwrap(),
                                                spend.fee().to_u64().unwrap(),
                                                spend.nonce().to_u64().unwrap()
                                            ),
                                            expected
                                        );
                                    }
                                    Some((spend, key, before, recipient, receiver))
                                }
                                _ => {
                                    assert!(!spend_only);
                                    None
                                }
                            };
                            let funding = if matches!(height,35_748..36_108 | 36_288..36_648 | 38_281)
                                && let ae_tx::TransactionLeaf::Channel(tx) =
                                    signed.transaction().leaf()
                            {
                                assert_eq!(signed.signatures().len(), 2);
                                assert_eq!(tx.nonce().to_u64(), Ok(next_channel_nonce));
                                let initiator = tx.origin().unwrap();
                                Some((
                                    initiator,
                                    partial.accounts.lookup(initiator).unwrap().unwrap(),
                                    partial.accounts.lookup(operator).unwrap().unwrap(),
                                ))
                            } else {
                                None
                            };
                            let update = if matches!(height,35_568..35_748 | 36_288..37_548 | 37_908..41_868)
                                && let ae_tx::TransactionLeaf::Name(tx) =
                                    signed.transaction().leaf()
                                && let ae_tx::NameOperation::Update {
                                    name,
                                    pointers,
                                    client_ttl,
                                    name_ttl,
                                } = tx.operation()
                            {
                                let owner = partial.accounts.lookup(tx.account()).unwrap().unwrap();
                                let prior = partial.names.name(*name).unwrap().unwrap();
                                Some((
                                    tx,
                                    *name,
                                    pointers,
                                    owner,
                                    prior,
                                    client_ttl,
                                    name_ttl,
                                    partial.names.cache_root_hash(),
                                ))
                            } else {
                                None
                            };
                            let oracle_balance = if start_height == 37_548
                                && matches!(
                                    signed.transaction().leaf(),
                                    ae_tx::TransactionLeaf::Oracle(_)
                                ) {
                                Some(
                                    partial
                                        .accounts
                                        .lookup(operator)
                                        .unwrap()
                                        .unwrap()
                                        .balance()
                                        .clone(),
                                )
                            } else {
                                None
                            };
                            let tx = transactions::batch::apply_micro(
                                std::slice::from_ref(signed),
                                &mut partial,
                                &ctx,
                                &config,
                                limit.into(),
                                running,
                            )
                            .unwrap();
                            assert_eq!(tx.transactions.accepted.len(), 1);
                            if let Some((transfer, mut expected, recipient, before, index)) =
                                relocation
                            {
                                let after = partial
                                    .accounts
                                    .lookup(transfer.account())
                                    .unwrap()
                                    .unwrap();
                                assert_eq!(before.nonce().to_u64(), Ok(4));
                                assert_eq!(after.nonce(), transfer.nonce());
                                assert_eq!(transfer.nonce().to_u64(), Ok(5));
                                assert_eq!(transfer.fee().to_u64(), Ok(17_320));
                                assert_eq!(after.balance().add(transfer.fee()), *before.balance());
                                // The preceding update in this microblock installed the pointer.
                                // Transfer changes only the owner and keeps the same expiry key.
                                expected.owner = recipient;
                                assert_eq!(
                                    partial.names.name(expected.hash).unwrap().as_ref(),
                                    Some(&expected)
                                );
                                assert_eq!(partial.names.cache_root_hash(), index);
                                assert!(transferred_name.replace(expected).is_none());
                            }
                            if let Some(before) = oracle_balance {
                                check_self_query_step(&partial, operator, height, before);
                                if height == 37_721 {
                                    let saved =
                                        (partial.roots(), partial.oracles.cache_root_hash());
                                    let Err(err) = transactions::batch::apply_micro(
                                        std::slice::from_ref(signed),
                                        &mut partial,
                                        &ctx,
                                        &config,
                                        limit.into(),
                                        tx.fees.clone(),
                                    ) else {
                                        panic!("accepted a second response")
                                    };
                                    let transactions::batch::Failure::Transaction(cause) =
                                        err.failure
                                    else {
                                        panic!("unexpected batch error")
                                    };
                                    assert_eq!(
                                        transactions::reasons::transaction(&cause).unwrap().tag,
                                        "oracle_closed_for_response"
                                    );
                                    assert_eq!(
                                        (partial.roots(), partial.oracles.cache_root_hash()),
                                        saved
                                    );
                                }
                            }
                            if let Some((initiator, first, second)) = funding {
                                let a = partial.accounts.lookup(initiator).unwrap().unwrap();
                                let b = partial.accounts.lookup(operator).unwrap().unwrap();
                                assert_eq!(a.nonce().to_u64(), Ok(next_channel_nonce));
                                assert_eq!(b.nonce(), second.nonce());
                                let channel = check_roma_channel(
                                    &partial,
                                    initiator,
                                    operator,
                                    next_channel_nonce,
                                );
                                assert_eq!(
                                    a.balance()
                                        .add(&channel.initiator_amount)
                                        .add(&20_000u64.into()),
                                    *first.balance()
                                );
                                assert_eq!(
                                    b.balance().add(&channel.responder_amount),
                                    *second.balance()
                                );
                                if height == 38_281 {
                                    // The registered oracle is the responder. Its deposit must
                                    // debit only the balance, leaving its nonce and registration intact.
                                    assert_eq!(first.nonce().to_u64(), Ok(111));
                                    assert_eq!(b.nonce().to_u64(), Ok(18_510));
                                    assert_eq!(partial.roots().oracles, old_registry);
                                    assert_eq!(partial.oracles.cache_root_hash(), old_cache);
                                    assert_eq!(
                                        hex::encode(channel.id().value),
                                        "5c6b3e1a8c3f406c460c7955deb8dee01c31b1bced8bf248f585971048acc4a9"
                                    );
                                    assert_eq!(
                                        hex::encode(channel.serialize().unwrap()),
                                        "f8783a01a101947fda5e12d4bd42322437ffda972a4219a03fbbba7a1f9b303d2b959e5d80fea1018c2d0fabc6704c7abcda4f000eafee4009525d2ca9b0ed1b73dd65d305a8a9eb8301adb083011170829c4002c0a0bd732e4df5305f3a9e54b2ddada028c8fcbaac4a398383c959a6a2325e43f03601000100"
                                    );
                                }
                                channel_records.extend_from_slice(&channel.id().value);
                                channel_records.extend_from_slice(&channel.serialize().unwrap());
                                next_channel_nonce += 1;
                            }
                            if let Some((
                                update,
                                name,
                                pointers,
                                before,
                                prior,
                                client_ttl,
                                name_ttl,
                                index,
                            )) = update
                            {
                                let after =
                                    partial.accounts.lookup(update.account()).unwrap().unwrap();
                                assert_eq!(before.nonce().add(&1u64.into()), *after.nonce());
                                assert_eq!(after.nonce(), update.nonce());
                                assert_eq!(after.balance().add(update.fee()), *before.balance());
                                let current = partial.names.name(name).unwrap().unwrap();
                                assert_eq!(&current.pointers, pointers);
                                assert_eq!(&current.client_ttl, client_ttl);
                                assert_eq!(name_ttl.to_u64(), Ok(50_000));
                                assert_eq!(current.expires_by.to_u64(), Ok(height + 50_000));
                                let terms =
                                    (client_ttl.to_u64().unwrap(), update.fee().to_u64().unwrap());
                                if matches!(
                                    start_height,
                                    37_008
                                        | 37_188
                                        | 37_368
                                        | 37_908
                                        | 38_088
                                        | 38_268
                                        | 38_448
                                        | 38_628
                                        | 38_808
                                        | 38_988
                                        | 39_168
                                        | 39_348
                                        | 39_528
                                        | 39_708
                                        | 39_888
                                        | 40_068
                                        | 40_248
                                        | 40_428
                                        | 40_608
                                        | 40_788
                                        | 41_148
                                        | 41_328
                                        | 41_508
                                        | 41_688
                                ) {
                                    if start_height == 37_008 {
                                        assert!(matches!(
                                            terms,
                                            (36_000, 20_000) | (50_000, 30_000)
                                        ));
                                    } else if (38_720..=38_744).contains(&height) {
                                        assert_eq!(terms, (50_000, 30_000));
                                        assert_eq!(update.account(), operator);
                                        assert!(
                                            (18_512..=18_521)
                                                .contains(&update.nonce().to_u64().unwrap())
                                        );
                                        assert_eq!(prior.pointers.len(), 7);
                                        assert_eq!(current.pointers.len(), 7);
                                        assert_eq!(current.pointers[5].key, "创建".as_bytes());
                                        assert_eq!(current.pointers[6].key, b"account_pubkey");
                                        // Replacing pointers twice in a generation
                                        // changes the name but reuses its deadline.
                                        assert_ne!(prior, current);
                                        assert_eq!(
                                            prior.expires_by == current.expires_by,
                                            matches!(
                                                update.nonce().to_u64(),
                                                Ok(18_514 | 18_518 | 18_521)
                                            )
                                        );
                                    } else if matches!(
                                        start_height,
                                        38_988 | 39_168 | 39_348 | 39_528 | 39_708 | 39_888
                                    ) {
                                        assert_eq!(terms, (36_000, 20_000));
                                        assert_eq!(current.owner.value, update.account().0);
                                        assert_eq!(current.pointers.len(), 1);
                                        assert_eq!(current.pointers[0].key, b"account_pubkey");
                                        let ae_state::names::PointerValue::Id(target) =
                                            &current.pointers[0].value
                                        else {
                                            panic!("expected account pointer")
                                        };
                                        assert_ne!(*target, current.owner);
                                        assert_eq!(
                                            hex::encode(target.value),
                                            if height == 40_003 {
                                                "4c23b6b0c1f98f5acae2249339b6df51a5574f5c90aa977120a4ef4bfae63d38"
                                            } else if height == 39_733 {
                                                "8f9031bb030bcfde996f29b237b38feab1f3b8caf253758fc2590b58dab83c2e"
                                            } else if height == 39_581 {
                                                "e148e5a1b43e851df6803d00c7f9804047b876666ceab63c3f28d9da1f36b35c"
                                            } else {
                                                "2093c8fd97028c454f4d14e8488687385f9732da93255f4f35458d20a987c415"
                                            }
                                        );
                                        // Repeating the same update still pays its fee and
                                        // consumes a nonce, even when the name does not change.
                                        let repeated = match (
                                            height,
                                            update.nonce().to_u64().unwrap(),
                                        ) {
                                            (39_519, 3_266) => {
                                                hex::encode(update.account().0)
                                                    == "9a4ef7bf62e4100e1f14b9975e57f305d0553253464a74697e9c4239df63d448"
                                            }
                                            (39_524, 3_284) => {
                                                hex::encode(update.account().0)
                                                    == "66a51dc7afd17fb5a170ca23af753a04c0e9904eeb3b6cb02d57d725cdff521c"
                                            }
                                            (39_526, 3_289) => {
                                                hex::encode(update.account().0)
                                                    == "9ddd56ed9fac280d98789248ad011715385314497640aa82e49dc6cb032af866"
                                            }
                                            // Two accounts use nonce 3,244 at this height.
                                            // Only one repeats its previous pointer.
                                            (39_175, 3_244) => {
                                                hex::encode(update.account().0)
                                                    == "48ec6ad1204d159fb056dd99032206a99d1abdcdbbe72b658e6ef742bcf6b834"
                                            }
                                            (39_132, 3_229)
                                            | (39_135, 3_228)
                                            | (39_162, 24_431)
                                            | (39_167, 3_247)
                                            | (39_172, 3_241)
                                            | (39_175, 3_245)
                                            | (39_195, 3_254) => true,
                                            _ => false,
                                        };
                                        assert_eq!(prior == current, repeated);
                                        if height == 39_179 {
                                            // Repeating the previous pointer on the next key
                                            // extends the deadline by one block.
                                            assert_eq!(prior.expires_by.to_u64(), Ok(89_178));
                                            assert_eq!(prior.pointers, current.pointers);
                                            assert_ne!(prior, current);
                                        }
                                        reused_deadlines +=
                                            usize::from(prior.expires_by == current.expires_by);
                                    } else if start_height == 41_148 {
                                        assert_eq!(
                                            (height, update.nonce().to_u64()),
                                            (41_320, Ok(3_295))
                                        );
                                        assert_eq!(terms, (36_000, 40_000));
                                        assert_eq!(prior.expires_by.to_u64(), Ok(91_318));
                                        assert_eq!(current.expires_by.to_u64(), Ok(91_320));
                                        assert!(prior.pointers.is_empty());
                                        assert_eq!(current.pointers.len(), 1);
                                        assert_eq!(current.pointers[0].key, b"account_pubkey");
                                    } else if start_height == 41_688 {
                                        assert_eq!(terms, (50_000, 30_000));
                                        assert_eq!(current.pointers.len(), 1);
                                        assert_eq!(current.pointers[0].key, b"account_pubkey");
                                        let ae_state::names::PointerValue::Id(target) =
                                            &current.pointers[0].value
                                        else {
                                            panic!("expected account pointer")
                                        };
                                        assert_eq!(target.tag, ae_types::IdTag::Account);
                                        assert_eq!(target.value, update.account().0);
                                        let repeated = prior.expires_by == current.expires_by;
                                        assert_eq!(prior == current, repeated);
                                        reused_deadlines += usize::from(repeated);
                                    } else if start_height == 40_788 {
                                        assert_eq!(
                                            (height, update.nonce().to_u64()),
                                            (40_960, Ok(3_311))
                                        );
                                        assert_eq!(terms, (36_000, 40_000));
                                        assert_eq!(current.pointers.len(), 1);
                                        assert_eq!(current.pointers[0].key, b"account_pubkey");
                                        assert_ne!(prior, current);
                                        assert_eq!(prior.expires_by, current.expires_by);
                                        reused_deadlines += 1;
                                    } else if start_height == 40_608 {
                                        assert_eq!(terms, (36_000, 40_000));
                                        assert_eq!(current.pointers.len(), 1);
                                        assert_eq!(current.pointers[0].key, b"account_pubkey");
                                        let repeat = (height, update.nonce().to_u64())
                                            == (40_663, Ok(3_305));
                                        assert_eq!(prior == current, repeat);
                                        reused_deadlines +=
                                            usize::from(prior.expires_by == current.expires_by);
                                    } else if start_height == 40_428 {
                                        if update.account() == operator {
                                            assert_eq!(
                                                (height, update.nonce().to_u64()),
                                                (40_500, Ok(18_531))
                                            );
                                            assert_eq!(terms, (50_000, 30_000));
                                            assert_eq!(current.pointers.len(), 7);
                                            assert_eq!(prior.pointers, current.pointers);
                                            assert_eq!(prior.expires_by.to_u64(), Ok(90_370));
                                        } else {
                                            // The final four updates double the fee without changing the client TTL.
                                            let fee = if matches!(height, 40_600 | 40_601) {
                                                40_000
                                            } else {
                                                20_000
                                            };
                                            assert_eq!(terms, (36_000, fee));
                                            assert!(prior.pointers.is_empty());
                                            assert_eq!(current.pointers.len(), 1);
                                            assert_eq!(current.pointers[0].key, b"account_pubkey");
                                            reused_deadlines +=
                                                usize::from(prior.expires_by == current.expires_by);
                                        }
                                        assert_ne!(prior, current);
                                    } else if height == 40_370 {
                                        // The first of five updates extends the deadline.
                                        // The four later nonces repeat the same stored value.
                                        assert_eq!(terms, (50_000, 30_000));
                                        assert_eq!(update.account(), operator);
                                        let nonce = update.nonce().to_u64().unwrap();
                                        assert!((18_526..=18_530).contains(&nonce));
                                        assert_eq!(current.pointers.len(), 7);
                                        assert_eq!(prior.pointers, current.pointers);
                                        assert_eq!(
                                            prior.expires_by.to_u64(),
                                            Ok(if nonce == 18_526 { 90_190 } else { 90_370 })
                                        );
                                        assert_eq!(prior == current, nonce != 18_526);
                                    } else if height == 40_412 {
                                        // This name was claimed earlier in the same generation.
                                        // Neither update needs another expiry entry.
                                        assert_eq!(terms, (36_000, 20_000));
                                        assert_eq!(prior.expires_by, current.expires_by);
                                        assert_eq!(current.pointers.len(), 1);
                                        assert_eq!(current.pointers[0].key, b"account_pubkey");
                                        assert_eq!(prior == current, !prior.pointers.is_empty());
                                    } else if height == 40_190 {
                                        assert_eq!(terms, (50_000, 30_000));
                                        assert_eq!(update.account(), operator);
                                        assert_eq!(update.nonce().to_u64(), Ok(18_525));
                                        assert_eq!(prior.expires_by.to_u64(), Ok(88_956));
                                        assert_eq!(current.pointers.len(), 7);
                                        // The first label changes. All targets and the other
                                        // six labels must keep their original order.
                                        assert_ne!(prior.pointers[0].key, current.pointers[0].key);
                                        assert_eq!(
                                            prior.pointers[0].value,
                                            current.pointers[0].value
                                        );
                                        assert_eq!(prior.pointers[1..], current.pointers[1..]);
                                        assert_eq!(current.pointers[5].key, "创建".as_bytes());
                                    } else if height == 38_956 {
                                        assert_eq!(terms, (50_000, 30_000));
                                        assert_eq!(update.account(), operator);
                                        assert_eq!(update.nonce().to_u64(), Ok(18_523));
                                        assert_eq!(prior.expires_by.to_u64(), Ok(88_744));
                                        assert_eq!(current.pointers.len(), 7);
                                        // Only the first pointer's key changes.
                                        assert_ne!(prior.pointers[0].key, current.pointers[0].key);
                                        assert_eq!(
                                            prior.pointers[0].value,
                                            current.pointers[0].value
                                        );
                                        assert_eq!(prior.pointers[1..], current.pointers[1..]);
                                    } else if height == 38_548 {
                                        assert_eq!(terms, (50_000, 30_000));
                                        assert_eq!(update.account(), operator);
                                        assert_eq!(update.nonce().to_u64(), Ok(18_511));
                                        // The owner replaced the final two labels in place.
                                        // Six pointers share a target, so order still matters.
                                        assert_eq!(prior.pointers.len(), 7);
                                        assert_eq!(current.pointers.len(), 7);
                                        assert_eq!(prior.pointers[..5], current.pointers[..5]);
                                        assert_eq!(prior.pointers[5].key, b"dns");
                                        assert_eq!(prior.pointers[6].key, b"twitter");
                                        assert_eq!(current.pointers[5].key, "创建".as_bytes());
                                        assert_eq!(current.pointers[6].key, b"account_pubkey");
                                        assert!(
                                            current.pointers[1..]
                                                .iter()
                                                .all(|p| p.value == current.pointers[1].value)
                                        );
                                        assert_ne!(
                                            current.pointers[0].value,
                                            current.pointers[1].value
                                        );
                                    } else if height == 38_227 {
                                        assert_eq!(terms, (1, 17_740));
                                    } else {
                                        assert_eq!(terms, (36_000, 20_000));
                                    }
                                    pointer_updates.record(signed.hash().0, &prior, &current);
                                } else {
                                    assert_eq!(terms, (36_000, 20_000));
                                }
                                let renewed = index != partial.names.cache_root_hash();
                                assert_eq!(renewed, prior.expires_by != current.expires_by);
                                if !updated_names.insert(name) {
                                    repeated_updates.push((
                                        height,
                                        after.nonce().to_u64().unwrap(),
                                        prior == current,
                                        renewed,
                                    ));
                                }
                            }
                            if detailed {
                                for event in &tx.transactions.events {
                                    assert_eq!(event.transaction_hash, signed.hash());
                                    append_roma_event(&mut ordered_events, event);
                                }
                                expected_events.extend(tx.transactions.events);
                            }
                            running = tx.fees;

                            if let Some((spend, key, before, recipient, receiver)) = transfer {
                                let after = partial.accounts.lookup(key).unwrap().unwrap();
                                assert_eq!(before.nonce().add(&1u64.into()), *after.nonce());
                                assert_eq!(spend.nonce(), after.nonce());
                                if recipient == key {
                                    assert_eq!(after.balance().add(spend.fee()), *before.balance());
                                } else {
                                    let credited =
                                        partial.accounts.lookup(recipient).unwrap().unwrap();
                                    let (balance, nonce) = receiver
                                        .map(|r| (r.balance().clone(), r.nonce().clone()))
                                        .unwrap_or_else(|| (0u64.into(), 0u64.into()));
                                    assert_eq!(*credited.balance(), balance.add(spend.amount()));
                                    assert_eq!(*credited.nonce(), nonce);
                                    assert_eq!(
                                        after.balance().add(spend.fee()).add(spend.amount()),
                                        *before.balance()
                                    );
                                }

                                if height >= 36_468 {
                                    transfers += 1;
                                }
                            }
                            if spend_only {
                                spend_prefixes.extend_from_slice(&signed.hash().0);
                                spend_prefixes
                                    .extend_from_slice(&partial.roots().accounts.unwrap().0);
                                spend_prefixes.extend_from_slice(
                                    &u64::try_from(&running).unwrap().to_be_bytes(),
                                );
                            } else {
                                signed_prefixes.extend_from_slice(&signed.hash().0);
                                append_roots(&mut signed_prefixes, &partial);
                                signed_prefixes.extend_from_slice(
                                    &u64::try_from(&running).unwrap().to_be_bytes(),
                                );
                            }
                        }
                        assert_eq!(partial.roots().hash().0, m.header.common.state_hash);
                    }
                    // In a block of self-payments by one sender, every amount returns
                    // to the same account. Only the fees and nonce changes remain.
                    let before = sole_sender
                        .filter(|_| self_count == m.transactions.len())
                        .map(|key| (key, trees.accounts.lookup(key).unwrap().unwrap()));
                    high_fee += usize::from(charged > limit);
                    serde_json::to_writer(&mut budget, &(height, limit, gas, expiry)).unwrap();
                    budget.push(b'\n');
                    let funding = (height == 35_417).then(|| {
                        let initiator = AccountPublicKey(
                            hex::decode(
                                "947fda5e12d4bd42322437ffda972a4219a03fbbba7a1f9b303d2b959e5d80fe",
                            )
                            .unwrap()
                            .try_into()
                            .unwrap(),
                        );
                        assert_eq!(m.transactions.len(), 1);
                        assert_eq!(m.transactions[0].signatures().len(), 2);
                        (
                            initiator,
                            trees.accounts.lookup(initiator).unwrap().unwrap(),
                            trees.accounts.lookup(operator).unwrap().unwrap(),
                        )
                    });
                    let effect =
                        execution::pow_micro(m, &mut trees, &parent, &config, &rules.admission)
                            .unwrap();
                    assert_eq!(effect.hash(), block.hash().unwrap());
                    assert!(!effect.reported_fraud());
                    if let Some((initiator, first, second)) = funding {
                        let a = trees.accounts.lookup(initiator).unwrap().unwrap();
                        let b = trees.accounts.lookup(operator).unwrap().unwrap();
                        assert_eq!(first.nonce().to_u64(), Ok(39));
                        assert_eq!(a.nonce().to_u64(), Ok(40));
                        assert_eq!(b.nonce(), second.nonce());
                        assert_eq!(a.balance().add(&20_700u64.into()), *first.balance());
                        assert_eq!(b.balance().add(&400u64.into()), *second.balance());
                        assert_eq!(effect.events().len(), 3);
                        check_roma_channel(&trees, initiator, operator, 40);
                    }
                    if let Some((key, account)) = before {
                        let updated = trees.accounts.lookup(key).unwrap().unwrap();
                        assert_eq!(updated.balance().add(&charged.into()), *account.balance());
                        assert_eq!(
                            account.nonce().add(&(self_count as u64).into()),
                            *updated.nonce()
                        );
                        payments.isolated_blocks += 1;
                        payments.isolated_txs += self_count;
                        payments.isolated_fees += charged;
                    }
                    fees = effect.fees().clone();
                    // The call tree retains earlier receipts until the next key block.
                    // Charge only transactions in this microblock, including separate calls
                    // from the same sender to the same contract.
                    for signed_tx in &m.transactions {
                        let ae_tx::TransactionLeaf::Contract(tx) = signed_tx.transaction().leaf()
                        else {
                            continue;
                        };
                        let owner = tx.signer();
                        let n = tx.nonce();
                        let nonce = n.to_u64().unwrap();
                        let contract = match tx.operation() {
                            ae_tx::ContractOperation::Create { .. } => {
                                creations.push((height, nonce));
                                contracts::contract_id(owner, contracts::Nonce::Number(n)).0
                            }
                            ae_tx::ContractOperation::Call { contract, .. } => {
                                assert_eq!(contract.tag, ae_types::IdTag::Contract);
                                contract.value
                            }
                        };
                        let id = calls::call_id(owner.0, n, contract);
                        let call = trees.calls.lookup(&contract, id.0).unwrap().unwrap();
                        assert_eq!(call.caller.value, owner.0);
                        assert_eq!(&call.nonce, n);
                        assert_eq!(call.contract, contract);
                        assert_eq!(call.height.to_u64(), Ok(height));
                        assert_eq!(&call.gas_price, tx.gas_price());
                        let gas = call.gas_used.to_u64().unwrap();
                        gas_fees += gas * call.gas_price.to_u64().unwrap();
                        if matches!(height, 40_681 | 41_096) {
                            let expected = if height == 40_681 {
                                (20, 193)
                            } else {
                                (10, 629)
                            };
                            assert_eq!((nonce, gas), expected);
                            assert_eq!(call.gas_price.to_u64(), Ok(1));
                            assert_eq!(call.return_type, calls::ReturnType::Ok);
                            assert!(call.return_value.is_empty() && call.log.is_empty());
                            let account = trees
                                .accounts
                                .lookup(AccountPublicKey(contract))
                                .unwrap()
                                .unwrap();
                            assert_eq!(account.balance().to_u64(), Ok(0));
                            assert_eq!(account.nonce().to_u64(), Ok(0));
                        }
                        if matches!(height, 33_018 | 33_027) {
                            assert_eq!(call.return_type, calls::ReturnType::Ok);
                            assert!(call.return_value.is_empty() && call.log.is_empty());
                            assert_eq!(call.gas_price.to_u64(), Ok(1));
                            assert_eq!(gas, 193);
                            assert_eq!(
                                hex::encode(owner.0),
                                "947fda5e12d4bd42322437ffda972a4219a03fbbba7a1f9b303d2b959e5d80fe"
                            );
                        }
                        if matches!(height, 33_852 | 33_854 | 33_940) {
                            assert_eq!(call.return_type, calls::ReturnType::Ok);
                            assert!(call.return_value.is_empty() && call.log.is_empty());
                            assert_eq!(call.gas_price.to_u64(), Ok(1));
                            assert_eq!(gas, 193);
                            let deployed = trees.contracts.record(contract).unwrap().unwrap();
                            let funded = height != 33_940;
                            assert_eq!(deployed.deposit.to_u64(), Ok(if funded { 4 } else { 0 }));
                            // Even the zero-amount deployment creates an account.
                            let account = trees
                                .accounts
                                .lookup(ae_types::AccountPublicKey(contract))
                                .unwrap()
                                .unwrap();
                            assert_eq!(account.balance().to_u64(), Ok(u64::from(funded)));
                            assert_eq!(account.nonce().to_u64(), Ok(0));
                        }
                        if height == 33_413 {
                            // The two calls extract the day and year from 2018-11-28 UTC.
                            assert_eq!(call.return_type, calls::ReturnType::Ok);
                            assert!(call.log.is_empty());
                            let mut expected = [0u8; 32];
                            let field = match nonce {
                                38 => 28u16,
                                39 => 2018u16,
                                _ => panic!("unexpected nonce {nonce}"),
                            };
                            expected[30..].copy_from_slice(&field.to_be_bytes());
                            assert_eq!(call.return_value, expected);
                        }
                        let encoded = call.serialize().unwrap();
                        receipts.push((height, nonce, gas, hex::encode(blake2b_256(&encoded).0)));
                    }
                    signed += m.transactions.len();
                    if detailed {
                        assert_eq!(effect.events(), expected_events.as_slice());
                    }
                    events += effect.events().len();
                    micros += 1;
                }
            }
            previous = block.header();
            if matches!(
                start_height,
                38_988
                    | 39_168
                    | 39_348
                    | 39_528
                    | 39_708
                    | 39_888
                    | 40_068
                    | 40_248
                    | 40_428
                    | 40_608
                    | 40_788
                    | 40_968
                    | 41_148
                    | 41_328
                    | 41_508
                    | 41_688
            ) {
                header_hashes.extend_from_slice(&previous.hash().unwrap().0);
            }
            if matches!(
                start_height,
                39_168
                    | 39_348
                    | 39_528
                    | 39_708
                    | 39_888
                    | 40_068
                    | 40_248
                    | 40_428
                    | 40_608
                    | 40_788
                    | 40_968
                    | 41_148
                    | 41_328
                    | 41_508
                    | 41_688
            ) {
                let height = previous.common().height;
                if height > 41_339 || height == 41_339 && matches!(previous, Header::Micro(_)) {
                    let id = ae_state::names::hashing::name_hash(b"test.test").0;
                    let renewed = ae_state::names::Name::new(id, operator, 91_339u64.into());
                    assert_eq!(trees.names.name(id).unwrap(), Some(renewed));
                    // The superseded deadline survives the protected deletion and the new claim.
                    for (expiry, present) in [
                        (39_208, false),
                        (41_224, false),
                        (53_203, true),
                        (91_339, true),
                    ] {
                        let mut sample = ae_state::names::Names::default();
                        let entry = ae_state::names::Name::new(id, operator, expiry.into());
                        sample.enter_name(&entry).unwrap();
                        let (key, value) = sample.cache().iter().next().unwrap().unwrap();
                        assert_eq!(
                            trees.names.cache().get(&key).unwrap(),
                            present.then_some(value)
                        );
                    }
                } else {
                    check_roma_expiring_name(&trees, height);
                }
                if matches!(
                    start_height,
                    40_788 | 40_968 | 41_148 | 41_328 | 41_508 | 41_688
                ) {
                    let height = previous.common().height;
                    check_roma_second_expiry(&trees, height);
                    check_roma_third_expiry(&trees, height);
                    check_roma_fourth_expiry(&trees, height);
                    assert_eq!(old_registry, trees.roots().oracles);
                    assert_eq!(old_cache, trees.oracles.cache_root_hash());
                }
                if start_height == 40_608 {
                    let height = previous.common().height;
                    check_roma_second_expiry(&trees, height);
                    check_roma_third_expiry(&trees, height);
                    check_roma_fourth_expiry(&trees, height);
                    if matches!(previous, Header::Key(_)) {
                        assert_eq!(old_names, trees.roots().names);
                        assert_eq!(
                            old_expiry != trees.names.cache_root_hash(),
                            matches!(height, 40_709 | 40_730 | 40_787)
                        );
                    }
                    assert_eq!(old_registry, trees.roots().oracles);
                    assert_eq!(old_cache, trees.oracles.cache_root_hash());
                }
                if start_height == 40_428 {
                    let height = previous.common().height;
                    check_roma_second_expiry(&trees, height);
                    check_roma_third_expiry(&trees, height);
                    check_roma_fourth_expiry(&trees, height);
                    if matches!(previous, Header::Key(_)) {
                        assert_eq!(old_names != trees.roots().names, height == 40_538);
                        assert_eq!(
                            old_expiry != trees.names.cache_root_hash(),
                            height == 40_538
                        );
                    }
                    assert_eq!(old_registry, trees.roots().oracles);
                    assert_eq!(old_cache, trees.oracles.cache_root_hash());
                }
                if start_height == 40_248 {
                    let height = previous.common().height;
                    check_roma_second_expiry(&trees, height);
                    check_roma_third_expiry(&trees, height);
                    if matches!(previous, Header::Key(_)) {
                        assert_eq!(old_names, trees.roots().names);
                        assert_eq!(
                            old_expiry != trees.names.cache_root_hash(),
                            height == 40_303
                        );
                    }
                    assert_eq!(old_registry, trees.roots().oracles);
                    assert_eq!(old_cache, trees.oracles.cache_root_hash());
                }
                if start_height == 40_068 {
                    let height = previous.common().height;
                    check_roma_second_expiry(&trees, height);
                    check_roma_third_expiry(&trees, height);
                    let changed = matches!(previous, Header::Key(_)) && height == 40_196
                        || matches!(previous, Header::Micro(_)) && height == 40_190;
                    assert_eq!(old_names != trees.roots().names, changed);
                    assert_eq!(old_expiry != trees.names.cache_root_hash(), changed);
                }
                if start_height == 39_888 {
                    let height = previous.common().height;
                    check_roma_second_expiry(&trees, height);
                    if matches!(previous, Header::Key(_)) {
                        assert_eq!(old_names != trees.roots().names, height == 40_055);
                        assert_eq!(
                            old_expiry != trees.names.cache_root_hash(),
                            matches!(height, 40_029 | 40_055)
                        );
                    }
                }
                if start_height == 39_168 && matches!(previous, Header::Key(_)) {
                    let revoked = previous.common().height == 39_209;
                    assert_eq!(old_names != trees.roots().names, revoked);
                    assert_eq!(old_expiry != trees.names.cache_root_hash(), revoked);
                }
            }
            assert_eq!(previous.common().state_hash, trees.roots().hash().0);
            if detailed
                || (fixtures.len() == 1
                    && first_header + ae_protocol::coinbase::REWARD_DELAY == 36_468)
            {
                append_roots(&mut block_roots, &trees);
            }
            if start_height == 37_728 {
                check_overlapping_queries(&trees, operator, &previous);
            }
            if matches!(start_height, 37_908 | 38_088) {
                check_extended_oracle(&trees, operator, previous.common().height);
            }
            if (34_308..=41_868).contains(&previous.common().height) {
                let changed = old_registry != trees.roots().oracles;
                // An answer in the same generation can reuse the query's expiry key.
                let reused = changed
                    && matches!(previous.common().height, 35_300 | 35_346)
                    && matches!(
                        trees
                            .accounts
                            .lookup(operator)
                            .unwrap()
                            .unwrap()
                            .nonce()
                            .to_u64(),
                        Ok(18_463 | 18_467)
                    );
                assert_eq!(
                    old_cache != trees.oracles.cache_root_hash(),
                    (changed && !reused)
                        || (matches!(previous, Header::Key(_))
                            && matches!(
                                previous.common().height,
                                35_422 | 37_788 | 38_089 | 38_186 | 38_286 | 38_386
                            ))
                );
                if matches!(previous, Header::Key(_)) && previous.common().height == 35_388 {
                    check_answered_expiry(&trees, operator);
                }
                if changed {
                    if matches!(previous.common().height, 34_779 | 34_796 | 34_917) {
                        registered_oracle(&trees, previous.common().height);
                    }
                    if matches!(previous.common().height, 38_932 | 40_102) {
                        // Both registrations follow an expiry, and the same operator
                        // registered for different lifetimes.
                        let (expires, nonce, index) = if previous.common().height == 40_102 {
                            (
                                41_902,
                                18_524,
                                "10000000020a0001475c10000000020cb7dcac363b65940812c64b61fabe35c2997ade76a9f00876bfdd4084d4abb2cd4ec3db1bb9f76cbd382ea353eb0008",
                            )
                        } else {
                            (
                                39_732,
                                18_522,
                                concat!(
                                    "10000000020a0001366810000000020cb7dcac363b65940812c64b61fabe35c2",
                                    "997ade76a9f00876bfdd4084d4abb2cd4ec3db1bb9f76cbd382ea353eb0008"
                                ),
                            )
                        };
                        assert!(old_registry.is_none() && old_cache.is_none());
                        let oracle = trees.oracles.oracle(operator.0).unwrap().unwrap();
                        assert_eq!(oracle.abi_version.to_u64(), Ok(1));
                        assert_eq!(oracle.query_fee.to_u64(), Ok(500_000));
                        assert_eq!(oracle.expires_by.to_u64(), Ok(expires));
                        assert_eq!(oracle.query_format, b"string");
                        assert_eq!(oracle.response_format, b"string");
                        let key = ae_trie::Nibbles::from_bytes(&hex::decode(index).unwrap());
                        assert_eq!(
                            trees.oracles.cache().get(&key).unwrap(),
                            Some(ae_trie::Value::Bytes(vec![0]))
                        );
                        assert_eq!(
                            trees
                                .accounts
                                .lookup(operator)
                                .unwrap()
                                .unwrap()
                                .nonce()
                                .to_u64(),
                            Ok(nonce)
                        );
                    }
                    let pending = trees.oracles.query_ids(operator.0).unwrap();
                    oracle_changes.push((previous.common().height, pending.len()));
                }
            }
            let changed = old_names != trees.roots().names;
            if changed && matches!(previous.common().height, 34_922 | 34_923) {
                check_roma_name_revoke(&trees, operator, previous.common().height);
            }
            let expiry_changed = old_expiry != trees.names.cache_root_hash();
            if changed {
                name_changes.push((previous.common().height, expiry_changed));
            } else if expiry_changed {
                // A spent preclaim can retain an expiry entry until the next pruning pass.
                assert!(matches!(previous, Header::Key(_)));
                expiry_only.push((
                    previous.common().height,
                    hex::encode(trees.names.cache_root_hash().unwrap().0),
                ));
            }
        }
        // Verify this interval both from its standalone proof and after
        // the earlier windows have supplied all state and reward context.
        if start_height == 36_648 {
            assert_eq!(transfers, 44);
            assert_eq!(updated_names.len(), 32);
            assert_eq!(repeated_updates, [(36_696, 3_078, true, false)]);
            assert_eq!(signed_prefixes.len(), 141 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(&signed_prefixes).0),
                "b0dcd5f230276542a81e54d7d37c1eccec718974fde1cd50f1b44b60a0be51a0"
            );
            assert_eq!(block_roots.len(), 312 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&block_roots).0),
                "74eb0d8d4a893bd3405b458c9246d83ec1a30820b68dba74002c70c195a16bed"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "be42c6ee9b7e269af711e0c03a2fb08d4a14239d86569c8a84f726f70cb843d0"
            );
        }
        if start_height == 36_828 {
            assert_eq!(transfers - spent_before, 10);
            assert_eq!(updated_names.len() - names_before, 1);
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 13 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "71fbd7b32783a862e6d0abe28fbf82a1b292b233d41f77809b26509e8348f1ab"
            );
            assert_eq!(hashes.len(), 193 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "262f5b2f8dbb92e1f0947c8d9e5d49486d87bc9df47461623dc45037978876aa"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "01ebf8cbcaa7ecae08e078bbacd1a4bb4f732023542baf59f817a93db24434c4"
            );
        }
        if start_height == 37_008 {
            assert_eq!(transfers - spent_before, 2_041);
            pointer_updates.check();
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 2_625 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "e52b081e51906fd20c75c2ecf2bf126f9d3617223f1e18794d4868a77e1187e6"
            );
            assert_eq!(hashes.len(), 1_598 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "52b6f444f04d39b48d0ecabe2647e333f5215a1627a0dba1b93d53894fac5d17"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "d2682e9bf7b7141c8aaff3a28ba15bffb2d2ab6bec3d36b9d21bde64d65b6bd8"
            );
        }
        if start_height == 37_188 {
            assert_eq!(transfers - spent_before, 34);
            assert_eq!(pointer_updates.names.len(), 25);
            assert_eq!(pointer_updates.widths, [25, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [25, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "b9e53a20d2ffc780a39cc7a6491efb5b0c67bff73eec163c42a698dedd02d047"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 109 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "94a7432fdcffa03f849bb7eb977b857e478f44ccec591fa76352e3b811e2cf61"
            );
            assert_eq!(hashes.len(), 278 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "11393e2307959c2fb1a7e842ad9ca5f70625d16436eab2c1f69213a0fbdabed1"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "b53757d0c5aa2b2c006514bf158e645f546c9b3f1291f3c092081cabc9b42e00"
            );
        }
        if start_height == 37_368 {
            assert_eq!(transfers - spent_before, 1_865);
            assert!(commitments.is_empty());
            assert_eq!(claimed, pointer_updates.names);
            assert_eq!(pointer_updates.names.len(), 89);
            assert_eq!(pointer_updates.widths, [95, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [95, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 5);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "e479a890b164eb1a45f33f42d844fc0274afd89a56004a8ea0a0b7823208978a"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 2_138 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "94dd1405cb856e81bb1f5f483d2d76503ba514beadc8932c3bb078ff8e4bb807"
            );
            assert_eq!(hashes.len(), 1_045 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "67bad4d2a94c5c5b82f2e0987b4bd2f7afd3d37b786c1e1420ce3c1487d567b9"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "cbe984cc956fa3dc7160b178a7b7a384839d0f8cd015b782f276040242e82d4a"
            );
        }
        if start_height == 37_548 {
            assert_eq!(transfers - spent_before, 165);
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 168 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "a51f15a5b9c40cbbebd382090e9e733a373685577dd4891c660f75900e72c408"
            );
            assert_eq!(hashes.len(), 316 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "e4287f887d9952383cd7c4b29d3f55e0eb75d4b6eefac72dedf06bfd272199d1"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "20c388ec8e8476174681dd1273eadec97c2a03a5ba625a0a6fc47a478c0d2873"
            );
        }
        if start_height == 37_728 {
            assert_eq!(transfers - spent_before, 11);
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 12 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "fcdd6eca079f5d89ea1527f6b795bf8203dc0a998aab8136fdabd918dd79e0be"
            );
            assert_eq!(hashes.len(), 192 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "29017c6934fb6a258c2ad065c190cf3665b8409c75537d6bf2cacd9b7e7b2563"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "5060c6590835cf0d3b0ef9439675785b16f75c2b45433ee13df7937fa79ef195"
            );
        }
        if start_height == 37_908 {
            assert_eq!(transfers - spent_before, 2_245);
            assert!(commitments.is_empty());
            assert_eq!(claimed, pointer_updates.names);
            assert_eq!(pointer_updates.names.len(), 147);
            assert_eq!(pointer_updates.widths, [154, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [154, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 7);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "62e49f2de57e1a149e0e0733325f4ddfaf53226660300beee188bd06943f7abb"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 2_699 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "33729147603d74553286eab5dd879b1fc5e8093f5e1c14bf703613569d809317"
            );
            assert_eq!(hashes.len(), 1_555 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "3c313f194bc88477ff0d01c05ed33ac70d3c4dbdc62953559105b6b67ff050af"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "b53f2730026709136a609cfc78c519209239b07e0ce55c278f8c58017a1109dc"
            );
        }
        if start_height == 38_088 {
            assert_eq!(transfers - spent_before, 48);
            assert_eq!(commitments.len(), 1);
            let (id, owner) = commitments.first_key_value().unwrap();
            assert_eq!(
                trees.names.commitment(*id).unwrap().unwrap().owner.value,
                owner.0
            );
            assert_eq!(claimed, pointer_updates.names);
            assert_eq!(pointer_updates.names.len(), 13);
            assert_eq!(pointer_updates.widths, [13, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [13, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "9648dfe5a0e83c23627ce29b1e239f2db1829fa50574107e800381cdce9935b0"
            );
            let moved = transferred_name.unwrap();
            assert_eq!(trees.names.name(moved.hash).unwrap(), Some(moved));
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 91 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "e298774c4cb1e3c25d4edb1765873bbd0611aeb32f63c0790a6a1488d78841f0"
            );
            assert_eq!(hashes.len(), 256 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "6a27ae40dee6cd1d6723cd04be7d8f328e74573d39540791674353e505b0d012"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "a74e106abd5cbd49f6e36e3b87660ebd6ac6e32de8e89b802ce002a6a35a8934"
            );
        }
        if start_height == 38_268 {
            assert_eq!(transfers - spent_before, 11);
            assert_eq!(next_channel_nonce, 113);
            assert!(commitments.is_empty());
            assert_eq!(claimed, pointer_updates.names);
            assert_eq!(pointer_updates.names.len(), 2);
            assert_eq!(pointer_updates.widths, [2, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [2, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "132bca673a6d60c7b1c928236bc7b4c61b32055c83729e78e140ab13ae0ef913"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 18 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "006a23cc4d29fc565d11040d715bfde15a74f1cb6df9c62375596fabb8ed0734"
            );
            assert_eq!(hashes.len(), 198 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "dfdbfd0ae1d83e684ad9fb573c4a9bc75149586674927fac127973d4c58780fc"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "b20fd299bebc40dbefa3aab12ae9d85e50f09db465b24d06d99e7380c86c5e23"
            );
        }
        if start_height == 38_448 {
            assert_eq!(transfers - spent_before, 2057);
            assert!(commitments.is_empty());
            assert_eq!(claimed.len(), 13);
            assert!(claimed.is_subset(&pointer_updates.names));
            assert_eq!(pointer_updates.names.len(), 14);
            assert_eq!(pointer_updates.widths, [13, 0, 0, 1]);
            assert_eq!(pointer_updates.targets, [20, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "1daa274652939d74dce9607676beb79b2fb38b9369865b7b6e81de62883627c9"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 2097 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "d9948402239908316718f5736cc83236e49569df0e2ee4640165fe260e1149b5"
            );
            assert_eq!(hashes.len(), 1107 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "f404334360154a372fddfed91b7c5b50286f6ce55194af3fbbf14890e889e989"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "a5e75e62c0eaaa9d1379dd01bc84b2f5d2a466791b5f7df025d40d80e93ab58b"
            );
        }
        if start_height == 38_628 {
            assert_eq!(transfers - spent_before, 17);
            assert!(commitments.is_empty());
            assert_eq!(claimed.len(), 10);
            assert!(claimed.is_subset(&pointer_updates.names));
            assert_eq!(pointer_updates.names.len(), 11);
            assert_eq!(pointer_updates.widths, [10, 0, 0, 10]);
            assert_eq!(pointer_updates.targets, [80, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "8ebee9602c8114c9382fc1a5cf973e2bee03160cda79358cb89423766f7d4847"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 57 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "57ac5e753fb2058a9a8713cccf9af65384767ef7f12b6e1aa8ccc3fd2496999e"
            );
            assert_eq!(hashes.len(), 234 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "51e2b56c287a928064d474247b2bde682c2e8b13d23ac1a74bbf2a8d550ff5fe"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "eba095d5dcd87dfaa1bf8a0349149a285349a8bd4d72369fb109565954a3cd64"
            );
        }
        if start_height == 38_808 {
            assert_eq!(transfers - spent_before, 1928);
            assert!(commitments.is_empty() && claimed.is_empty());
            assert_eq!(pointer_updates.names.len(), 1);
            assert_eq!(pointer_updates.widths, [0, 0, 0, 1]);
            assert_eq!(pointer_updates.targets, [7, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "c8f026cdfe4dde81e715298697c7fcdebf0be01efc349f3c47465310a6b9bf14"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 1930 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "fd403cd77b05edd89219830283cbcf4e0fc69f6dfa73834dddfc3f3558985386"
            );
            assert_eq!(hashes.len(), 1044 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "fad918dcbb61933b729af432a5e55bb53f715218b26d5bac4883ac6b5ac2da10"
            );
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "025c91be5afe81612cf9329dc32b813a65d9aaf137ab4ea75354dda1ccc77914"
            );
        }
        if start_height == 38_988 {
            assert_eq!(
                delayed_fees,
                [
                    5_001_000_039_880_750,
                    2_000_400_015_952_300,
                    3_000_600_023_928_450
                ]
            );
            assert_eq!(beneficiaries, [249, 186]);
            assert_eq!(transfers - spent_before, 1098);
            assert_eq!(self_nonce, 100_196);
            assert_eq!(self_fees, [0, 343, 498, 96, 5]);
            assert_eq!(commitments.len(), 5);
            for (&id, &owner) in &commitments {
                assert!(carried.insert(id, owner).is_none());
                assert_eq!(
                    trees.names.commitment(id).unwrap().unwrap().owner.value,
                    owner.0
                );
            }
            assert_eq!(claimed, pointer_updates.names);
            assert_eq!(pointer_updates.names.len(), 97);
            assert_eq!(pointer_updates.widths, [101, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [101, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 4);
            assert_eq!(reused_deadlines, 54);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "8071c12d45359d62f9d32509a76ca5e3d35a2d09cd40548658840213cef67778"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 1398 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "2597aa8d4acc5affe6897becea34d7aec0c2372b7d1231b678b07af0081ebb00"
            );
            assert_eq!(hashes.len(), 694 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "99536b4b6510c75cd97c5a04a9f8ce21e23d8725db7e933c927bfa3f811068cf"
            );
            assert_eq!(header_hashes.len(), 694 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "0ad9488d9d165ad961a69f671bbfeb440c2d45d35612f95134daa9342defd33d"
            );
            assert_eq!(ordered_events.len(), 294_312);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "a8c47d259aca977803ba8d7f214e27321d848a000b5ac1eb784ce65a2dc4c41e"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "40a31cfe40f17d709c95cbf665b1c409a16cca7effee194dc3e7bd1cf4873780"
            );
        }
        if start_height == 39_168 {
            assert_eq!(
                delayed_fees,
                [
                    10_001_000_027_470_960,
                    4_000_400_010_988_384,
                    6_000_600_016_482_576
                ]
            );
            assert_eq!(beneficiaries, [251, 196]);
            assert_eq!(transfers - spent_before, 10_052);
            assert_eq!(self_nonce, 110_234);
            assert_eq!(self_fees, [99, 2_206, 4_510, 2_949, 274]);
            assert!(commitments.is_empty() && carried.is_empty());
            assert_eq!(
                inherited,
                [
                    (39_167, 39_168),
                    (39_167, 39_168),
                    (39_166, 39_168),
                    (39_166, 39_172),
                    (39_162, 39_172)
                ]
            );
            assert_eq!(claimed, pointer_updates.names);
            assert_eq!(pointer_updates.names.len(), 34);
            assert_eq!(pointer_updates.widths, [39, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [39, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 4);
            assert_eq!(reused_deadlines, 35);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "2de8e4127e9ce1e21688597071a2df3d6beb3c1862e36b8398032c87a8a86fbb"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 10_154 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "8cbe08195f8d3be36a35afa942135152358b0663c099598cf7ff0d8d88815d11"
            );
            assert_eq!(hashes.len(), 1_961 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "eceaca9f025813f5edb0b5c284e4b076893c8b3ac388f826476e0cc28a36582e"
            );
            assert_eq!(header_hashes.len(), 1_961 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "21487d5b2ffa0651d5094fb5ceefa5f62db5d1b684879674c21d59e70d4883b8"
            );
            assert_eq!(ordered_events.len(), 2_190_597);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "3006dc7fcf484d2c6acd66bc40e30880e2df2ac760b289fe01c504f99a0d6514"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "d78b9a841804a912d13fc932abe1735f590357e6464fc023331b7486fdacd73e"
            );
        }
        if start_height == 39_348 {
            assert_eq!(delayed_fees, [197_061_890, 78_824_756, 118_237_134]);
            assert_eq!(beneficiaries, [241, 198]);
            assert_eq!(transfers - spent_before, 2_075);
            assert_eq!(removed_indexes.len(), 131 * 140);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&removed_indexes).0),
                "c19fccce43d1f417fe95da9b8ae12631ee9bc8d7a27bdad53257f7f830326e23"
            );
            assert!(inherited.is_empty() && carried.is_empty());
            let mut created = Vec::new();
            for (&id, &owner) in &commitments {
                assert!(carried.insert(id, owner).is_none());
                let entry = trees.names.commitment(id).unwrap().unwrap();
                assert_eq!(entry.owner.value, owner.0);
                let height = entry.created.to_u64().unwrap();
                assert_eq!(entry.expires_by.to_u64(), Ok(height + 300));
                created.push(height);
            }
            created.sort_unstable();
            assert_eq!(created, [39_523, 39_524, 39_524, 39_527]);
            assert_eq!(claimed, pointer_updates.names);
            assert_eq!(pointer_updates.names.len(), 75);
            assert_eq!(pointer_updates.widths, [80, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [80, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 3);
            assert_eq!(reused_deadlines, 67);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "b8b198be13558a63c99afceb8d27dadb9d00912f722d07a3733773ab1d5c92e4"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 2_309 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "c457d3a5e997eb17e260f8a44f40ec3024d56bcc84d71e15b0d4b2c7e8b1b469"
            );
            assert_eq!(hashes.len(), 1_329 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "fbabdd4ceeddf1f4dc8e3aa5baf2ae1e5edfe3cce4ed77436e400c59af992c64"
            );
            assert_eq!(header_hashes.len(), 1_329 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "a9db2a9d8684d7246aa9c6e21b70e1d8e84ab57e4e31b17c692754cbf0cd1b1f"
            );
            assert_eq!(ordered_events.len(), 505_472);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "4bb55b79393a855c74e48b51f39163a5458eaa6e0b47c951784a1e9ab92b505f"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "3b23faf2b48e3498d844317351386c5473667ea031508d9f42c150f3930e311e"
            );
        }
        if start_height == 39_528 {
            assert_eq!(
                delayed_fees,
                [
                    5_002_000_047_461_690,
                    2_000_800_018_984_676,
                    3_001_200_028_477_014
                ]
            );
            assert_eq!(beneficiaries, [237, 190]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "a646bb09ea76ea2716c2dfd36aad306a2117de4019c3acbe88cf658286a089cf"
            );
            assert_eq!(transfers - spent_before, 42);
            assert!(commitments.is_empty() && carried.is_empty());
            assert_eq!(
                inherited,
                [
                    (39_523, 39_529),
                    (39_527, 39_529),
                    (39_524, 39_530),
                    (39_524, 39_530)
                ]
            );
            assert_eq!(claimed, pointer_updates.names);
            assert_eq!(pointer_updates.names.len(), 9);
            assert_eq!(pointer_updates.widths, [9, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [9, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(reused_deadlines, 7);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "9829ef861f7f6428b8137d4e85bd7ef47e73803ab3e1261f0af38ac5ecd1cb70"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 65 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "5bb70a1da8b3df29d313958d8221d7a456bab5c2f9d78eb1495b1b701839d576"
            );
            assert_eq!(hashes.len(), 244 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "6b4d901bfb3dfece8a76bb62100422bc80b3d0d54da20cb64fb1bf4df781d13c"
            );
            assert_eq!(header_hashes.len(), 244 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "10b644530cc4e2ce2cdbb9de85250e3582b5b40717a1622a69f3f2bee200e162"
            );
            assert_eq!(ordered_events.len(), 14_009);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "7d100bd855340205886d764ca81ca29cd253916cd0c220289e5cfb65f8ae1f4c"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "e4b8a796d5b557507c3e96d980640fd198b59255f47658234fda20bda2531c98"
            );
        }
        if start_height == 39_708 {
            assert_eq!(
                delayed_fees,
                [
                    10_000_000_001_182_660,
                    4_000_000_000_473_064,
                    6_000_000_000_709_596
                ]
            );
            assert_eq!(beneficiaries, [246, 192]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "4d58bdfc3a752b58a040b6a46affb51769b4af506144e2382e9e262295d70df5"
            );
            assert_eq!(transfers - spent_before, 34);
            assert_eq!(removed_indexes.len(), 84 * 140);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&removed_indexes).0),
                "a4a23f007807e95613b99e9dd8cd46a01fc7ac35161210b8f954a599fa522b5e"
            );
            assert!(inherited.is_empty() && commitments.is_empty() && carried.is_empty());
            assert_eq!(claimed, pointer_updates.names);
            assert_eq!(pointer_updates.names.len(), 1);
            assert_eq!(pointer_updates.widths, [1, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [1, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(reused_deadlines, 1);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "52fec04ddf78fc8bd3e3e3e87e820a0235e77f99fbb3692e4cd608bb08961feb"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 37 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "aaf0a089f15b423c721a2e520886a4c37625290fbc9acf0acfe982a9834ef26d"
            );
            assert_eq!(hashes.len(), 217 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "fd97c7578b3a07775688e5dde3218e5ab72a940eaf5f257be8c3c2ce161ec4db"
            );
            assert_eq!(header_hashes.len(), 217 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "446fe1fa40d59baade55570e7f650ac6460b4f7e89fd78adf390ac74c7b64b3b"
            );
            assert_eq!(ordered_events.len(), 8_162);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "417009f6cbf63a1bd407150c66fd871603da5764b2bdbb293f02a5fd2168b954"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "951c2888d01c276692e8cf43ee9e0d0aa60d4de3843dae72167b0dab4ff0950c"
            );
        }
        if start_height == 39_888 {
            assert_eq!(
                delayed_fees,
                [
                    10_001_000_000_763_749,
                    4_000_400_000_305_499,
                    6_000_600_000_458_250
                ]
            );
            assert_eq!(beneficiaries, [248, 190]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "d4df77a9827f4f7d117f38f0d38d2c1a7ceb2da67b8286525cd3c76e10819356"
            );
            assert_eq!(transfers - spent_before, 2_158);
            assert_eq!(removed_indexes.len(), 140);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&removed_indexes).0),
                "b3029225580b01743638e4ee9db8992b4f6866ac3079b5f26d3e603378850684"
            );
            assert!(inherited.is_empty() && commitments.is_empty() && carried.is_empty());
            assert_eq!(claimed, pointer_updates.names);
            assert_eq!(pointer_updates.names.len(), 1);
            assert_eq!(pointer_updates.widths, [1, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [1, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(reused_deadlines, 1);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "2c4c845d86145aa01b3bcc959e9a471ff784620f890ddef5c418909983e73e20"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 2_161 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "1e78c98b8bb43d9a69d3faf1108717b00e36bd36c4410922d9915c7908bb1240"
            );
            assert_eq!(hashes.len(), 1_159 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "2f0414e668212a2324965e5796fb8b10de63b47e8f29e3e0265cd6a66ddd0583"
            );
            assert_eq!(header_hashes.len(), 1_159 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "11c060277337cbf234d111a010adea75d696d1771f4091877add166139ecf69e"
            );
            assert_eq!(ordered_events.len(), 480_872);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "cfa460ec83ce850a7fc9b5d6705e23905ed293f1aecdfa046015089fb11aac85"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "ac8b98b2de98899c77844427d6e95eeaa9c260dedab7d3bd43d233bf5056c20c"
            );
        }
        if start_height == 41_688 {
            assert_eq!(
                delayed_fees,
                [
                    5_000_063_504_460_790,
                    2_000_025_401_784_316,
                    3_000_038_102_676_474
                ]
            );
            assert_eq!(beneficiaries, [253, 185]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "5ce4a7d5868d68449ad7be717201c860a02d004c798374249907004a2eeb5d10"
            );
            assert_eq!(transfers - spent_before, 1_627);
            assert_eq!(claimed.len(), 0);
            assert!(inherited.is_empty() && commitments.is_empty() && carried.is_empty());
            assert_eq!(pointer_updates.names.len(), 347);
            assert_eq!(pointer_updates.widths, [402, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [402, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 11);
            assert_eq!(reused_deadlines, 11);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "a87f6ccfcaba421cb6148539e4b58cfffce2e2ae87702d98ff3b3cb78766bd48"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 2_029 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "cfce7aabe66d9b421bccf19b69f1e86b45748ed0ec6dc89a055d030e424123b4"
            );
            assert_eq!(hashes.len(), 875 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "5408ac73e2b995d35a7cef4397f8a91f0109d3ab61318cec153f6612d898df53"
            );
            assert_eq!(header_hashes.len(), 875 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "921c4d1abe9813aad869a1f028b64233cecca922201ed7b9c1b564421b6e798a"
            );
            assert_eq!(ordered_events.len(), 407_904);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "64647b2e98b6559ce89301a80e9f1d42756b13bf57f4d750beadb7e521486554"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "d45c192d85cc6330037c064e5cc9aa9a826efe0967c6f3110afe24c98072baa5"
            );
        }
        if start_height == 41_508 {
            assert_eq!(
                delayed_fees,
                [
                    10_002_000_043_260_720,
                    4_000_800_017_304_288,
                    6_001_200_025_956_432
                ]
            );
            assert_eq!(beneficiaries, [268, 203]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "5da4f8aeb99cc0e0a3c23ed4cbe3115b9c40ff84097cb09e5e9b1b0d2fd7347c"
            );
            assert_eq!(transfers - spent_before, 29);
            assert_eq!(claimed.len(), 0);
            assert!(inherited.is_empty() && commitments.is_empty() && carried.is_empty());
            assert!(pointer_updates.names.is_empty());
            assert_eq!(reused_deadlines, 0);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 29 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "c6fe5829e352753abc52a1eb2b09fdfef03ff443e80b60ae07a9ac4d2ba2e027"
            );
            assert_eq!(hashes.len(), 208 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "5536c59784530af5b82c1975d7ddb757c0155eb112e89272b6179aa2c77abd4c"
            );
            assert_eq!(header_hashes.len(), 208 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "8311563aec1aaacc8bbcf1f169c453aeca50e592875069417e3983c79885a066"
            );
            assert_eq!(ordered_events.len(), 6_454);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "4978e2cd0d630a49dd703f21d97854b44c1ea8099c63f7303928afe242bd1008"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "471fd212f252d1fc99f866b9e9a316c64946059474d07d006a98bb09d0808cd3"
            );
        }
        if start_height == 41_328 {
            assert_eq!(delayed_fees, [324_950, 129_980, 194_970]);
            assert_eq!(beneficiaries, [253, 185]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "50188c19eca6006a9f54d4bfe6f277fed35a188acb4c38c1e320a593a5db1a03"
            );
            assert_eq!(transfers - spent_before, 2_094);
            assert_eq!(claimed.len(), 1);
            assert!(inherited.is_empty() && carried.is_empty());
            let mut created = Vec::new();
            for (&id, &owner) in &commitments {
                let open = trees.names.commitment(id).unwrap().unwrap();
                assert_eq!(open.owner.value, owner.0);
                let when = open.created.to_u64().unwrap();
                assert_eq!(open.expires_by.to_u64(), Ok(when + 300));
                assert!(carried.insert(id, owner).is_none());
                created.push(when);
            }
            created.sort_unstable();
            assert_eq!(created, [41_331, 41_343]);
            assert!(pointer_updates.names.is_empty());
            assert_eq!(reused_deadlines, 0);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 2_098 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "6458f4148b10cac6733f86a0a5cbac69844751a18857d93378fb56f0e32dd3bf"
            );
            assert_eq!(hashes.len(), 1_147 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "ada1f21c2c91dc119d72c224baa4bce5a7b5f47111d2035adc05ced336bd1816"
            );
            assert_eq!(header_hashes.len(), 1_147 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "ab16669a59385f70f708e6bce63c396441ccd0cb29982c3eb236968498d60c01"
            );
            assert_eq!(ordered_events.len(), 466_823);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "72542dd82a6d33111a7fecd0a2eaa52c96be42e93146f8b7a38360f45276a85d"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "a4ce59261d58f1d26f4bc61ba38abae59d3e6237c454be18ca8942a4ba33f3bf"
            );
        }
        if start_height == 41_148 {
            assert_eq!(
                delayed_fees,
                [1_000_002_284_029, 400_000_913_611, 600_001_370_418]
            );
            assert_eq!(beneficiaries, [244, 189]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "263821c0400c338c392f134c3cfd938dfeb5d5383a231f190a455ec76680c8ce"
            );
            assert_eq!(transfers - spent_before, 8);
            assert_eq!(claimed.len(), 1);
            assert!(inherited.is_empty() && carried.is_empty());
            assert_eq!(commitments.len(), 3);
            for (&id, &owner) in &commitments {
                let open = trees.names.commitment(id).unwrap().unwrap();
                assert_eq!(open.owner.value, owner.0);
                assert_eq!(open.created.to_u64(), Ok(41_152));
                assert_eq!(open.expires_by.to_u64(), Ok(41_452));
                assert!(carried.insert(id, owner).is_none());
            }
            assert_eq!(pointer_updates.names.len(), 1);
            assert_eq!(pointer_updates.widths, [1, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [1, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(reused_deadlines, 0);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "56617826fa090f8d67bbdbb1c48a70dda5be133d8d448eee3efec198011d03a6"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 14 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "e18fbda20db9dde3f04675433ed446fa868a560f44c54014f7d5c4f085f67422"
            );
            assert_eq!(hashes.len(), 194 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "61f253986366f56547790d5f9660bdffb5a067a364b27c633cae82581d4cb363"
            );
            assert_eq!(header_hashes.len(), 194 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "954abcfbb23c6772885c1282567fc3b0b1be258c6e3a99158247159148659be8"
            );
            assert_eq!(ordered_events.len(), 2_698);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "889732cbfdcfd8e9d849da3064e7e40b00e4f12f54a382fae3c9a6b1e7dcc0aa"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "71f3925b7cb00fc35752fa46060e1c63dd20eb2fdd3056de8b9e834d5fb3a55f"
            );
        }
        if start_height == 40_968 {
            assert_eq!(
                delayed_fees,
                [
                    5_004_000_043_920_370,
                    2_001_600_017_568_148,
                    3_002_400_026_352_222
                ]
            );
            assert_eq!(beneficiaries, [250, 202]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "cb6f2461c7700bea80c99c88de6f2db0eda2b6ab0d5e9d707a58e9a1a93c9a6b"
            );
            assert_eq!(transfers - spent_before, 32);
            assert_eq!(claimed.len(), 0);
            assert!(inherited.is_empty() && commitments.is_empty() && carried.is_empty());
            assert_eq!(pointer_updates.names.len(), 0);
            assert_eq!(pointer_updates.widths, [0, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [0, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(reused_deadlines, 0);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 33 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "e90e854d429602123c9db308f7c57f029f014f475e5388289fdc78c09eb698b9"
            );
            assert_eq!(hashes.len(), 212 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "47ee258cfa881d1c99e3040d131be66fe651d420d0695b9657d1e928d4b17e6c"
            );
            assert_eq!(header_hashes.len(), 212 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "b573a1ff1d04f2801e6d0c8e0e616c6049b5ed966204cc0b021b2abe48f4b494"
            );
            assert_eq!(ordered_events.len(), 7_471);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "fabe725eb55f1cccddca930d41f2d4ca4e7e2cdb7e5b389e96419dd78ff68644"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "6eb4dfd73cc47911c9a9179435adc512afeb9706b1b4d2cd13caed4eac559e9c"
            );
        }
        if start_height == 40_788 {
            assert_eq!(delayed_fees, [13_509_973, 5_403_989, 8_105_984]);
            assert_eq!(beneficiaries, [233, 189]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "23d70087611e3f3fd618331ce81c887a226fcce6ddd3d9ce12c82a02ce4c0bfb"
            );
            assert_eq!(transfers - spent_before, 2_133);
            assert_eq!(claimed.len(), 1);
            assert!(inherited.is_empty() && commitments.is_empty() && carried.is_empty());
            assert_eq!(pointer_updates.names.len(), 1);
            assert_eq!(pointer_updates.widths, [1, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [1, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(reused_deadlines, 1);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "0f78f755057922232ebb3d40b3c5cda90ba53fb1f29dba5b49bd83e8988b87b2"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 2_136 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "783224d8e6228cd231ce5cf3d5991693f46b39a2f43f402d33ca409e47a72e58"
            );
            assert_eq!(hashes.len(), 1_068 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "a07da9071e01e121d1ade7419950d28dec4fc560ad86fb95bf55f54dd646012b"
            );
            assert_eq!(header_hashes.len(), 1_068 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "fd78afe226e7aac73cbf8349877380d5b59d44039d22441e5eabc1f84f463ba7"
            );
            assert_eq!(ordered_events.len(), 475_078);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "ada4c794650a00b312a488cb2534caf99d1f5ea39c8b46af8908679c35d206ea"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "70e38e4f9ce2b395d39714cf2502968f769616801a2281fbb051f8cf3cd2ad4c"
            );
        }
        if start_height == 40_608 {
            assert_eq!(
                delayed_fees,
                [
                    1_010_000_000_014_801_550,
                    404_000_000_005_920_620,
                    606_000_000_008_880_930
                ]
            );
            assert_eq!(beneficiaries, [238, 200]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "beb7197405c4a17a3e01e51be8610f2dd56d49aaa1d7ca9827f478c6763ae36a"
            );
            assert_eq!(transfers - spent_before, 22);
            assert_eq!(claimed.len(), 29);
            assert!(inherited.is_empty() && commitments.is_empty() && carried.is_empty());
            assert_eq!(pointer_updates.names.len(), 29);
            assert_eq!(pointer_updates.widths, [30, 0, 0, 0]);
            assert_eq!(pointer_updates.targets, [30, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 1);
            assert_eq!(reused_deadlines, 22);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "286ca9eb7bccc36ef2aaf385a685b94760c09b94c6b91baacfb137116d576703"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 111 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "3f8666a118a2280f62bffaedfd28adad3e0b5ef323cee498f446fd3d18e25b2b"
            );
            assert_eq!(hashes.len(), 282 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "1845eff7a1479c14f7a8f32d3361f19819c35c012ebab342e677652499d13072"
            );
            assert_eq!(header_hashes.len(), 282 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "0469f73bd71bb8eccaa550589085f0925829aa0e670bc6937fbe8f43c3f5fe0f"
            );
            assert_eq!(ordered_events.len(), 21_818);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "ab06a73a0b9f9129f0d27de9e59375423a92eb779324fa0ded1f996ef2c413e8"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "289b55e6fc82aa750f4d728af0d2736ab506c8b76ff03a06662b42b1b647db4a"
            );
        }
        if start_height == 40_428 {
            assert_eq!(delayed_fees, [34_082_410, 13_632_964, 20_449_446]);
            assert_eq!(beneficiaries, [227, 187]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "bb624a835745c05850cdad7f12908703fbd400e967f3403b1601526bcc8d8dd4"
            );
            assert_eq!(transfers - spent_before, 604);
            assert_eq!(claimed.len(), 38);
            assert_eq!(self_nonce, 110_289);
            assert_eq!(self_fees, [10, 10, 25, 10, 0]);
            assert!(inherited.is_empty() && commitments.is_empty() && carried.is_empty());
            assert_eq!(pointer_updates.names.len(), 39);
            assert_eq!(pointer_updates.widths, [38, 0, 0, 1]);
            assert_eq!(pointer_updates.targets, [45, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(reused_deadlines, 28);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "bd6787ad561f3da07ab7d42619099393f66cc9129048f24963953eb4f522c059"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 719 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "0847f3b9542d3ad0db370bde077ea09182c03502ee6bfbb7a052551080de8988"
            );
            assert_eq!(hashes.len(), 553 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "fd4a0e9bb20c9784cb02d9417c244069755bf0e37ddfe60b292f48bace3e8391"
            );
            assert_eq!(header_hashes.len(), 553 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "8ba1b42293695ea89c48ca854f836a3f82b9a06fafc90297472aab4997dcb785"
            );
            assert_eq!(ordered_events.len(), 155_738);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "1e3c7ae3459b893d2a7ee304ef1b61563abb165492196a4c52ed5ced751ad9a8"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "50a2e25fc3b5267f50ad0481b95f844f653303de582f81c93c26ead90945052e"
            );
        }
        if start_height == 40_248 {
            assert_eq!(
                delayed_fees,
                [
                    20_000_000_002_626_573,
                    8_000_000_001_050_629,
                    12_000_000_001_575_944
                ]
            );
            assert_eq!(beneficiaries, [232, 191]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "12c35d1b020590a8162f9251449e3e6c12c5347209af55fef3113ed19d983076"
            );
            assert_eq!(transfers - spent_before, 1_651);
            assert_eq!(claimed.len(), 1);
            assert!(inherited.is_empty() && commitments.is_empty() && carried.is_empty());
            assert_eq!(pointer_updates.names.len(), 2);
            assert_eq!(pointer_updates.widths, [2, 0, 0, 5]);
            assert_eq!(pointer_updates.targets, [37, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 5);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "bd29531baf401e4671f3814ca1eaba9411c40ab55bd21900b3e746b03d1150fc"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 1_660 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "f5c85580e913fe6c6efb51a51109fd48b287c28181ddfdaf0a9a8534c2bce724"
            );
            assert_eq!(hashes.len(), 818 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "daf00624891325aa1c9ee4399221f0845abbec24ff03e08dcd20557ff037f5fd"
            );
            assert_eq!(header_hashes.len(), 818 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "d3afca82f769700699973af11de658afd9f57aeee047d2e873482374c034c9ec"
            );
            assert_eq!(ordered_events.len(), 368_264);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "eabbd2710e82f79ebd04c9ec1682ffbc91c8f76607abbc454eafd8ff0707dffd"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "f47c63eb620bac0ef2979b96e883276640cb81a22fdd1571f753fcf217507142"
            );
        }
        if start_height == 40_068 {
            assert_eq!(
                delayed_fees,
                [
                    5_001_000_044_448_870,
                    2_000_400_017_779_548,
                    3_000_600_026_669_322
                ]
            );
            assert_eq!(beneficiaries, [247, 206]);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&payment_bytes).0),
                "bb50666958e6283288cdcd1aa95631c02a2ec32bb0b27d0296fb596026eebe58"
            );
            assert_eq!(transfers - spent_before, 45);
            assert!(
                claimed.is_empty()
                    && inherited.is_empty()
                    && commitments.is_empty()
                    && carried.is_empty()
            );
            assert_eq!(pointer_updates.names.len(), 1);
            assert_eq!(pointer_updates.widths, [0, 0, 0, 1]);
            assert_eq!(pointer_updates.targets, [7, 0, 0]);
            assert_eq!(pointer_updates.unchanged, 0);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&pointer_updates.records).0),
                "f5e03202aa2661c694ff368d0a5006b95f73393644bea9d23d504596367b7f5e"
            );
            let prefixes = &signed_prefixes[prefix_start..];
            let hashes = &block_roots[block_start..];
            assert_eq!(prefixes.len(), 47 * (32 + 8 * 32 + 8));
            assert_eq!(
                hex::encode(ae_crypto::sha256(prefixes).0),
                "9c81e6ac59b83587846788b5b09e8c04d8193df6c854e903569f170a2e3c8cdb"
            );
            assert_eq!(hashes.len(), 224 * 8 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(hashes).0),
                "3c73f98ae3e3eeb070f2c7c4e4bb88a2af0afb9031cfb3e30b6eb525902bc286"
            );
            assert_eq!(header_hashes.len(), 224 * 32);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&header_hashes).0),
                "891eb45b444851e1bacab76d047d5abd08108411b25b3bb9ecaf6f72cff3421b"
            );
            assert_eq!(ordered_events.len(), 10_292);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&ordered_events).0),
                "560f8c013dbaa4775c9ce52f800a661e38f1f9b9f3ca6d24fd535d471850abd8"
            );
            assert_eq!(
                hex::encode(trees.roots().hash().0),
                "b7b3c92ae14e36b76aafa7439b20e86a375ddb7408ce69ae1d14e2b67309cb4f"
            );
        }
        assert_eq!(keys.len(), 181 + 180 * (index + 1));
        assert!(matches!(previous, Header::Key(_)));
        assert_eq!(fees, BigInt::ZERO);
        assert_eq!(gas_fees, 0);
    }
    if fixtures.len() == 1
        && matches!(
            first_header + ae_protocol::coinbase::REWARD_DELAY,
            34_488
                | 34_668
                | 34_848
                | 35_028
                | 35_208
                | 35_388
                | 35_568
                | 35_748
                | 35_928
                | 36_108
                | 36_288
                | 36_468
        )
    {
        let (count, expected) = match first_header + ae_protocol::coinbase::REWARD_DELAY {
            36_468 => {
                assert_eq!(transfers, 2_002);
                assert_eq!(next_channel_nonce, 112);
                assert_eq!(
                    hex::encode(ae_crypto::sha256(&channel_records).0),
                    "db5076980a7f79786ffe6e12768e4732de84d30c21c25eb661a0406beacfff46"
                );
                assert_eq!(updated_names.len(), 172);
                assert_eq!(
                    repeated_updates,
                    [(36_501, 3_061, false, true), (36_504, 3_080, true, false)]
                );
                // Include both expiry indexes at every block, even when only a cache changed.
                assert_eq!(block_roots.len(), 1_576 * 8 * 32);
                assert_eq!(
                    hex::encode(ae_crypto::sha256(&block_roots).0),
                    "79f044292e4a68bb4487ea949227dc84dbe1ba24ca0762c2086abe635cf30b2b"
                );
                (
                    2_524,
                    "99e2f4dba1dc022fd82534b0e92790d7ac1f79b7c501d6cd92e707d6c9519f21",
                )
            }
            36_288 => {
                assert_eq!(next_channel_nonce, 108);
                assert_eq!(
                    hex::encode(ae_crypto::sha256(&channel_records).0),
                    "48febd7a71e189eda9db0c9062f145c6a9f4468bd87ac3d5fbc5c32c3d0fe667"
                );
                assert_eq!(updated_names.len(), 107);
                // Only the last repeated update stays in the same generation.
                assert_eq!(
                    repeated_updates,
                    [
                        (36_290, 3_012, false, true),
                        (36_454, 3_024, false, true),
                        (36_454, 3_035, true, false)
                    ]
                );
                (
                    363,
                    "5373b27935dd28be47ecb2336617d6e192830a29add009d2022ac5424c8e2dac",
                )
            }
            36_108 => (
                1_073,
                "8a81c3a82a5a407beeb2b2bed6a5fd1fd0bd0dbf8d496e7194e6460a3dd10be9",
            ),
            35_928 => {
                assert_eq!(next_channel_nonce, 74);
                assert_eq!(
                    hex::encode(ae_crypto::sha256(&channel_records).0),
                    "041e02ca9ca3bed725206a3b4c7d044dd0ae87a8bae2b1f009a91543b75a06d0"
                );
                (
                    2_075,
                    "f13e47e9e490a3ca098163618a351f31aa5a6e2e04aae4d4f697f16cfc5bd4c1",
                )
            }
            35_748 => {
                // Compare each channel ID and serialized record in the original transaction order.
                assert_eq!(next_channel_nonce, 66);
                assert_eq!(
                    hex::encode(ae_crypto::sha256(&channel_records).0),
                    "a4ac34ade143e9d5687b1e12491e56643549026f05beb41a83205087a0d900be"
                );
                (
                    216,
                    "b3208deb25613c06930380cbebb3629bcb3d9520452d8c18e9cb10b77e8d8d48",
                )
            }
            35_568 => {
                assert_eq!(updated_names.len(), 53);
                // Repeating aezv.test charges the fee and advances the nonce without changing the name.
                // The later updates to ak15.test and ak21.test also renew their expiry.
                assert_eq!(
                    repeated_updates,
                    [
                        (35_670, 2_878, true, false),
                        (35_720, 2_898, false, true),
                        (35_722, 2_895, false, true)
                    ]
                );
                (
                    2_357,
                    "c4d88805b39bcecd3ea8c4a25645373b1b30c0949dec5398ac78a3684acb78d6",
                )
            }
            35_388 => (
                14,
                "d8b640722e523a8404625b373d6a3d1605c1a0749e9ea57e9f70e2448879a8ef",
            ),
            35_208 => (
                123,
                "9260f2303a2e12f2e1e8df86f648d919e2724d57048fea3e78ef89227a59c760",
            ),
            35_028 => (
                2_123,
                "1483cf3ef109bff7d5bbb2b3218d35da1dc6af48a63bf865f53ed04b4dfc1754",
            ),
            34_848 => (
                32,
                "33ddedbbae4163c059a9741429c18e70dac2201bfcfe57e14742ee71231b67d3",
            ),
            34_488 => (
                1_975,
                "50c411624da919decd5bf69e2f45f56b03b808069d2a6c95c3b8fdd28cddc5a8",
            ),
            34_668 => (
                170,
                "3f5bf303a219ac43f58a357e646023b0d228971e4cb582a42568212a9ea7422f",
            ),
            _ => unreachable!(),
        };
        assert_eq!(signed_prefixes.len(), count * (32 + 8 * 32 + 8));
        assert_eq!(hex::encode(ae_crypto::sha256(&signed_prefixes).0), expected);
    }
    if !spend_prefixes.is_empty() {
        let (count, digest) = match first_header + ae_protocol::coinbase::REWARD_DELAY {
            33_948 => (
                9_455,
                "91a33a1187b4bb7f8d771160b9ad1fd15a7595530c3a9c5c8e5ff3d742624a64",
            ),
            34_128 => (
                2_060,
                "f02fb9e8f5e81f5d8b4dde6247dd6a0f2a1ffae5be2011696ea2a7ad780e1d29",
            ),
            _ => panic!("unexpected spend window"),
        };
        assert_eq!(spend_prefixes.len(), count * 72);
        assert_eq!(hex::encode(ae_crypto::sha256(&spend_prefixes).0), digest);
    }
    Replay {
        oracle_changes,
        oracle_cache: trees.oracles.cache_root_hash(),
        payments,
        micros,
        signed,
        events,
        name_changes,
        expiry_only,
        closed,
        peak,
        gas_total,
        finite,
        wide,
        high_fee,
        creations,
        receipts,
        reward_changes,
        budget_hash: hex::encode(ae_crypto::sha256(&budget).0),
        cache_hash: hex::encode(trees.names.cache_root_hash().unwrap().0),
        closing: hex::encode(previous.hash().unwrap().0),
    }
}
