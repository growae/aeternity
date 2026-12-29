use super::*;
use ae_state::transport::{Limits, Proofs};
use ae_tx::TransactionKind as Kind;

fn id(kind: ApiType, value: &J) -> [u8; 32] {
    api::decode_as(kind, value.as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap()
}

// The stored proof belongs to the first microblock of a later Ceres
// generation. Bind it to the signed header independently of the replay.
fn check_proof_header(root: [u8; 32]) {
    let anchor: J = serde_json::from_str(include_str!(
        "../../../fixtures/mainnet_fate_continuity_anchor.json"
    ))
    .unwrap();
    let decode =
        |name: &str| Header::decode(&bytes(&anchor[name]), HeaderMode::ProofOfWork).unwrap();
    let opening = decode("opening");
    let micro = decode("micro");
    let (Header::Key(k), Header::Micro(m)) = (&opening, &micro) else {
        panic!("wrong proof anchor type")
    };
    let key_hash = id(ApiType::KeyBlockHash, &anchor["key_hash"]);
    assert_eq!(opening.hash().unwrap().0, key_hash);
    assert_eq!(
        micro.hash().unwrap().0,
        id(ApiType::MicroBlockHash, &anchor["micro_hash"])
    );
    let height = anchor["height"].as_u64().unwrap();
    assert_eq!(k.common.height, height);
    assert_eq!(
        k.common.version,
        NetworkProfile::mainnet().scheduled_protocol_at(height) as u32
    );
    assert_eq!(m.common.height, height);
    assert_eq!(m.common.version, k.common.version);
    assert_eq!(m.common.previous_hash, key_hash);
    assert_eq!(m.common.previous_key_hash, key_hash);
    assert!(ae_crypto::verify_ed25519(
        &AccountPublicKey(k.miner),
        &micro.signature_bytes().unwrap(),
        &Signature(m.signature)
    ));
    assert_eq!(m.common.state_hash, root);
}

// The later proof is independent of the account refreshes used to start
// each microblock. Neither contract code nor store entries are refreshed.
fn check_final_store(state: &Trees, fixture: &J, contract: [u8; 32]) {
    let limits = Limits::default();
    let raw = api::decode_as(ApiType::Poi, fixture["proof"].as_str().unwrap()).unwrap();
    let proof = Proofs::deserialize(&raw, limits).unwrap();
    assert_eq!(proof.serialize(limits).unwrap(), raw);
    assert_eq!(proof.hash().0, key(&fixture["root"]));
    check_proof_header(proof.hash().0);
    let address = AccountPublicKey(contract);
    let account = state.accounts.lookup(address).unwrap().unwrap();
    proof.verify_account(address, &account, limits).unwrap();
    let record = state.contracts.record(contract).unwrap().unwrap();
    let cells = state
        .contracts
        .read_store(contract)
        .unwrap()
        .contents()
        .unwrap();
    assert_eq!(cells.len(), 12);
    proof
        .verify_contract(contract, &record, &cells, limits)
        .unwrap();
}

// Check the whole signed body against its header before projecting the
// selected contract calls and spends onto the observed participants.
#[test]
fn iris_authorization_store_survives_ceres_and_a_partial_batch() {
    let data: J = serde_json::from_str(include_str!(
        "../../../fixtures/mainnet_fate_continuity.json"
    ))
    .unwrap();
    let cases = data["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 41);
    let owner = AccountPublicKey(id(ApiType::AccountPubkey, &data["owner"]));
    let contract = id(ApiType::ContractPubkey, &data["contract"]);
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut state = empty();
        let mut height = 0;
        let mut bodies = 0;
        let mut calls = 0;
        let mut spends = Vec::new();
        let mut pairs = Vec::new();
        for case in cases {
            let h = case["context"]["height"].as_u64().unwrap();
            assert!(h >= height);
            if h != height {
                state.calls.prune();
                height = h;
            }
            let step = &case["step"];
            let full = body(case);
            bodies += full.len();
            let indices: Vec<usize> = serde_json::from_value(step["indices"].clone()).unwrap();
            assert!(indices.windows(2).all(|p| p[0] < p[1]));
            if indices.len() > 1 {
                pairs.push((h, indices.clone()));
            }
            let selected: Vec<_> = indices.iter().map(|i| full[*i].clone()).collect();
            for tx in &selected {
                match tx.transaction().view().kind() {
                    Kind::PayingFor => {
                        assert_eq!(h, 753_070);
                        assert_eq!(tx.transaction().leaf().kind(), Kind::GaAttach);
                    }
                    Kind::ContractCall => calls += 1,
                    Kind::GaMeta => {
                        assert_eq!(tx.transaction().leaf().kind(), Kind::Spend);
                        spends.push((h, case["context"]["protocol"].as_u64().unwrap()));
                    }
                    _ => panic!("unexpected transaction"),
                }
            }
            refresh(&mut state, step);
            check_changes(&mut state, case, profile, &selected);
            let account = state.accounts.lookup(owner).unwrap().unwrap();
            assert_eq!(account.authorization().unwrap().contract.value, contract);
        }
        assert_eq!((height, bodies, calls), (968_444, 153, 36));
        assert_eq!(pairs, [(801_382, vec![18, 23])]);
        assert_eq!(
            spends,
            [
                (758_695, 5),
                (799_470, 5),
                (801_382, 5),
                (893_290, 5),
                (968_444, 6)
            ]
        );
        check_final_store(&state, &data, contract);
    }
}
