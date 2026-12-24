use super::*;
use ae_chain::block::Block;
use ae_state::{
    StateRoots,
    calls::{Call, Calls},
    contracts::Contract,
};
use std::collections::BTreeMap;

const CHECKPOINTS: [(&str, &str); 6] = [
    (
        "aevm",
        "55c063c196b90986a4411806e26e71dc5da657eb86a3a3e1b934c58fcbe1a14c",
    ),
    (
        "7013",
        "29298920cd393919dc936552ff03f4d4573f3609c8974ebcbe9157b77b14f822",
    ),
    (
        "7061",
        "c688c00854c4ff91edf93a9e5f48fe7074d32bdba025bede5e921b6a1aabd38f",
    ),
    (
        "7134",
        "aa50f43510a04bda3dac9426edcaa6b396248d989c3415ee415e3a36244abb7e",
    ),
    (
        "7150",
        "25dc15a5cdbc2bff269e371ec35795147374b3c3060d31a50155e3daa67013d1",
    ),
    (
        "7662",
        "cac8b38117e34e85719f0feb0d8db11b139c51d6d93825557c46f213cde9b0e8",
    ),
];

pub(super) fn fixture(name: &str, digest: &str) -> Value {
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../ae-storage/tests/fixtures")
        .join(format!("{name}.json"));
    let raw = std::fs::read(file).unwrap();
    assert_eq!(hex::encode(ae_crypto::blake2b_256(&raw).0), digest);
    serde_json::from_slice(&raw).unwrap()
}

// Read only the records used by the production point queries. Both tries
// are rebuilt from the original serialized calls, contracts and store rows.
#[derive(Clone)]
pub(super) struct History {
    data: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    pub(super) tip: Hash256,
    floor: u64,
}

impl ae_trie::NodeReader for History {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        Ok(self.data.get(&repo::key(repo::NODES, hash.0)).cloned())
    }
}
impl repo::Read for History {
    fn source_id(&self) -> u64 {
        1
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        if key == repo::STATUS {
            return Ok(Some(
                repo::Status {
                    revision: 1,
                    tip: Some(self.tip),
                }
                .encode(),
            ));
        }
        if key == repo::GC_STATE && self.floor > 0 {
            return Ok(Some(
                repo::retention::State {
                    epoch: 1,
                    height: self.floor,
                    floors: [self.floor; 8],
                    phase: repo::retention::Phase::Complete,
                    ..Default::default()
                }
                .encode(),
            ));
        }
        Ok(self.data.get(key).cloned())
    }
    fn prefix(&self, _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        panic!("unexpected scan")
    }
    fn range(&self, _: &[u8], _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        panic!("unexpected scan")
    }
    fn visit_range(
        &self,
        _: &[u8],
        _: &[u8],
        _: usize,
        _: &mut repo::Visitor<'_>,
    ) -> Result<(), repo::Error> {
        panic!("unexpected scan")
    }
}

pub(super) struct Case {
    pub(super) tx: Hash256,
    pub(super) parent: Hash256,
    pub(super) block: Hash256,
    pub(super) next_key: Hash256,
    pub(super) created_in_block: bool,
    pub(super) receipt: Value,
}

fn record(row: &Value) -> repo::Record {
    let root = |i: usize| (row["roots"][i] != "").then(|| hash(&row["roots"][i]));
    let roots = repo::Roots {
        state: StateRoots {
            accounts: root(0),
            calls: root(1),
            channels: root(2),
            contracts: root(3),
            names: root(4),
            oracles: root(5),
        },
        names: root(6),
        oracles: root(7),
    };
    assert_eq!(roots.state.hash(), hash(&row["state"]));
    repo::Record {
        roots,
        difficulty: number(&row["cumulative_work"]),
        fees: number(&row["fees"]),
        fraud: row["fraud"].as_bool().unwrap(),
        fork: hash(&row["single_branch_fork_id"]),
    }
}

fn store_block(data: &mut BTreeMap<Vec<u8>, Vec<u8>>, item: &Value) {
    let h = hash(&item["hash"]);
    let raw = bytes(&item["block"]);
    let block = Block::decode(&raw, Default::default()).unwrap();
    assert_eq!(block.hash().unwrap(), h);
    let stored = record(item);
    assert_eq!(
        stored.roots.state.hash().0,
        block.header().common().state_hash
    );
    assert_eq!(
        block.header().common().height,
        item["height"].as_u64().unwrap()
    );
    data.insert(repo::key(repo::BLOCKS, h.0), raw);
    data.insert(repo::key(repo::RECORDS, h.0), stored.encode());
}

impl History {
    pub(super) fn view(&self, tip: Hash256, floor: u64) -> repo::View<Self> {
        repo::View::load(Self {
            data: self.data.clone(),
            tip,
            floor,
        })
        .unwrap()
    }

    pub(super) fn load() -> (Self, Vec<Case>) {
        let mut data = BTreeMap::new();
        let mut calls = Calls::default();
        let mut contracts = Contracts::default();
        let mut cases = Vec::new();
        let mut gas = 0u64;
        let mut settlements = Vec::new();
        let mut tip = Hash256::ZERO;
        let checkpoints = CHECKPOINTS
            .into_iter()
            .map(|(label, digest)| fixture(&format!("mainnet_checkpoint_{label}"), digest));
        let deployments = serde_json::from_slice(include_bytes!(
            "../../../../tests/fixtures/roma_deployments_17147.json"
        ))
        .unwrap();
        for checkpoint in checkpoints.chain(std::iter::once(deployments)) {
            let rows = checkpoint["rows"].as_array().unwrap();
            for (i, row) in rows.iter().enumerate() {
                if row["kind"] == "key" {
                    if gas > 0 {
                        let carried = number(&rows[i - 1]["fees"]);
                        assert_eq!(number(&row["fees"]), carried.add(&gas.into()));
                        settlements.push((row["height"].as_u64().unwrap(), gas));
                        gas = 0;
                    }
                    calls = Calls::default();
                }
                let Some(receipts) = row["contract_receipts"]
                    .as_array()
                    .filter(|rs| !rs.is_empty())
                else {
                    continue;
                };
                let parent = &rows[i - 1];
                let next = rows[i + 1..].iter().find(|r| r["kind"] == "key").unwrap();
                let id = hash(&row["hash"]);
                let height = row["height"].as_u64().unwrap();
                assert_eq!(next["height"], height + 1);
                assert_eq!(record(next).roots.state.calls, None);
                assert_eq!(record(parent).roots.state.calls, calls.root_hash());
                assert_eq!(record(parent).roots.state.contracts, contracts.root_hash());
                for item in [parent, row, next] {
                    store_block(&mut data, item);
                }
                let Block::Micro(m) =
                    Block::decode(&bytes(&row["block"]), Default::default()).unwrap()
                else {
                    panic!()
                };
                assert_eq!(m.header.common.previous_hash, hash(&parent["hash"]).0);
                let mut receipts = receipts.iter();
                let mut activated = std::collections::BTreeSet::new();
                for signed in &m.transactions {
                    let ae_tx::TransactionLeaf::Contract(tx) = signed.transaction().view().leaf()
                    else {
                        continue;
                    };
                    let receipt = receipts.next().unwrap();
                    let tx_id = signed.hash();
                    assert_eq!(tx_id, hash(&receipt["transaction_hash"]));
                    let stored = ae_tx::storage::encode(
                        signed,
                        repo::ReadConfig::default().transaction_record(),
                    )
                    .unwrap();
                    assert!(
                        data.insert(repo::key(repo::TRANSACTIONS, tx_id.0), stored)
                            .is_none()
                    );
                    assert!(
                        data.insert(repo::key(repo::LOCATIONS, tx_id.0), id.0.to_vec())
                            .is_none()
                    );
                    let c = &receipt["contract"];
                    let key = hash(&c["pubkey"]).0;
                    let contract = Contract::deserialize(key, &bytes(&c["encoded"])).unwrap();
                    let store = contents(c);
                    if matches!(tx.operation(), ae_tx::ContractOperation::Create { .. }) {
                        assert!(activated.insert(key));
                        contracts.insert(&contract, &store).unwrap();
                    } else {
                        assert!(contracts.is_contract(key).unwrap());
                        contracts.enter(&contract, &store).unwrap();
                    }
                    let call =
                        Call::deserialize(hash(&receipt["id"]).0, &bytes(&receipt["encoded"]))
                            .unwrap();
                    assert_eq!(call.contract, key);
                    assert_eq!(call.height, height.into());
                    assert_eq!(call.gas_price, 1u64.into());
                    gas += call.gas_used.to_u64().unwrap();
                    calls.insert(&call).unwrap();
                    cases.push(Case {
                        tx: tx_id,
                        parent: hash(&parent["hash"]),
                        block: id,
                        next_key: hash(&next["hash"]),
                        created_in_block: activated.contains(&key),
                        receipt: receipt.clone(),
                    });
                }
                assert!(receipts.next().is_none());
                if height == 7622 && m.transactions.len() == 3 {
                    transfer(row, &m);
                }
                if height == 17147 && m.transactions.len() == 2 {
                    assert!(matches!(
                        m.transactions[0].transaction().view().leaf(),
                        ae_tx::TransactionLeaf::Contract(_)
                    ));
                    assert_eq!(
                        m.transactions[1].transaction().view().leaf().kind(),
                        TransactionKind::NamePreclaim
                    );
                }
                let roots = record(row).roots.state;
                assert_eq!(calls.root_hash(), roots.calls);
                assert_eq!(contracts.root_hash(), roots.contracts);
                if !rows[i + 1..]
                    .iter()
                    .take_while(|r| r["kind"] == "micro")
                    .any(|r| {
                        r["contract_receipts"]
                            .as_array()
                            .is_some_and(|v| !v.is_empty())
                    })
                {
                    assert_eq!(contracts.root_hash(), record(next).roots.state.contracts);
                }
                for (h, v) in calls.tree().store().nodes() {
                    data.insert(repo::key(repo::NODES, h.0), v.clone());
                }
            }
            let last = rows.last().unwrap();
            if last["height"] == 17148 {
                tip = hash(&last["hash"]);
                let stored = record(last);
                assert_eq!(stored.roots.state.calls, None);
                assert_eq!(stored.roots.state.contracts, contracts.root_hash());
                data.insert(repo::key(repo::RECORDS, tip.0), stored.encode());
                data.insert(repo::key(repo::BLOCKS, tip.0), bytes(&last["block"]));
                let identity = repo::Identity::new(
                    &ae_protocol::NetworkProfile::mainnet(),
                    stored.fork,
                    Hash256::ZERO,
                );
                data.insert(repo::IDENTITY.to_vec(), identity.encode());
            }
        }
        assert_eq!(
            settlements,
            [
                (4188, 193),
                (7013, 385),
                (7049, 193),
                (7126, 1383),
                (7133, 1383),
                (7140, 2463),
                (7600, 6537),
                (7623, 28914),
                (7661, 1335),
                (17147, 288),
                (17148, 828),
            ]
        );
        for (h, v) in contracts.tree().store().nodes() {
            data.insert(repo::key(repo::NODES, h.0), v.clone());
        }
        let history = Self {
            data: Arc::new(data),
            tip,
            floor: 0,
        };
        assert_eq!(
            history
                .view(tip, 0)
                .require_header(tip)
                .unwrap()
                .common()
                .height,
            17148
        );
        (history, cases)
    }
}

// Two successive calls transfer 1,337 and 1 to a contract holding one unit.
// The second call spends all 1,339 back to the caller and advances the contract nonce.
fn transfer(row: &Value, m: &ae_chain::block::MicroBlock) {
    let receipts = row["contract_receipts"].as_array().unwrap();
    assert_eq!(receipts.len(), 2);
    let key = hash(&receipts[1]["contract"]["pubkey"]).0;
    let mut paid = Unsigned::from(0u64);
    let mut costs = Unsigned::from(0u64);
    let mut caller = None;
    for (i, receipt) in receipts.iter().enumerate() {
        let ae_tx::TransactionLeaf::Contract(t) = m.transactions[i].transaction().view().leaf()
        else {
            panic!()
        };
        assert_eq!(hash(&receipt["contract"]["pubkey"]).0, key);
        assert_eq!(t.nonce().to_u64().unwrap(), [29, 30][i]);
        assert_eq!(t.amount().to_u64().unwrap(), [1337, 1][i]);
        assert_eq!(*caller.get_or_insert(t.signer()), t.signer());
        paid = paid.add(t.amount());
        costs = costs.add(t.fee()).add(
            &t.gas_price()
                .mul_u64(receipt["public"]["gas_used"].as_u64().unwrap()),
        );
    }
    let delta = |address: [u8; 32]| {
        row["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| hash(&r["key"]).0 == address)
            .unwrap()
    };
    let contract = delta(key);
    let caller = delta(caller.unwrap().0);
    let sent = number(&contract["before"]["balance"]).add(&paid);
    assert_eq!(sent, 1_339u64.into());
    assert_eq!(number(&contract["before"]["nonce"]), 0u64.into());
    assert_eq!(number(&contract["after_state"]["nonce"]), 1u64.into());
    assert_eq!(number(&contract["after_state"]["balance"]), 0u64.into());
    assert_eq!(
        number(&caller["before"]["balance"]).add(&sent),
        number(&caller["after_state"]["balance"])
            .add(&paid)
            .add(&costs)
    );
}

// A force-progress call uses its off-chain round as height and nonce.
// The on-chain receipt is keyed by the signed hash, while retention
// follows the height of the microblock that contains the transaction.
#[test]
fn roma_force_progress_receipt_is_selected_by_mined_hash_and_round() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/roma_force_progress_15291.json"
    ))
    .unwrap();
    let rows = fixture["blocks"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    let mut data = BTreeMap::new();
    for row in rows {
        store_block(&mut data, row);
    }
    let parent = hash(&rows[0]["hash"]);
    let mined = hash(&rows[1]["hash"]);
    let tip = hash(&rows[2]["hash"]);
    let Block::Micro(micro) = Block::decode(&bytes(&rows[1]["block"]), Default::default()).unwrap()
    else {
        panic!()
    };
    assert_eq!(micro.header.common.previous_hash, parent.0);
    assert_eq!(micro.header.common.height, 15_291);
    let next = Block::decode(&bytes(&rows[2]["block"]), Default::default()).unwrap();
    assert_eq!(next.header().common().previous_hash, mined.0);
    assert_eq!(next.header().common().height, 15_292);
    assert_eq!(micro.transactions.len(), 1);
    let signed = &micro.transactions[0];
    let tx_id = signed.hash();
    let kind = signed.transaction().view().kind();
    assert_eq!(kind, TransactionKind::ChannelForceProgress);
    let encoded = api::encode(ApiType::TxHash, &tx_id.0);
    assert_eq!(fixture["hash"], encoded);
    let stored =
        ae_tx::storage::encode(signed, repo::ReadConfig::default().transaction_record()).unwrap();
    data.insert(repo::key(repo::TRANSACTIONS, tx_id.0), stored);
    data.insert(repo::key(repo::LOCATIONS, tx_id.0), mined.0.to_vec());
    let identity = repo::Identity::new(
        &ae_protocol::NetworkProfile::mainnet(),
        record(&rows[0]).fork,
        Hash256::ZERO,
    );
    data.insert(repo::IDENTITY.to_vec(), identity.encode());

    let receipt = &fixture["receipt"];
    let raw = bytes(&receipt["encoded"]);
    let call = Call::deserialize(hash(&receipt["id"]).0, &raw).unwrap();
    assert_eq!(call.contract, tx_id.0);
    assert_ne!(call.contract, hash(&fixture["offchain_contract"]).0);
    assert_eq!(call.nonce, 201u64.into());
    assert_eq!(call.height, 201u64.into());
    assert_eq!(call.gas_price, 1u64.into());
    assert_eq!(call.gas_used, 1_000_000u64.into());
    assert_eq!(call.return_value, b"bad_call_data");
    assert_eq!(record(&rows[1]).fees, 85_180u64.into());
    assert_eq!(record(&rows[2]).fees, 1_085_180u64.into());
    let mut calls = Calls::default();
    calls.insert(&call).unwrap();
    assert_eq!(record(&rows[0]).roots.state.calls, None);
    assert_eq!(record(&rows[1]).roots.state.calls, calls.root_hash());
    assert_eq!(record(&rows[2]).roots.state.calls, None);
    for (h, v) in calls.tree().store().nodes() {
        data.insert(repo::key(repo::NODES, h.0), v.clone());
    }
    let history = History {
        data: Arc::new(data),
        tip,
        floor: 0,
    };
    let op = route(&[b"transactions", encoded.as_bytes(), b"info"]).unwrap();
    let view = history.view(tip, 0);
    let mut reader = Reader::new(&view, Default::default()).unwrap();
    for block in [parent, tip] {
        assert_eq!(
            info::select(signed, block, &mut reader, Default::default()),
            Err(info::Error::CallNotFound)
        );
    }
    let reply = query(&history, &op, 15_291);
    let Reply::Info {
        kind: actual,
        info: Ok(info::Info::Call(selected)),
    } = &reply
    else {
        panic!("missing mined force-progress receipt")
    };
    assert_eq!(*actual, kind);
    assert_eq!(selected.id, call.id);
    assert_eq!(selected.serialize().unwrap(), raw);
    let mut expected = json!({"call_info": receipt["public"]});
    for v3 in [false, true] {
        assert_eq!(
            response_body(render(&op, reply.clone(), v3, false), 200),
            expected
        );
    }
    for key in ["height", "caller_nonce", "gas_price", "gas_used"] {
        expected["call_info"][key] =
            Value::String(receipt["public"][key].as_u64().unwrap().to_string());
    }
    assert_eq!(response_body(render(&op, reply, true, true), 200), expected);
    assert_eq!(
        query(&history, &op, 15_292),
        Reply::Info {
            kind,
            info: Err(info::Error::GarbageCollected)
        }
    );
}
