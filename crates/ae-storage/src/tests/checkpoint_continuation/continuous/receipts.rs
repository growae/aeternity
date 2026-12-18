use super::*;
use crate::pool::Stored;
use ae_chain::transaction_info::{self, Error, Info, repository::Reader};
use ae_codec::api::{self, ApiType};
use ae_mempool::pool::Location;

// Resolve by transaction hash, as in a mined transaction info request. The
// current tip's calls tree no longer has any of these historical receipts.
pub(super) fn check(view: &repo::View<Snapshot<'_>>) {
    let cases: Vec<J> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/roma_call_info.json"
    ))
    .unwrap();
    let stored = Stored::load(view.clone()).unwrap();
    let mut observed = Vec::new();
    for case in cases {
        let expected = &case["transaction"];
        let key = api::decode_as(ApiType::TxHash, expected["hash"].as_str().unwrap()).unwrap();
        let hash = Hash256(key.try_into().unwrap());
        let (Location::Block(block), signed) = stored.find_transaction(hash).unwrap().unwrap()
        else {
            panic!("missing canonical location for {hash:?}");
        };
        assert_eq!(signed.hash(), hash);
        assert_eq!(
            api::encode(ApiType::Transaction, &signed.encode()),
            expected["encoded_tx"]
        );
        assert_eq!(
            api::encode(ApiType::MicroBlockHash, &block.0),
            expected["block_hash"]
        );
        assert!(view.is_canonical(block).unwrap());
        let header = view.require_header(block).unwrap();
        let height = header.common().height;
        assert_eq!(height, expected["block_height"].as_u64().unwrap());

        let mut reader = Reader::new(stored.chain(), Default::default()).unwrap();
        let tx = signed.transaction().view();
        assert!(tx.layers().is_empty());
        let mut limits = transaction_info::Limits {
            layers: 0,
            work_bytes: tx.leaf().wire_size() + 128 * signed.signatures().len(),
        };
        let Info::Call(call) =
            transaction_info::select(&signed, block, &mut reader, limits).unwrap()
        else {
            panic!("expected receipt for {hash:?}");
        };
        assert_eq!(hex::encode(call.id), case["call_id"]);
        assert_eq!(call.serialize().unwrap(), bytes(&case["call"]));
        assert_eq!(call.height, height.into());
        observed.push((height, tx.kind()));
        limits.work_bytes -= 1;
        assert_eq!(
            transaction_info::select(&signed, block, &mut reader, limits),
            Err(Error::ResourceLimit)
        );

        // The call is absent before inclusion and pruned by the next key.
        for absent in [
            Hash256(header.common().previous_hash),
            view.canonical_key(height + 1).unwrap().unwrap(),
            view.status().tip.unwrap(),
        ] {
            assert_eq!(
                transaction_info::select(&signed, absent, &mut reader, Default::default()),
                Err(Error::CallNotFound),
                "{hash:?} at {absent:?}"
            );
        }
    }
    assert_eq!(
        observed,
        [
            (4187, ContractCreate),
            (7012, ContractCreate),
            (7012, ContractCall),
            (7048, ContractCreate),
            (7125, ContractCreate),
            (7132, ContractCreate),
            (7139, ContractCall),
        ]
    );
}
