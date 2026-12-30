use ae_mempool::pool::{Pool, Signed};
use ae_protocol::oracles::Ttl;
use ae_tx::{OracleOperation, OracleTransaction, Transaction, TransactionLeaf};
use ae_types::{AccountPublicKey, Id, IdTag, Signature};
use std::sync::Arc;

pub(super) fn oracle(sender: AccountPublicKey, query: &[u8], nonce: u8) -> Arc<Signed> {
    let mut tx = OracleTransaction::new(
        sender,
        OracleOperation::Query {
            oracle: Id::new(IdTag::Oracle, [2; 32]),
            query: query.to_vec(),
            query_fee: 7.into(),
            query_ttl: Ttl::Delta(10.into()),
            response_ttl: 20.into(),
        },
    )
    .unwrap();
    tx.set_nonce(u64::from(nonce).into());
    tx.set_fee(4_000_000_000_000_000u64.into());
    let signed = Signed::new(
        Transaction::new(TransactionLeaf::Oracle(tx)),
        vec![Signature([nonce; 64])],
    );
    Arc::new(signed)
}

fn pool(sender: AccountPublicKey, query: &[u8]) -> Pool {
    let mut pool = Pool::new(Default::default(), Default::default(), 0);
    for nonce in 1..=12u8 {
        pool.force_push(oracle(sender, query, nonce), Default::default())
            .unwrap();
    }
    pool
}

// Original GetPendingAccountTransactionsByPubkey and GetPendingTransactions
// produced identical bodies. Check every byte including order and encoded_tx.
pub(super) fn check(request: impl Fn(&Pool, AccountPublicKey, bool, bool) -> (u16, Vec<u8>)) {
    let sender = AccountPublicKey([1; 32]);
    for (query, numbers, strings) in [
        (
            vec![b'Q'; 128 << 10],
            "a4014e1779089c8dbfa924fb0a3e527296ab3adda793f5aaeee018883c8f6012",
            "74871ac861ee122a29b11278d8080767ed6ed5a94d4c167b2c555341bd7eabbc",
        ),
        (
            "query:\"\\\n\0\u{2028}\u{2029}".as_bytes().repeat(8192),
            "b681839d4d901625d2543ea036f3c5d75da10950431b34ae51834e5354e8207c",
            "df4fa78f86b9f0c6aa498fc0b9a8c14860962a5fd4e08ad56d42232f130bd5d2",
        ),
        (
            vec![0; 128 << 10],
            "7bc3c84220a250c873262ca5c5ee088260dfa3436f48a1b23105f0fb44371ee7",
            "f53dfbddbe887d55cc0caa4554558a54c560ee7d0adc4f58223eee0735d988bb",
        ),
        (
            vec![0; 256 << 10],
            "8cfa1ddbf95781264bc3a27e49d60f662257d9df715cdd37400dac9941f8f133",
            "677f8e221a7fbab0cf6f2c1b35d3354bceafbfd75f03c36c5a89906dd65423c8",
        ),
        (
            vec![0; 512 << 10],
            "a9e718193bd62e399fe08fe650ed6d3e315ec99d8681c9c846f5ac6fffcb09a1",
            "0f2a08131b5842712120ce45b7c986832ad18d77a326e53f268363a1c9384872",
        ),
    ] {
        let pool = pool(sender, &query);
        for (v3, as_strings, expected) in [
            (false, false, numbers),
            (true, false, numbers),
            (true, true, strings),
        ] {
            let (status, body) = request(&pool, sender, v3, as_strings);
            assert_eq!(status, 200);
            assert_eq!(hex::encode(ae_crypto::sha256(&body).0), expected);
        }
    }
    // This larger snapshot fits the pool read but exceeds the combined
    // response and work allowance. Never return a truncated success.
    let pool = pool(sender, &vec![0; 640 << 10]);
    for (v3, strings) in [(false, false), (true, false), (true, true)] {
        let (status, body) = request(&pool, sender, v3, strings);
        assert_eq!(status, 503);
        assert_eq!(body, br#"{"reason":"Temporary overload"}"#);
    }
}
