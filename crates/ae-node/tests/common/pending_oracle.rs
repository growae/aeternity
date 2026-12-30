use ae_mempool::pool::{Pool, Signed};
use ae_protocol::oracles::Ttl;
use ae_tx::{OracleOperation, OracleTransaction, Transaction, TransactionLeaf};
use ae_types::{AccountPublicKey, Id, IdTag, Signature, Unsigned};
use std::sync::Arc;

pub(super) fn oracle(sender: AccountPublicKey, query: &[u8], nonce: u8) -> Arc<Signed> {
    oracle_with_fee(sender, query, nonce, 7.into())
}

fn oracle_with_fee(
    sender: AccountPublicKey,
    query: &[u8],
    nonce: u8,
    query_fee: Unsigned,
) -> Arc<Signed> {
    let mut tx = OracleTransaction::new(
        sender,
        OracleOperation::Query {
            oracle: Id::new(IdTag::Oracle, [2; 32]),
            query: query.to_vec(),
            query_fee,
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

pub(super) fn mixed_query(nonce: u8) -> Vec<u8> {
    let mut query = vec![0; ((625 + 3 * usize::from(nonce)) << 10) - 4];
    query.push(nonce);
    let separator = if nonce % 2 == 0 {
        "\u{2028}"
    } else {
        "\u{2029}"
    };
    query.extend_from_slice(separator.as_bytes());
    query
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
    let compare = |pool: Pool, numbers: &str, strings: &str| {
        for (v3, as_strings, expected) in [
            (false, false, numbers),
            (true, false, numbers),
            (true, true, strings),
        ] {
            let (status, body) = request(&pool, sender, v3, as_strings);
            assert_eq!(status, 200);
            assert_eq!(hex::encode(ae_crypto::sha256(&body).0), expected);
        }
    };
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
        (
            vec![0; 640 << 10],
            "1bffa74612a8233502e1cde4396d41f0536fb6195f1d5216752d51589ef3d55c",
            "3669a30fc839ef3ae3cc4c1182ea242a4f2349784133fec9af58e7705689f3a4",
        ),
        (
            vec![0; 682 << 10],
            "f3b57b7eac27aa8721fc46c03559f16a34c1b13457e379026e02bbe5fa9e9c67",
            "bccad003e5167f6f68dbc2fa64bc6a4cd5a65e573befcde42e323eca9eaa0684",
        ),
    ] {
        compare(pool(sender, &query), numbers, strings);
    }
    let mut mixed = Pool::new(Default::default(), Default::default(), 0);
    for nonce in 1..=12u8 {
        mixed
            .force_push(
                oracle(sender, &mixed_query(nonce), nonce),
                Default::default(),
            )
            .unwrap();
    }
    compare(
        mixed,
        "e364da25eed01634e01def35eb2666aecbe74203c9bb13a4feb740c3e3bffdfb",
        "c3a66424b0da5eab6e33b2a1f68ffa6a6e79c64c13c2e9049bc5a2d2e29ce227",
    );

    // The record fits the worker. Converting its arbitrary-precision field
    // exceeds the cumulative work allowance before any output is written.
    let mut pool = Pool::new(Default::default(), Default::default(), 0);
    let fee = Unsigned::from_field_bytes(&[1; 8193]).unwrap();
    pool.force_push(
        oracle_with_fee(sender, b"query", 1, fee),
        Default::default(),
    )
    .unwrap();
    for (v3, strings) in [(false, false), (true, false), (true, true)] {
        let (status, body) = request(&pool, sender, v3, strings);
        assert_eq!(status, 503);
        assert_eq!(body, br#"{"reason":"Temporary overload"}"#);
    }
}
