use super::{Block, J, Unsigned, block, hash, number};
use ae_tx::TransactionLeaf::Spend;

fn image(value: &J, expected: &Unsigned, nonce: u64) {
    assert_eq!(number(&value["balance"]), *expected);
    assert_eq!(number(&value["nonce"]), Unsigned::from(nonce));
}

// Five incoming payments and three withdrawals connect two accounts across
// twenty earlier captures. Check every change without copying old blocks.
pub(super) fn check(previous: &[J], rows: &[J], example: &J) {
    let debit = usize::try_from(example["row"].as_u64().unwrap()).unwrap();
    let total = usize::try_from(example["transitions"].as_u64().unwrap()).unwrap();
    let first = previous.len() + debit - total;
    assert_eq!(previous[first - 1]["height"], example["start"]);
    assert_eq!(previous[first - 1]["kind"], "key");
    let sender = &example["sender"];
    let recipient = &example["recipient"];
    let mut expected = example["transfers"].as_array().unwrap().iter();
    let mut balance = Unsigned::from(0u64);
    let mut credited = Unsigned::from(0u64);
    let mut nonce = 0u64;
    let mut incoming = 0;
    let mut last_credit = 0;
    let history = previous[first..].iter().chain(&rows[..debit]);
    for (offset, row) in history.enumerate() {
        let changes = row["accounts"].as_array().unwrap();
        let paid = changes.iter().find(|a| a["key"] == *recipient);
        let Some(change) = changes.iter().find(|a| a["key"] == *sender) else {
            assert!(paid.is_none());
            continue;
        };
        let sample = expected.next().unwrap();
        assert_eq!(sample["step"], offset + 1);
        let Block::Micro(m) = block(row) else {
            panic!()
        };
        let position = usize::try_from(sample["position"].as_u64().unwrap()).unwrap();
        let signed = &m.transactions[position];
        assert_eq!(signed.hash(), hash(&sample["transaction"]));
        let Spend(tx) = signed.transaction().leaf() else {
            panic!()
        };

        if incoming == 0 {
            assert!(change["before"].is_null());
        } else {
            image(&change["before"], &balance, nonce);
        }
        if let Some(credit) = paid {
            nonce += 1;
            assert_eq!(tx.sender().0, hash(sender).0);
            assert_eq!(tx.recipient().value, hash(recipient).0);
            assert_eq!(tx.nonce(), &Unsigned::from(nonce));
            assert_eq!(tx.ttl(), &Unsigned::from(m.header.common.height + 10));
            assert_eq!(tx.fee(), &Unsigned::from(20_260u64));
            balance = balance.checked_sub(&tx.amount().add(tx.fee())).unwrap();
            if nonce == 1 {
                assert!(credit["before"].is_null());
            } else {
                image(&credit["before"], &credited, 0);
            }
            credited = credited.add(tx.amount());
            image(&credit["after_state"], &credited, 0);
        } else {
            assert_eq!(tx.sender().0, hash(&example["funder"]).0);
            assert_eq!(tx.recipient().value, hash(sender).0);
            balance = balance.add(tx.amount());
            incoming += 1;
            last_credit = offset + 1;
        }
        image(&change["after_state"], &balance, nonce);
    }
    assert!(expected.next().is_none());
    assert_eq!((incoming, nonce), (5, 3));
    assert_eq!(total - last_credit - 1, 9377);
    assert_eq!(balance, Unsigned::from(20u64));
    assert_eq!(credited, Unsigned::from(2_964_199_999_999_939_200u64));
}
