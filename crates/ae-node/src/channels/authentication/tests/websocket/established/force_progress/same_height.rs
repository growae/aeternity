use super::{Established, Hash256, J, Signed, bytes, open_cases};
use ae_chain::channel::{
    events::Event,
    history::{self, index::Index},
    report::{self, replay},
};

pub(in super::super) mod reconnect;

// Actual successive microblock labels from the eight GA histories.
// The final flag records whether the original watcher's status used
// the earlier transaction after observing the second change.
#[test]
fn same_height_index_and_client_log_match_original_force_progress_callbacks() {
    let pairs = [
        (
            [1_u64, 1, 1],
            "d12525be9f6486192733eab5e8e1ab02127db027a718fa69702dd3cac073acc1",
            "b88cbb395f63725075610d66fcfbd8329fbf1d968f3afaf12b4675c46a17c146",
            true,
        ),
        (
            [1, 1, 2],
            "9758bca8b33f7eddead9dd9493951d17038a05e92cda71b34bfead4e58b34466",
            "b5972f874a7a2c26e9412808a903d0d0b82e287e5ff0478f339f40ccfc2cb02e",
            false,
        ),
        (
            [3, 3, 1],
            "19008457589f98ab4b3f988b8046c98308eaad127c7606faf425a8957a3d975f",
            "2c0812dff177734afb4f2c0f3dde38ed53a6f1adff627a592194b86dbc915125",
            false,
        ),
        (
            [3, 3, 2],
            "c5d31a6af46db68cc1b0d723a9a1ef4684f34a98ba3eb3b7b32a01d4017f0415",
            "3af5e539c3336ff12aedb51bf29a39cf562c81c99a96a2c5b21724ae14140715",
            true,
        ),
        (
            [1, 3, 1],
            "e0d9b53d53c57ac830f1555c9497267d43fc52d6c88d1c0de002d750412df13f",
            "67d7c9cc9590ddc71a0ef7c1005c873cd5a65a18f1a8f7da34bddfe2cae3f3ea",
            true,
        ),
        (
            [1, 3, 2],
            "ca1054efc6e097d56a4dfe64faeb7371939cbb23999419d022817499015aea7e",
            "522ab9aac48ee0ce9e52cdca2938ca4167e5d56db660d4663be37b5e63d54c08",
            true,
        ),
        (
            [3, 1, 1],
            "8b21419ac488e90c02627f5894ffece652fc72250e00da770e75793b9e5acdad",
            "4bc46df23ca730256b7c81ebfd056b426619ed86bcc9f3284637be10a83f1d92",
            true,
        ),
        (
            [3, 1, 2],
            "b0cc15e922668065610e7e509f9d7423c5f5763e4fb7faaf3bb5212cfdcdb676",
            "af37ea27c80c1b313fbd003c7ef968e6055652454a473b5a612ed4d6400f9dec",
            true,
        ),
    ];
    let native = open_cases();
    let cases = native["cases"].as_array().unwrap();
    assert_eq!(cases.len(), pairs.len());
    let mut missing = 0_usize;
    for (row, (key, prior, current, selected_prior)) in cases.iter().zip(pairs) {
        assert_eq!(
            ["initiator_abi", "responder_abi", "first_owner"].map(|k| row[k].as_u64().unwrap()),
            key
        );
        let channel = key_bytes(row["channel_key"].as_str().unwrap());
        let blocks = [prior, current].map(|h| Hash256(key_bytes(h)));
        let txs = signed_pair(row).map(|tx| tx.hash());
        assert_ne!(txs[0], txs[1]);
        for (height, selected) in [(50_u64, selected_prior), (51, false)] {
            let mut index = Index::default();
            let mut reports = report::Log::default();
            index
                .record(channel, 50.into(), blocks[0], &[txs[0]])
                .unwrap();
            let first = index.latest(channel).unwrap().unwrap().entry;
            assert_eq!(first.transaction, txs[0]);
            for client in [1, 2] {
                assert!(send(&mut reports, channel, client, first.transaction));
            }
            index
                .record(channel, height.into(), blocks[1], &[txs[1]])
                .unwrap();
            let last = index.latest(channel).unwrap().unwrap().entry;
            let pos = if selected { 0 } else { 1 };
            assert_eq!(last.block, blocks[pos]);
            assert_eq!(last.transaction, txs[pos]);
            for client in [1, 2] {
                let delivered = send(&mut reports, channel, client, last.transaction);
                assert_eq!(delivered, !selected);
                missing += usize::from(!delivered);
            }
            // A new subscriber has no duplicate to suppress.
            assert!(send(&mut reports, channel, 3, last.transaction));
        }
    }
    assert_eq!(missing, 12);
}

fn key_bytes(value: &str) -> [u8; 32] {
    hex::decode(value).unwrap().try_into().unwrap()
}

pub(in super::super) fn signed_pair(row: &J) -> [Signed; 2] {
    [0_usize, 1].map(|i| Signed::decode(&bytes(&row["steps"][i]["signed"])).unwrap())
}

fn send(log: &mut report::Log<u8>, channel: [u8; 32], client: u8, tx: Hash256) -> bool {
    let mut called = false;
    let delivered = log
        .deliver(report::Key { channel, client }, tx, || {
            called = true;
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(delivered, called);
    delivered
}

// Resolve the actual mined pair before resuming cooperative updates. Block
// hashes may change independently of the retained original comparison.
pub(super) fn check_replay(world: &Established, row: &J, anchor: ae_chain::repository::Status) {
    let database = world.world.fixture.database();
    let view = database.view().unwrap();
    let revision = view.status().revision;
    let channel = key_bytes(row["channel_key"].as_str().unwrap());
    let txs = signed_pair(row);
    let blocks = txs
        .each_ref()
        .map(|tx| view.location(tx.hash()).unwrap().unwrap());
    assert_eq!(blocks[1], world.world.fixture.top());
    let tops = blocks.map(|block| replay::metadata(&view, block).unwrap());
    assert_eq!(tops[1].previous, blocks[0]);
    assert_eq!(tops[0].height, tops[1].height);
    let mut catch_up =
        history::Cursor::between(&view, channel, anchor, view.status(), Default::default())
            .unwrap();
    let page = catch_up.next_page(&view, Default::default()).unwrap();
    assert!(page.complete);
    assert_eq!(page.entries.len(), 2);
    let suffix = history::read_committed(
        &view,
        channel,
        history::Stop::Transaction(txs[0].hash()),
        Default::default(),
    )
    .unwrap();
    assert_eq!(
        suffix.entries,
        vec![history::Entry {
            block: blocks[1],
            transaction: txs[1].hash()
        }]
    );

    let mut index = Index::default();
    let mut reports = report::Log::default();
    for (i, entry) in page.entries.iter().enumerate() {
        assert_eq!(entry.block, blocks[i]);
        assert_eq!(entry.transaction, txs[i].hash());
        let event = Event {
            channel,
            transaction: entry.transaction,
            kind: ae_tx::TransactionKind::ChannelForceProgress,
        };
        assert_eq!(
            view.channel_events(blocks[i]).unwrap().unwrap(),
            vec![event]
        );
        let mut live = replay::Cursor::for_watcher(
            &view,
            revision,
            tops[i],
            channel,
            index.clone(),
            vec![event],
        )
        .unwrap();
        let observed = live.next_page(&view, Default::default()).unwrap().unwrap();
        let restored =
            replay::query(&view, revision, tops[i], channel, index, vec![event]).unwrap();
        let expected_channel = hex::decode(row["steps"][i]["channel"].as_str().unwrap()).unwrap();
        for result in [&observed, &restored] {
            let [(replay::Notification::Change(change), _)] = result.notifications.as_slice()
            else {
                panic!("expected one channel change")
            };
            assert_eq!(change.channel_id, channel);
            assert_eq!(change.latest.block, blocks[i]);
            assert_eq!(change.latest.transaction.as_ref(), &txs[i]);
            assert_eq!(change.channel.serialize().unwrap(), expected_channel);
            let latest = result.status.as_ref().unwrap().latest.as_ref().unwrap();
            assert_eq!(latest.block, blocks[i]);
            assert_eq!(latest.transaction.as_ref(), &txs[i]);
            assert_eq!(
                result.index.latest(channel).unwrap().unwrap().entry.block,
                blocks[0].max(blocks[i])
            );
        }
        let latest = observed.status.as_ref().unwrap().latest.as_ref().unwrap();
        for client in [1, 2] {
            assert!(send(
                &mut reports,
                channel,
                client,
                latest.transaction.hash()
            ));
        }
        index = restored.index;
    }
}
