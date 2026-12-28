use super::*;
use crate::historical_state::roots;
use ae_state::channels::Channels;
use ae_tx::TransactionKind as Kind;
use ae_types::Hash256;
use std::collections::BTreeSet;

fn check_roots(state: &Trees, expected: &J) {
    let (s, names, oracles) = roots(state);
    let actual = [
        s.accounts,
        s.calls,
        s.channels,
        s.contracts,
        s.names,
        s.oracles,
        names,
        oracles,
    ];
    let expected = expected.as_array().unwrap();
    assert_eq!(actual.len(), expected.len());
    for (root, hash) in actual.into_iter().zip(expected) {
        assert_eq!(root, (!hash.is_null()).then(|| Hash256(key(hash))));
    }
}

#[derive(Default)]
struct History {
    channels: Channels,
    created: BTreeSet<[u8; 32]>,
    removed: BTreeSet<[u8; 32]>,
    counts: [usize; 9],
    transactions: usize,
}

impl History {
    fn check_change(&mut self, tree: &Channels, kind: Kind, change: &J) {
        use Kind::*;
        let id = key(&change["channel"]);
        let pos = match kind {
            ChannelCreate => {
                assert!(self.created.insert(id));
                0
            }
            ChannelDeposit => 1,
            ChannelWithdraw => 2,
            ChannelSnapshotSolo => 3,
            ChannelCloseSolo => 4,
            ChannelSlash => 5,
            ChannelForceProgress => 6,
            ChannelSettle => 7,
            ChannelCloseMutual => 8,
            other => panic!("unexpected channel operation {other:?}"),
        };
        self.counts[pos] += 1;
        assert!(self.created.contains(&id) && !self.removed.contains(&id));
        let record = tree.lookup(id).unwrap();
        if matches!(kind, ChannelSettle | ChannelCloseMutual) {
            assert!(self.removed.insert(id));
            assert!(record.is_none() && change["record"].is_null());
            return;
        }
        let channel = record.unwrap();
        assert_eq!(channel.serialize().unwrap(), bytes(&change["record"]));
        assert_eq!(change["version"], channel.object_version);
        assert_eq!(channel.channel_amount, number(&change["channel_amount"]));
        assert_eq!(channel.round, number(&change["round"]));
        assert_eq!(channel.solo_round, number(&change["solo_round"]));
        assert_eq!(channel.locked_until, number(&change["locked_until"]));
    }

    // Reuse the channel tree built from earlier transactions. The batch
    // replay separately starts from the sparse parent of this microblock.
    fn apply(
        &mut self,
        parent: &Trees,
        ctx: &Context,
        cfg: &transactions::Config<'_>,
        body: &[SignedTransaction<Transaction>],
        step: &J,
    ) {
        let mut state = parent.clone();
        assert_eq!(state.channels.root_hash(), self.channels.root_hash());
        state.channels = std::mem::take(&mut self.channels);
        let mut changes = step["effects"].as_array().unwrap().iter().peekable();
        assert_eq!(body.len(), step["states"].as_array().unwrap().len());
        for (index, tx) in body.iter().enumerate() {
            let gas = step["gas"][index].as_u64().unwrap();
            let result = batch::apply_micro(
                std::slice::from_ref(tx),
                &mut state,
                ctx,
                cfg,
                gas.into(),
                0_u64.into(),
            )
            .unwrap();
            assert_eq!(result.transactions.remaining_gas, Some(0_u64.into()));
            assert_eq!(result.transactions.accepted.len(), 1);
            check_roots(&state, &step["states"][index]);
            if let Some(change) = changes.next_if(|c| c["index"] == index) {
                self.check_change(&state.channels, tx.transaction().view().kind(), change);
            }
            self.transactions += 1;
        }
        assert!(changes.next().is_none());
        self.channels = state.channels;
    }
}

#[test]
fn mainnet_channel_tree_from_first_funding_through_fortuna() {
    let cases: Vec<J> =
        serde_json::from_str(include_str!("../../fixtures/mainnet_channel_history.json")).unwrap();
    let mut history = History::default();
    assert_eq!(cases.len(), 143);
    for case in &cases {
        witness::replay_checked(
            case,
            |_, _, _| {},
            |parent, ctx, cfg, body, step| history.apply(parent, ctx, cfg, body, step),
        );
    }
    assert_eq!(history.transactions, 850);
    assert_eq!(history.counts, [119, 2, 1, 1, 3, 1, 1, 2, 15]);
    assert_eq!(history.created.len(), 119);
    assert_eq!(history.removed.len(), 17);
    for id in history.created {
        assert_eq!(
            history.channels.lookup(id).unwrap().is_none(),
            history.removed.contains(&id)
        );
    }
}
