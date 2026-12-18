// The two original on-demand histories share their funding blocks. The
// divergent attachments use the same GA owner and contract address. Keep
// both branches in one database across Iris, Ceres and two changes of tip.
use super::*;

const PREFIX: usize = 215;
const FIRST_ALTERNATE: usize = 19;
const RESUME: usize = 37;

fn index(n: &J) -> usize {
    usize::try_from(n.as_u64().unwrap()).unwrap()
}

struct History {
    rows: Vec<J>,
    ids: Vec<Hash256>,
    txs: Vec<(usize, SignedTransaction<Transaction>)>,
    trace: J,
}

impl History {
    fn new(primary: &J, alternate: &J, trace: J) -> Self {
        let a = &primary["blocks"].as_array().unwrap()[PREFIX..];
        let b = &alternate["blocks"].as_array().unwrap()[PREFIX..];
        assert_eq!(a[2]["hash"], b[2]["hash"]);
        assert_ne!(a[3]["hash"], b[3]["hash"]);
        let mut rows = a[..FIRST_ALTERNATE].to_vec();
        rows.extend_from_slice(&b[3..21]);
        rows.extend_from_slice(&a[FIRST_ALTERNATE..]);
        let ids: Vec<_> = rows.iter().map(|r| hash(&r["hash"])).collect();
        assert_eq!(ids.len(), 220);
        assert_eq!(trace["tips"].as_array().unwrap().len(), ids.len());
        for (i, row) in rows.iter_mut().enumerate() {
            let tip = index(&trace["tips"][i]);
            row["observed_top"] = rows_hash(ids[tip]);
            row["canonical"] = json!(i == tip);
            if (FIRST_ALTERNATE..RESUME).contains(&i) {
                row["fork_id"] = rows_hash(ids[FIRST_ALTERNATE]);
            }
        }
        let txs = trace["transactions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|j| {
                let i = index(j);
                let Block::Micro(mut m) = block(&rows[i]) else {
                    panic!("expected micro block")
                };
                assert_eq!(m.transactions.len(), 1);
                let tx = m.transactions.pop().unwrap();
                assert_eq!(
                    tx.hash(),
                    hash(&rows[i]["transaction_observations"][0]["transaction_hash"])
                );
                (i, tx)
            })
            .collect::<Vec<_>>();
        assert_eq!(txs.len(), 18);
        assert_eq!(trace["refused"], json!([19, 20, 22, 23]));
        assert_eq!(trace["proof"], json!([19]));
        Self {
            rows,
            ids,
            txs,
            trace,
        }
    }

    fn observe(&self, db: &ae_storage::Database, step: usize) {
        let view = db.view().unwrap();
        let pool = db.pool_view().unwrap();
        let tip = index(&self.trace["tips"][step]);
        assert_eq!(view.status().tip, Some(self.ids[tip]));
        view.verify_tip().unwrap();
        assert_eq!(
            view.require_record(self.ids[tip])
                .unwrap()
                .roots
                .state
                .hash(),
            hash(&self.rows[tip]["state"])
        );
        let alternate = (FIRST_ALTERNATE..RESUME).contains(&tip);
        for (i, id) in self.ids[..=step].iter().enumerate() {
            let selected = i < 3 || (FIRST_ALTERNATE..RESUME).contains(&i) == alternate;
            assert_eq!(
                view.is_canonical(*id).unwrap(),
                selected,
                "stage {step} row {i}"
            );
        }
        let state = self.trace["locations"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .find(|s| index(&s["start"]) <= step)
            .unwrap();
        let loc = state["locations"].as_array().unwrap();
        assert_eq!(loc.len(), self.txs.len());
        let mut members = vec![];
        for ((i, tx), target) in self.txs.iter().zip(loc) {
            let id = tx.hash();
            let expected = match target.as_str() {
                Some("not_found") => Location::Unknown,
                Some("none") => Location::Deleted,
                Some("mempool") => {
                    members.push(id);
                    Location::Pool
                }
                None => {
                    assert_eq!(*i, index(target));
                    Location::Block(self.ids[*i])
                }
                _ => panic!("unknown native location"),
            };
            let mined = if let Location::Block(h) = expected {
                Some(h)
            } else {
                None
            };
            assert_eq!(view.location(id).unwrap(), mined);
            assert_eq!(pool.location(id).unwrap(), expected, "stage {step} row {i}");
            assert_eq!(
                pool.transaction(id).unwrap().map(|t| t.encode()),
                (*i <= step).then(|| tx.encode())
            );
        }
        members.sort();
        assert_eq!(pool.members(32).unwrap(), members, "stage {step}");
        let proof = view.discovered_proof(self.ids[0]).unwrap();
        if step < index(&self.trace["proof"][0]) {
            assert!(proof.is_none());
        } else {
            let proof = proof.unwrap();
            assert_eq!(proof.first, block(&self.rows[FIRST_ALTERNATE]).header());
            assert_eq!(proof.second, block(&self.rows[3]).header());
        }
    }

    fn historical_calls(
        &self,
        db: &ae_storage::Database,
        stage: usize,
        primary: &J,
        alternate: &J,
    ) {
        use ae_chain::transaction_info::{Error, Ga, Info, repository::Reader, select};
        use ae_state::calls::Call;

        let fixtures = [primary, alternate];
        let branches = fixtures.map(|f| f.get("ga_forks").unwrap_or(&f["ga_aevm"]));
        let view = db.view().unwrap();
        let tip = index(&self.trace["tips"][stage]);
        let current = branches[usize::from((FIRST_ALTERNATE..RESUME).contains(&tip))];
        // aec_chain:get_ga_call uses the current account, then the requested
        // block's calls. The authorization function changes at each switch.
        let owner = AccountPublicKey(hash(&current["owner"]).0);
        let top = view.trees(self.ids[tip], Default::default()).unwrap();
        let account = top.accounts.lookup(owner).unwrap().unwrap();
        let auth = account.authorization().unwrap();
        assert_eq!(auth.contract.value, hash(&current["contract"]).0);
        assert_eq!(auth.function, bytes(&current["auth_fun"]));

        let mut reader = Reader::new(&view, Default::default()).unwrap();
        // The ninth call on each branch is the resumed spend at height 201.
        let count = if stage < 38 { 8 } else { 9 };
        for k in 0..count {
            let pair = [&self.txs[k], &self.txs[9 + k]];
            for side in 0..2 {
                let (row, tx) = pair[side];
                let (_, other) = pair[1 - side];
                let step = &branches[side]["steps"][k + 1];
                assert!(*row <= stage);
                let block = self.ids[*row];
                assert_eq!(block, hash(&step["hash"]));
                let receipt = &step["calls"][0];
                let id = hash(&receipt["id"]);
                let encoded = bytes(&receipt["encoded"]);
                let call = Call::deserialize(id.0, &encoded).unwrap();
                assert_eq!(call.serialize().unwrap(), encoded);
                assert_eq!(
                    ae_node::http::transaction::calls::call(&call, Default::default()).unwrap(),
                    receipt["public"]
                );
                let expected = if k == 0 {
                    // Same attachment ID on both branches, different gas.
                    assert_eq!(id, hash(&branches[1 - side]["steps"][1]["calls"][0]["id"]));
                    let gas = if fixtures[side].get("ga_forks").is_some() {
                        56u64
                    } else {
                        74
                    };
                    assert_eq!(call.gas_used, gas.into());
                    Info::Call(Box::new(call))
                } else {
                    // aec_chain:get_ga_call projects the stored receipt. Both
                    // successful and failed inner spends expose only the type.
                    Info::Ga {
                        call: Ga {
                            caller: call.caller,
                            call_id: id,
                            height: call.height,
                            gas_price: call.gas_price,
                            gas_used: call.gas_used,
                            return_type: call.return_type,
                            return_value: call.return_value,
                        },
                        inner: Box::new(Info::Type(TransactionKind::Spend)),
                    }
                };
                let actual = select(tx, block, &mut reader, Default::default()).unwrap();
                assert_eq!(actual, expected, "stage {stage} row {row}");
                // Either attachment resolves by the same ID at this block.
                // The other branch's meta transaction has a different auth ID.
                let crossed = select(other, block, &mut reader, Default::default());
                let wanted = if k == 0 {
                    Ok(expected)
                } else {
                    Err(Error::CallNotFound)
                };
                assert_eq!(crossed, wanted, "stage {stage} row {row}");
            }
        }
    }

    fn change(&self, i: usize, c: &repo::Change) {
        let mut detached = vec![];
        let mut attached = vec![];
        let ancestor = match i {
            35 => {
                detached.extend((3..19).rev());
                attached.extend(19..=35);
                Some(self.ids[2])
            }
            39 => {
                detached.extend((19..=36).rev());
                attached.extend(3..19);
                attached.extend(37..=39);
                Some(self.ids[2])
            }
            _ if index(&self.trace["tips"][i]) == i => {
                attached.push(i);
                c.old_tip
            }
            _ => None,
        };
        assert_eq!(c.ancestor, ancestor);
        let path = |v: &[usize]| v.iter().map(|j| self.ids[*j]).collect::<Vec<_>>();
        assert_eq!(c.detached, path(&detached));
        assert_eq!(c.attached, path(&attached));
        // The location matrix covers the 18 conflicting transactions.
        // Change journals also confirm the two common funding spends.
        let tx = |j: &usize| match block(&self.rows[*j]) {
            Block::Key(_) => None,
            Block::Micro(m) => {
                assert_eq!(m.transactions.len(), 1);
                Some(m.transactions[0].hash())
            }
        };
        assert_eq!(
            c.requeue,
            detached.iter().filter_map(tx).collect::<Vec<_>>()
        );
        let confirmed = attached
            .iter()
            .rev()
            .filter_map(|j| tx(j).map(|t| (t, self.ids[*j])))
            .collect::<Vec<_>>();
        assert_eq!(c.confirm, confirmed);
    }
}

fn rows_hash(id: Hash256) -> J {
    J::String(hex::encode(id.0))
}

async fn check_height_limit(handle: &node::Handle, db: &ae_storage::Database, row: &J) {
    let b = block(row);
    let id = b.hash().unwrap();
    let head = b.header();
    let before = db.view().unwrap().status();
    let cursor = db.events().cursor();
    let pool = db.pool_view().unwrap().revision();
    let ticket = handle
        .importer()
        .unwrap()
        .import_block(b.encode().unwrap(), ae_consensus::headers::timestamp(&head))
        .unwrap();
    let failure = within(ticket.wait()).await.unwrap_err();
    assert_eq!(
        failure.error,
        ae_sync::chain::Error::Policy {
            height: head.common().height,
            top: 200
        }
    );
    assert_eq!(failure.progress, Some(Default::default()));
    let view = db.view().unwrap();
    assert!(view.record(id).unwrap().is_none());
    assert_eq!(view.status(), before);
    assert_eq!(db.events().cursor(), cursor);
    assert_eq!(db.pool_view().unwrap().revision(), pool);
}

pub async fn replay(run: usize) {
    let text = include_str!("../fixtures/ga_switch_canonical.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(text.as_bytes()).0),
        "9e3a0779d5a8d513ef39093816fd19a32d4e2682e8dd6be43d18910608f0517d"
    );
    let trace: J = serde_json::from_str(text).unwrap();
    assert_eq!(trace["schema"], 1);
    let digests = &trace["inputs"];
    let base = (
        include_str!("../fixtures/fortuna_lima_canonical.json"),
        digests[0].as_str().unwrap(),
    );
    let fate = ga_forks::fixture([
        base,
        (
            include_str!("../fixtures/ga_fate_forks_canonical_tail.json"),
            digests[1].as_str().unwrap(),
        ),
    ]);
    let aevm = ga_aevm::fixture([
        base,
        (
            include_str!("../fixtures/ga_aevm_forks_canonical_tail.json"),
            digests[2].as_str().unwrap(),
        ),
    ]);
    for name in ["owner", "sponsor", "contract"] {
        assert!(fate["ga_forks"][name].is_string());
        assert_eq!(fate["ga_forks"][name], aevm["ga_aevm"][name]);
    }
    let (primary, alternate) = if run < 2 { (fate, aevm) } else { (aevm, fate) };
    let spec = profile::specification(&trace["profiles"][run]);
    let history = History::new(&primary, &alternate, trace);
    let lab = lab_for(&primary, Protocol::Ceres);
    let mut changes: Vec<repo::Change> = vec![];
    let mut status = None;
    let mut start = 0;
    let mut old: Option<(ae_storage::events::Reader, ae_storage::events::Cursor)> = None;
    // Reopen at the two equal-work ties, across each switch, and around
    // maturity of the rewards belonging to the competing generations.
    for end in [
        18, 19, 23, 34, 35, 36, 37, 38, 39, 209, 210, 211, 214, 215, 218, 219,
    ] {
        let (owner, settings) = prepared(&lab, Protocol::Ceres, &spec);
        let db = owner.configured().chain().database().clone();
        let weak = Arc::downgrade(&db);
        // Genesis publishes once at creation. Reopening starts a new event stream.
        assert_eq!(db.events().info().records, usize::from(start == 0));
        if let Some((reader, cursor)) = old.take() {
            assert!(reader.info().closed);
            assert!(matches!(
                db.events().after(&cursor, 1),
                Err(ae_storage::events::Error::WrongSource)
            ));
        }
        if let Some(previous) = status {
            assert_eq!(db.view().unwrap().status(), previous);
            history.observe(&db, start - 1);
            if matches!(start - 1, 34 | 35 | 38 | 39) {
                history.historical_calls(&db, start - 1, &primary, &alternate);
            }
            for change in &changes {
                assert_eq!(
                    db.view().unwrap().event(change.revision).unwrap().as_ref(),
                    Some(change)
                );
            }
        } else {
            assert_eq!(db.view().unwrap().status().revision, 1);
            let genesis = db.view().unwrap().event(1).unwrap().unwrap();
            assert_eq!(genesis.inserted, Some(hash(&primary["blocks"][0]["hash"])));
            assert_eq!(genesis.old_tip, None);
            verify(&db, &primary["blocks"][0]);
        }
        let running = owner.launch(settings, || Ok(Default::default())).unwrap();
        let mut handle = running.handle();
        let result = AssertUnwindSafe(async {
            ready(&mut handle).await;
            assert!(handle.connections().is_none());
            if start == 0 {
                for r in &primary["blocks"].as_array().unwrap()[1..PREFIX] {
                    changes.push(import(&handle, &db, r).await);
                }
            } else {
                history.observe(&db, start - 1);
            }
            for i in start..=end {
                let row = &history.rows[i];
                let change = if history.trace["refused"]
                    .as_array()
                    .unwrap()
                    .contains(&json!(i))
                {
                    check_height_limit(&handle, &db, row).await;
                    history.observe(&db, i - 1);
                    import_as(&handle, &db, row, Origin::Synced).await
                } else {
                    import(&handle, &db, row).await
                };
                history.change(i, &change);
                history.observe(&db, i);
                changes.push(change);
            }
        })
        .catch_unwind()
        .await;
        status = Some(db.view().unwrap().status());
        let exit = within(running.shutdown()).await.unwrap();
        let terminal = exit.status();
        let events = db.events();
        let cursor = events.cursor();
        drop((handle, exit, db));
        assert!(
            terminal.joined && terminal.failure.is_none(),
            "{terminal:?}"
        );
        assert!(weak.upgrade().is_none());
        assert!(events.info().closed);
        old = Some((events, cursor));
        if let Err(panic) = result {
            std::panic::resume_unwind(panic)
        }
        start = end + 1;
    }
    let (opened, _) = prepared(&lab, Protocol::Ceres, &spec);
    let db = opened.configured().chain().database();
    assert_eq!(db.view().unwrap().status(), status.unwrap());
    assert_eq!(changes.len(), 434);
    for change in &changes {
        assert_eq!(
            db.view().unwrap().event(change.revision).unwrap().as_ref(),
            Some(change)
        );
    }
    history.observe(db, 219);
    for row in primary["blocks"].as_array().unwrap() {
        verify(db, row);
    }
    for row in &history.rows[FIRST_ALTERNATE..RESUME] {
        verify_record(db, row);
    }
    if run < 2 {
        ga_forks::verify(db, &primary)
    } else {
        ga_aevm::verify(db, &primary)
    }
}
