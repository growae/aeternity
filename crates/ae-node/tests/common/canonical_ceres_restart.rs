// Use the same signed histories as the joined tests. The parent owns the
// temporary chain directory across all child exits.
use super::*;
use std::{mem::ManuallyDrop, process::Command, time::Instant};

const STEP: &str = "AE_TEST_CERES_REOPEN_STEP";
const EXIT_AFTER_COMMIT: i32 = 76;

fn cuts(first: usize) -> Vec<Stage> {
    let mut cuts = Vec::new();
    for &(side, last, switch) in stages(first) {
        // In the naming-first order the final switch is followed by a
        // long stretch on the same branch. Reopen at the switch itself.
        if let Some(index) = switch.filter(|&i| i < last) {
            cuts.push((side, index, switch));
            cuts.push((side, last, None));
        } else {
            cuts.push((side, last, switch));
        }
    }
    cuts
}

fn check_restarts(profile: usize, first: usize) {
    let (maps, _) = histories();
    let lab = lab_for(&maps, Protocol::Ceres);
    let child_name = format!("{}::open_stage", module_path!().split_once("::").unwrap().1);
    let final_step = cuts(first).len() + 1;
    for step in 0..=final_step {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .current_dir(&lab.0)
            .args(["--exact", &child_name, "--ignored", "--nocapture"])
            .env(STEP, format!("{profile}:{first}:{step}"))
            .spawn()
            .unwrap();
        let until = Instant::now() + Duration::from_secs(120);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= until {
                let _ = child.kill();
                let _ = child.wait();
                panic!("Ceres child timed out at stage {step}")
            }
            std::thread::sleep(Duration::from_millis(15));
        };
        assert_eq!(
            status.code(),
            Some(if step == final_step {
                0
            } else {
                EXIT_AFTER_COMMIT
            }),
            "stage {step}"
        );
        // A filtered-out child would also return zero on the final read.
        let marker = lab.0.join(format!("checked-{step}"));
        let status = repo::Status::decode(&std::fs::read(marker).unwrap()).unwrap();
        if step == final_step {
            assert_eq!(status.revision, 455);
            assert_eq!(status.tip, Some(id(&maps["blocks"][438])));
        }
    }
}

#[test]
fn interrupted_maps_first_profile_0() {
    check_restarts(0, MAPS)
}
#[test]
fn interrupted_maps_first_profile_1() {
    check_restarts(1, MAPS)
}
#[test]
fn interrupted_names_first_profile_0() {
    check_restarts(0, NAMES)
}
#[test]
fn interrupted_names_first_profile_1() {
    check_restarts(1, NAMES)
}

#[tokio::test]
#[ignore = "one bounded stage invoked by a process restart controller"]
async fn open_stage() {
    let args = std::env::var(STEP).unwrap();
    let [profile, first, step]: [usize; 3] = args
        .split(':')
        .map(|v| v.parse().unwrap())
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    assert!(first <= 1 && profile <= 1);
    let stages = cuts(first);
    assert!(step <= stages.len() + 1);
    let root = std::env::current_dir().unwrap();
    assert!(
        root.join("data/aecore/.genesis/accounts_test.json")
            .is_file()
    );
    let lab = ManuallyDrop::new(Lab(root));
    let (maps, names) = histories();
    let branches = [&maps, &names].map(|f| f["blocks"].as_array().unwrap().as_slice());
    let spec = profile::specification(&maps["fate_profiles"][profile]);
    let (owner, settings) = prepared(&lab, Protocol::Ceres, &spec);
    let db = owner.configured().chain().database().clone();
    let mut state = Competition {
        branches,
        first,
        leader: first,
        last: [CUT; 2],
        confirmed_through: [CUT; 2],
    };
    let marker = lab.0.join(format!("checked-{step}"));
    assert!(!marker.exists());
    // A fresh database publishes genesis once. Reopening must not republish it.
    assert_eq!(db.events().info().records, usize::from(step == 0));
    if step == 0 {
        assert_eq!(db.view().unwrap().status().revision, 1);
        assert_eq!(
            db.view().unwrap().status().tip,
            Some(id(&branches[first][0]))
        );
    }

    // Derive the expected journal from the original lead changes, independently
    // of the recovered canonical flags, pool and transaction locations.
    let mut revision = (CUT + 1) as u64;
    if step > 0 {
        let view = db.view().unwrap();
        assert_eq!(
            view.status().encode(),
            std::fs::read(lab.0.join(format!("checked-{}", step - 1))).unwrap()
        );
        for &(side, last, switch) in &stages[..step - 1] {
            for i in state.last[side] + 1..=last {
                revision += 1;
                let expected = state.expect(side, i, switch == Some(i), revision);
                assert_eq!(view.event(revision).unwrap(), Some(expected));
                let mut original = branches[side][i].clone();
                if side != first {
                    original["fork_id"] = branches[side][START]["hash"].clone();
                }
                verify_record(&db, &original);
            }
        }
        assert_eq!(view.status().revision, revision);
        assert!(view.event(revision + 1).unwrap().is_none());
        view.verify_tip().unwrap();
        state.observe(&db);
        if step > stages.len() {
            assert_eq!(state.last, [438, 265]);
            assert_eq!(
                db.pool_view().unwrap().members(32).unwrap().len(),
                if first == MAPS { 12 } else { 13 }
            );
            naming::verify(&db, &names);
            super::super::super::verify(&db, &maps);
        }
    }

    let running = owner.launch(settings, || Ok(Default::default())).unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    assert!(handle.connections().is_none());
    if step == 0 {
        for row in &branches[first][1..=CUT] {
            import(&handle, &db, row).await;
        }
    } else {
        state.observe(&db);
        // Query before accepting any new blocks, including after the final
        // interruption. A block import could mask an incomplete pool restore.
        assert_eq!(db.events().info().records, 0);
        live::check(&handle, &db, &state).await;
        if step > stages.len() {
            let exit = within(running.shutdown()).await.unwrap();
            let terminal = exit.status();
            assert!(
                terminal.joined && terminal.failure.is_none(),
                "{terminal:?}"
            );
            let status = db.view().unwrap().status();
            assert_eq!(status.tip, Some(state.tip()));
            assert_eq!(status.revision, revision);
            assert_eq!(db.events().info().records, 0);
            state.observe(&db);
            std::fs::write(marker, status.encode()).unwrap();
            return;
        }
        let (side, last, switch) = stages[step - 1];
        for i in state.last[side] + 1..=last {
            revision += 1;
            let expected = state.expect(side, i, switch == Some(i), revision);
            let mut row = branches[side][i].clone();
            if side != first {
                row["fork_id"] = branches[side][START]["hash"].clone();
            }
            row["observed_top"] = json!(hex::encode(expected.new_tip.0));
            row["canonical"] = json!(side == state.leader);
            assert_eq!(import(&handle, &db, &row).await, expected);
            // Preserve the immediate post-commit exit at each cut. Its live
            // sample runs on the next launch, before another import.
            if i != last && sampled(side, i) {
                state.observe(&db);
                live::check(&handle, &db, &state).await;
            }
        }
    }
    let status = db.view().unwrap().status();
    assert_eq!(status.revision, revision);
    assert_eq!(status.tip, Some(state.tip()));
    std::fs::write(marker, status.encode()).unwrap();
    // Keep all owners live. No join, close or database destructor runs here.
    std::process::exit(EXIT_AFTER_COMMIT)
}
