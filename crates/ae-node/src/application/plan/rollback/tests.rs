use super::*;
use crate::{
    application::Options,
    bootstrap::configured::Open,
    configuration::{
        Configuration,
        execution::Specification,
        resolution::{Context, Directories},
        updates::CacheError,
    },
    http::DryRunConfig,
    test_execution_profile,
};
use ae_chain::block::Block;
use ae_types::AccountPublicKey;
use serde_json::json;
use std::{
    fs,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

struct Inputs(PathBuf);
impl Drop for Inputs {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// Cuckoo loads the configured whitelist at genesis. Every subsequent key
// uses the on-demand rules in this isolated in-memory profile.
fn fixture() -> (Plan, Open) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "ae-rollback-plan-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&path).unwrap();
    let inputs = Inputs(path);
    let cwd = &inputs.0;
    fs::write(cwd.join("alloc.json"), b"{}").unwrap();
    fs::write(cwd.join("whitelist.json"), b"{}").unwrap();
    let config = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_rollback_plan"},
        "system":{"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":false,"hard_forks":{"1":0},
            "consensus":{"0":{"type":"pow_cuckoo"},"1":{"type":"on_demand"}},
            "garbage_collection":{"enabled":false,"history":200}},
        "sync":{"whitelist_file":"whitelist.json"}
    }))
    .unwrap();
    let context = Arc::new(
        Context::new(Directories {
            home: cwd.to_string_lossy().into(),
            data: cwd.join("data").to_string_lossy().into(),
            log: cwd.join("log").to_string_lossy().into(),
        })
        .unwrap(),
    );
    let profile = Specification::from_value(&test_execution_profile::default_value()).unwrap();
    let options = Options::new(
        cwd.clone(),
        cwd.join("unused"),
        DryRunConfig::new(cwd.join("unused-worker"), cwd.join("dry-run")),
    );
    let load = || Plan::load(&config, context.clone(), &profile, options.clone()).unwrap();
    let genesis = load().bootstrap.identity().unwrap().genesis;
    let encoded = api::encode(ApiType::KeyBlockHash, &genesis.0);
    fs::write(cwd.join("whitelist.json"), json!({"0":encoded}).to_string()).unwrap();
    let plan = load();
    let open = plan
        .bootstrap
        .clone()
        .open(plan.database(), Default::default())
        .unwrap();
    assert!(!open.chain().database().is_persistent());
    assert_eq!(open.chain().identity().genesis, genesis);
    assert_eq!(open.checkpoints().get(&0), Some(&genesis));
    // The plan and cache must continue working without rereading input files.
    (plan, open)
}

fn retain(plan: &Plan, open: &Open) -> Storage {
    Storage::new(
        open.chain(),
        plan.database().to_owned(),
        plan.assembly.core.resilience(),
        plan.assembly.configuration.clone(),
        plan.assembly.snapshot.context(),
    )
    .unwrap()
}

fn append_keys(open: &Open, count: u64) {
    let chain = open.chain();
    let db = chain.database();
    let mut rules = open.pow_rules(3000, Default::default());
    rules.admission.now_ms = 1_000_000;
    open.execution().execution().with_config(|config| {
        for n in 1..=count {
            let view = db.view().unwrap();
            let time = n * 10_000;
            let mut header = repo::pow::key::prepare(
                &view,
                chain.identity(),
                config,
                &rules,
                repo::pow::key::Input {
                    parent: view.status().tip.unwrap(),
                    production: ae_chain::key::candidate::Input {
                        miner: AccountPublicKey([42; 32]),
                        beneficiary: AccountPublicKey([42; 32]),
                        calculation_time: time,
                        release_info: 0,
                    },
                },
                Default::default(),
            )
            .unwrap()
            .finish(time)
            .unwrap();
            ae_consensus::on_demand::seal(&mut header);
            let update = repo::ledger::prepare(
                &view,
                &Block::Key(header),
                config,
                &rules,
                Default::default(),
            )
            .unwrap();
            db.commit(update).unwrap();
        }
    });
}

fn at(
    plan: &Plan,
    storage: &Storage,
    guard: &Transition,
    argv: &[&str],
) -> Result<Rollback, RollbackError> {
    plan.resolve_rollback(storage, guard, Arguments::parse(argv).unwrap())
}

#[test]
fn effective_gc_window_and_loaded_whitelist_survive_rebinding_and_cancellation() {
    let (plan, open) = fixture();
    append_keys(&open, 50);
    let storage = retain(&plan, &open);
    let client = storage.configuration();
    let prior = client.snapshot().unwrap();
    let patch = Configuration::from_value(json!({"chain":{"garbage_collection":{
        "enabled":true, "history":50
    }}}))
    .unwrap();
    let stored = client
        .update(patch.clone(), false, Some(prior.revision), || true)
        .unwrap();
    let guard = client.begin_transition().unwrap();
    assert_eq!(
        client.update(patch, false, None, || true),
        Err(CacheError::Busy)
    );
    let db = storage.database();
    let before = db.view().unwrap().status();
    let genesis = storage.identity().genesis;
    assert!(matches!(
        at(&plan, &storage, &guard, &["-h", "0"]),
        Err(RollbackError::Selection(selection::Error::MarkedForGc {
            height: 0,
            lowest: 1
        }))
    ));
    let boundary = at(&plan, &storage, &guard, &["-h", "1"]).unwrap();
    assert_eq!(boundary.receipt.gc_history, Some(50));
    assert_eq!(boundary.receipt.height, 1);
    let confirmed = at(&plan, &storage, &guard, &["-w", "-b", "invalid"]).unwrap();
    assert!(matches!(confirmed.target, Target::Height(0)));
    assert_eq!(confirmed.receipt.tip, genesis);
    assert_eq!(confirmed.receipt.gc_history, None);
    let binding = plan.clone().bind_reload(&storage, &guard).unwrap();
    let mut calls = 0;
    let error = confirmed
        .commit(&guard, || {
            calls += 1;
            false
        })
        .unwrap_err();
    assert!(error.cancelled());
    assert!(!error.requires_recovery());
    assert_eq!(calls, 1);
    drop(binding);
    guard.commit().unwrap();
    assert_eq!(client.snapshot().unwrap().revision, stored.revision);
    assert_eq!(db.view().unwrap().status(), before);
}

#[test]
fn foreign_or_replaced_guard_and_configuration_drift_reject_before_admission() {
    let (plan, open) = fixture();
    let storage = retain(&plan, &open);
    let (other, other_open) = fixture();
    let foreign = retain(&other, &other_open);
    let before = storage.database().view().unwrap().status();
    let client = storage.configuration();
    let guard = client.begin_transition().unwrap();
    let wrong = foreign.configuration().begin_transition().unwrap();
    assert!(at(&plan, &storage, &wrong, &["-h", "0"]).is_err());
    wrong.commit().unwrap();
    let stale = at(&plan, &storage, &guard, &["-h", "0"]).unwrap();
    guard.commit().unwrap();
    let next = client.begin_transition().unwrap();
    let error = stale
        .commit(&next, || panic!("expired guard admitted"))
        .unwrap_err();
    assert!(error.to_string().contains("transition replaced"));
    let stale = at(&plan, &storage, &next, &["-h", "0"]).unwrap();
    let source = storage.resilience();
    let old = source.configuration().unwrap();
    source
        .publish(
            old,
            ae_chain::resilience::Config {
                depth: old.value.depth + 1,
                ..old.value
            },
            false,
        )
        .unwrap();
    let error = stale
        .commit(&next, || panic!("changed source admitted"))
        .unwrap_err();
    assert!(error.to_string().contains("configuration changed"));
    assert!(!error.requires_recovery());
    next.commit().unwrap();
    assert_eq!(storage.database().view().unwrap().status(), before);
}

#[test]
fn preparation_limits_reject_before_admission_and_without_writes() {
    let (mut plan, open) = fixture();
    plan.assembly.options.storage.recovery.commit_bytes = 0;
    let storage = retain(&plan, &open);
    let guard = storage.configuration().begin_transition().unwrap();
    let before = storage.database().view().unwrap().status();
    let request = at(&plan, &storage, &guard, &["-h", "0"]).unwrap();
    let error = request
        .commit(&guard, || panic!("over-budget update admitted"))
        .unwrap_err();
    assert!(error.to_string().contains("ResourceLimit"));
    assert!(!error.requires_recovery());
    guard.commit().unwrap();
    assert_eq!(storage.database().view().unwrap().status(), before);
}

#[test]
fn verification_requires_the_fresh_event_and_same_tip_revisions_still_expire() {
    let (_plan, open) = fixture();
    let db = open.chain().database();
    let view = db.view().unwrap();
    let update = rollback::prepare(&view, Target::Height(0), Default::default()).unwrap();
    let committed = db.commit(update).unwrap();
    let change = committed.change();
    verify(db, change).unwrap();
    let current = db.view().unwrap();
    assert_eq!(view.status().tip, current.status().tip);
    assert_eq!(view.status().revision + 1, current.status().revision);
    assert!(check_view(&current, view.status(), current.resilience().generation).is_err());
    let mut wrong = change.clone();
    wrong.old_tip = None;
    assert!(verify(db, &wrong).is_err());
}

#[test]
fn acknowledged_text_and_commit_error_classification_are_distinct() {
    let receipt = RollbackReceipt {
        height: 8,
        revision: 20,
        tip: Hash256([1; 32]),
        top_height: 10,
        top_hash: Hash256([2; 32]),
        gc_history: Some(50),
        finalized_above_target: None,
    };
    let top = api::encode(ApiType::KeyBlockHash, &[2; 32]);
    assert_eq!(
        receipt.text(),
        format!(
            "Current top (height: 10): {top}\nGC enabled; History: 50\nRollback complete. Height: 8, Res: ok\n"
        )
    );
    for error in [
        repo::Error::ResourceLimit,
        repo::Error::Conflict,
        repo::Error::PolicyClosed,
    ] {
        assert!(!RollbackError::commit(error).requires_recovery());
    }
    let error = RollbackError::commit(repo::Error::Backend("acknowledgement lost".into()));
    assert!(matches!(error, RollbackError::CommitUncertain(_)));
    assert!(error.requires_recovery());
    assert!(!error.cancelled());
    assert!(
        RollbackError::Verification {
            revision: receipt.revision,
            tip: receipt.tip,
            cause: repo::Error::Corrupt("fresh event")
        }
        .requires_recovery()
    );
}

#[test]
fn rollback_cannot_write_until_the_retained_policy_worker_has_started() {
    let (plan, open) = fixture();
    append_keys(&open, 3);
    let storage = retain(&plan, &open);
    let db = storage.database();
    assert!(!db.policy_ready());
    let before = db.view().unwrap().status();
    let guard = storage.configuration().begin_transition().unwrap();
    let selected = at(&plan, &storage, &guard, &["-w"]).unwrap();
    assert_eq!(selected.receipt.tip, storage.identity().genesis);
    let failed = selected.commit(&guard, || true).unwrap_err();
    assert!(matches!(failed, RollbackError::Rejected(_)));
    assert!(failed.to_string().contains("PolicyClosed"));
    assert_eq!(db.view().unwrap().status(), before);
    guard.commit().unwrap();
}
