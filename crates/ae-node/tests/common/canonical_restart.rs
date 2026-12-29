// The parent owns the lab. Each child opens the same configured database,
// exits without running destructors or performs the last joined shutdown.
use super::*;
use std::{mem::ManuallyDrop, process::Command, time::Instant};

const STEP: &str = "AE_TEST_CERES_REOPEN_STEP";
pub(super) const EXIT_AFTER_COMMIT: i32 = 76;

pub(super) fn run_stage(
    lab: &Lab,
    child_name: &str,
    [profile, context, step]: [usize; 3],
    final_step: usize,
) -> repo::Status {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .current_dir(&lab.0)
        .args(["--exact", child_name, "--ignored", "--nocapture"])
        .env(STEP, format!("{profile}:{context}:{step}"))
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
    repo::Status::decode(&std::fs::read(marker).unwrap()).unwrap()
}

pub(super) fn open() -> (ManuallyDrop<Lab>, [usize; 3]) {
    let args = std::env::var(STEP).unwrap();
    let params = args
        .split(':')
        .map(|v| v.parse().unwrap())
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let root = std::env::current_dir().unwrap();
    assert!(
        root.join("data/aecore/.genesis/accounts_test.json")
            .is_file()
    );
    (ManuallyDrop::new(Lab(root)), params)
}
