use super::*;
use crate::test_socket as socket;
use std::io::{BufRead, BufReader};

#[tokio::test]
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
async fn crashed_root_keeps_group_identity_until_surviving_descendants_are_killed() {
    let directory = socket::Directory::new();
    let directory = Directory::create(directory.path().parent().unwrap()).unwrap();
    let mut command = std::process::Command::new("/bin/sh");
    command
        .args(["-c", "sleep 30 & printf '%s\\n' \"$!\"; exit 7"])
        .process_group(0)
        .stdout(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let descendant = line.trim().parse::<i32>().unwrap();
    let (_sender, state) = watch::channel(monitor::Status {
        ready: 0,
        beat: Instant::now(),
        orderly: false,
    });
    let mut process = Process {
        child,
        reaped: false,
        monitor: None,
        state,
        directory,
    };
    let end = Instant::now() + Duration::from_secs(5);
    while process.status().unwrap().is_none() {
        assert!(Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(process.status().unwrap(), Some(false));
    assert!(!process.reaped);
    let descendant = rustix::process::Pid::from_raw(descendant).unwrap();
    assert!(rustix::process::test_kill_process(descendant).is_ok());
    process.stop(Duration::ZERO).await.unwrap();
    assert!(process.reaped);
    let end = Instant::now() + Duration::from_secs(5);
    while rustix::process::test_kill_process(descendant).is_ok() {
        assert!(Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
async fn stopped_term_ignoring_child_keeps_liveness_until_owned_kill() {
    let directory = socket::Directory::new();
    let directory = Directory::create(directory.path().parent().unwrap()).unwrap();
    let mut command = std::process::Command::new("/bin/sh");
    command
        .args(["-c", "trap '' TERM; printf 'ready\\n'; exec sleep 30"])
        .process_group(0)
        .stdout(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line, "ready\n");
    let (_sender, state) = watch::channel(monitor::Status {
        ready: 0,
        beat: Instant::now(),
        orderly: false,
    });
    let mut process = Process {
        child,
        reaped: false,
        monitor: None,
        state,
        directory,
    };
    let pid = rustix::process::Pid::from_raw(process.id() as i32).unwrap();
    rustix::process::kill_process(pid, rustix::process::Signal::STOP).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(process.status().unwrap(), None);
    assert_eq!(process.status().unwrap(), None);
    let started = Instant::now();
    process.stop(Duration::from_millis(100)).await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(100));
    assert!(process.reaped);
    assert_eq!(
        rustix::process::test_kill_process(pid),
        Err(rustix::io::Errno::SRCH)
    );
}
