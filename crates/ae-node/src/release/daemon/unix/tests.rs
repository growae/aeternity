use super::*;

#[tokio::test]
async fn readiness_requires_acknowledgement_and_disconnect_or_timeout_fails() {
    for outcome in ["accept", "reject", "close", "timeout"] {
        let (child, mut parent) = UnixStream::pair().unwrap();
        let task = tokio::spawn(Notification(child).ready_with(Duration::from_millis(100)));
        let mut frame = [0; 72];
        parent.read_exact(&mut frame).await.unwrap();
        assert_eq!(&frame[..4], HEADER);
        assert_eq!(&frame[4..68], crate::release::BUILD.as_bytes());
        assert_eq!(
            u32::from_be_bytes(frame[68..].try_into().unwrap()),
            std::process::id()
        );
        assert!(!task.is_finished());
        match outcome {
            "accept" => parent.write_u8(1).await.unwrap(),
            "reject" => parent.write_u8(0).await.unwrap(),
            "close" => drop(parent),
            _ => (),
        }
        let result = task.await.unwrap();
        assert_eq!(result.is_ok(), outcome == "accept");
        if outcome == "timeout" {
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        }
    }
}

#[tokio::test]
async fn cancelled_startup_reaps_cooperative_and_unresponsive_owned_children() {
    use std::io::{BufRead, BufReader};
    for ignores_term in [false, true] {
        let script = if ignores_term {
            "trap '' TERM; printf 'ready\\n'; exec sleep 30"
        } else {
            "printf 'ready\\n'; exec sleep 30"
        };
        let child = std::process::Command::new("/bin/sh")
            .args(["-c", script])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut owned = Owned(Some(child));
        let pid = rustix::process::Pid::from_raw(owned.child().id() as i32).unwrap();
        let mut ready = String::new();
        BufReader::new(owned.child().stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        assert_eq!(ready, "ready\n");
        owned.cancel_with(Duration::from_millis(50)).await;
        assert_eq!(owned.child().try_wait().unwrap().is_none(), ignores_term);
        drop(owned);
        assert_eq!(
            rustix::process::test_kill_process(pid),
            Err(rustix::io::Errno::SRCH)
        );
    }
}
