use super::*;
use std::{collections::VecDeque, io::ErrorKind};

// Share acceptance precedes chain admission. At a consensus transition the
// accepted block can be the last Cuckoo block, so there may be no further job.
// None is terminal: the caller checks the committed height and drops the socket.
pub(super) fn next(
    peer: &mut BufReader<TcpStream>,
    jobs: &mut VecDeque<Value>,
    mut complete: impl FnMut() -> bool,
) -> Option<Value> {
    struct RestoreTimeout(TcpStream, Option<Duration>);
    impl Drop for RestoreTimeout {
        fn drop(&mut self) {
            let _ = self.0.set_read_timeout(self.1);
        }
    }
    let _restore = RestoreTimeout(
        peer.get_ref().try_clone().unwrap(),
        peer.get_ref().read_timeout().unwrap(),
    );
    peer.get_ref()
        .set_read_timeout(Some(Duration::from_millis(25)))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut frame = Vec::new();
    loop {
        if complete() {
            return None;
        }
        assert!(Instant::now() < deadline, "neither job nor block arrived");
        if let Some(job) = jobs.pop_front() {
            return Some(job);
        }
        // read_until can append a fragment before reporting a timeout. Keep it
        // until the newline arrives, including across multiple timed-out reads.
        match peer.read_until(b'\n', &mut frame) {
            Ok(0) => panic!("Stratum connection closed before block admission"),
            Ok(_) => {
                assert_eq!(frame.last(), Some(&b'\n'), "incomplete Stratum packet");
                let value: Value = serde_json::from_slice(&frame).unwrap();
                frame.clear();
                if value["method"] == "mining.notify" {
                    return Some(value);
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) => {}
            Err(error) => panic!("Stratum read failed: {error}"),
        }
    }
}

fn pair() -> (BufReader<TcpStream>, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    (BufReader::new(client), listener.accept().unwrap().0)
}

#[test]
fn committed_share_finishes_without_another_job() {
    let (mut peer, mut server) = pair();
    writeln!(server, "{}", json!({"id":3,"result":true})).unwrap();
    let mut jobs = VecDeque::new();
    assert_eq!(reply(&mut peer, 3, &mut jobs)["result"], true);
    let timeout = peer.get_ref().read_timeout().unwrap();
    let mut polls = 0;
    assert!(
        next(&mut peer, &mut jobs, || {
            polls += 1;
            polls == 2
        })
        .is_none()
    );
    assert_eq!(polls, 2);
    assert_eq!(peer.get_ref().read_timeout().unwrap(), timeout);
    // Completion also takes precedence over an already queued stale job.
    jobs.push_back(json!({"method":"mining.notify"}));
    assert!(next(&mut peer, &mut jobs, || true).is_none());
    assert_eq!(jobs.len(), 1);
}

#[test]
fn fragmented_job_survives_repeated_read_timeouts() {
    let (mut peer, mut server) = pair();
    let timeout = peer.get_ref().read_timeout().unwrap();
    server.write_all(b"{\"method\":\"mining.").unwrap();
    let mut polls = 0;
    let value = next(&mut peer, &mut VecDeque::new(), || {
        polls += 1;
        if polls == 3 {
            server.write_all(b"notify\",\"params\":[1]}\n").unwrap();
        }
        false
    });
    assert_eq!(value, Some(json!({"method":"mining.notify","params":[1]})));
    assert_eq!(polls, 3);
    assert_eq!(peer.get_ref().read_timeout().unwrap(), timeout);
}
