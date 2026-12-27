use super::*;

struct NoReads;
impl process::Broker for NoReads {
    type Error = ();
    fn read(&mut self, _: &[u8]) -> Result<Vec<u8>, Self::Error> {
        panic!("mismatched build requested parent state")
    }
}

#[tokio::test]
async fn worker_rejects_older_and_mismatched_builds_before_state_reads() {
    let p = process();
    let (client, owner) = admission::create(admission::Config {
        threads: 1,
        requests: 1,
        bytes: p.reservation(p.input_bytes).unwrap(),
    })
    .unwrap();
    let identity = ae_node::release::identity(ae_node::release::Binary::DryRun);
    let protocol = identity["dry_run_job"].as_str().unwrap().as_bytes();
    assert_eq!(protocol, b"AED9");
    let current = [protocol, ae_node::release::BUILD.as_bytes()].concat();
    let mut cases = vec![current[..67].to_vec()];
    for legacy in [b"AED6", b"AED7", b"AED8"] {
        cases.push([legacy.as_slice(), &current[4..]].concat());
    }
    for position in 4..68 {
        let mut wrong = current.clone();
        wrong[position] ^= 1;
        cases.push(wrong);
    }
    for bytes in cases {
        let done = process::submit(
            &client,
            p.clone(),
            bytes,
            NoReads,
            Timeout::After(Duration::from_secs(5)),
        )
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
        assert!(
            matches!(&done.value.result, Err(process::Error::Exit(status)) if status.code() == Some(94)),
            "{:?}",
            done.value.result
        );
        assert_eq!(
            done.value.observation.as_ref().unwrap().status.code(),
            Some(94)
        );
        drop(done);
        assert_eq!(client.available().0, 1);
    }
    owner.shutdown().await;
}
