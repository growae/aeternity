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
    let current = [b"AED6".as_slice(), ae_node::release::BUILD.as_bytes()].concat();
    let mut cases = vec![b"AED5".to_vec(), b"AED6".to_vec(), current[..67].to_vec()];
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
