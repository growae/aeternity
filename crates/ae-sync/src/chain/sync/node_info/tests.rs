use super::*;

#[test]
fn batch_aggregation_retains_exact_payload_budget_and_empty_native_projection() {
    let response = Message::response_ok(
        &Message::new(
            Kind::NodeInfo,
            1,
            BTreeMap::from([
                ("version".into(), Value::Binary(b"v".to_vec())),
                ("revision".into(), Value::Binary(b"r".to_vec())),
                ("vendor".into(), Value::Binary(b"vendor".to_vec())),
                ("os".into(), Value::Binary(b"os".to_vec())),
                ("network_id".into(), Value::Binary(b"ae_mainnet".to_vec())),
                ("verified_peers".into(), Value::Integer(4.into())),
                ("unverified_peers".into(), Value::Integer(7.into())),
            ]),
            Default::default(),
        )
        .unwrap(),
        Default::default(),
    )
    .unwrap();
    // Four copied binaries + two canonical integer byte strings; network_id
    // is received under transport credits but not copied into native output.
    let required = 1 + 1 + 6 + 2 + 1 + 1;
    let bytes = Arc::new(Semaphore::new(required - 1));
    let mut report = Report::default();
    let mut peers = BTreeMap::new();
    assert_eq!(
        append_message(&mut report, &mut peers, 0, &response, &bytes),
        Err(Error::ResourceLimit)
    );
    assert!(
        report.versions.is_none()
            && report.revisions.is_none()
            && report.vendors.is_none()
            && report.os.is_none()
            && report.failed.is_none()
            && report.peers.is_empty()
    );
    assert!(report.memory.is_empty() && peers.is_empty());
    assert_eq!(bytes.available_permits(), required - 1);
    let bytes = Arc::new(Semaphore::new(2 * required));
    append_message(&mut report, &mut peers, 1, &response, &bytes).unwrap();
    append_message(&mut report, &mut peers, 0, &response, &bytes).unwrap();
    assert_eq!(bytes.available_permits(), 0);
    assert_eq!(
        report.versions.as_ref().unwrap(),
        &BTreeMap::from([(b"v".to_vec(), 2)])
    );
    assert_eq!(peers.keys().copied().collect::<Vec<_>>(), vec![0, 1]);
    assert_eq!(
        peers[&0],
        Peers {
            verified: 4.into(),
            unverified: 7.into()
        }
    );
    assert_eq!(
        append_message(&mut report, &mut peers, 2, &response, &bytes),
        Err(Error::ResourceLimit)
    );
    assert_eq!(peers.len(), 2);
    drop(report);
    assert_eq!(bytes.available_permits(), 2 * required);
}
