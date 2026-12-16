use super::*;

#[test]
fn returned_peer_errors_coalesce_by_native_reason_and_keep_binary_refusals_distinct() {
    use ae_p2p::requests;
    let mut report = Report::default();
    let mut peers = BTreeMap::new();
    let reason = b"disconnected";
    let bytes = Arc::new(Semaphore::new(reason.len()));
    for (index, error) in [
        net::Error::RequestFailed(requests::Failure::Disconnected),
        net::Error::Request(requests::Error::AlreadyPending),
        net::Error::Request(requests::Error::Disconnected),
        net::Error::Closed,
        net::Error::RequestFailed(requests::Failure::Timeout),
    ]
    .into_iter()
    .enumerate()
    {
        append(
            &mut report,
            &mut peers,
            index,
            Err(runtime_failure(error)),
            &bytes,
        )
        .unwrap();
    }
    let response =
        Message::response_error(Kind::NodeInfo, reason.to_vec(), Default::default()).unwrap();
    append_message(&mut report, &mut peers, 5, &response, &bytes).unwrap();
    let failed = report.failed.as_ref().unwrap();
    assert_eq!(failed.len(), 5);
    assert!(failed.contains(&(Failure::Disconnected, 2)));
    assert!(failed.contains(&(Failure::RequestAlreadyInProgress, 1)));
    assert!(failed.contains(&(Failure::NoConnection, 1)));
    assert!(failed.contains(&(Failure::RequestTimeout, 1)));
    assert!(failed.contains(&(Failure::Refused(reason.to_vec()), 1)));
    assert!(peers.is_empty() && report.versions.is_none());
    assert_eq!(
        runtime_failure(net::Error::Busy),
        Failure::Runtime(net::Error::Busy)
    );
    assert_eq!(bytes.available_permits(), 0);
    drop(report);
    assert_eq!(bytes.available_permits(), reason.len());
}

#[tokio::test(start_paused = true)]
async fn unread_ticket_uses_reply_time_and_releases_late_report_credits() {
    let (send, mut requests) = mpsc::channel(1);
    let client = Client {
        send,
        slots: Arc::new(Semaphore::new(1)),
        maximum_timeout: DEFAULT_TIMEOUT,
    };
    let ask = || {
        client
            .request(DEFAULT_TIMEOUT, deadline(DEFAULT_TIMEOUT).unwrap())
            .unwrap()
    };
    let bytes = Arc::new(Semaphore::new(1));
    let make_report = || {
        let mut report = Report::default();
        reserve(&mut report, &bytes, 1).unwrap();
        report
    };

    let timely = ask();
    requests.try_recv().unwrap().respond(Ok(make_report()));
    tokio::time::advance(DEFAULT_TIMEOUT + Duration::from_millis(1)).await;
    let timely = timely.wait().await.unwrap();
    assert_eq!(client.slots.available_permits(), 0);
    assert_eq!(bytes.available_permits(), 0);
    drop(timely);

    let late = ask();
    tokio::time::advance(DEFAULT_TIMEOUT + Duration::from_millis(1)).await;
    assert_eq!(client.slots.available_permits(), 0);
    requests.try_recv().unwrap().respond(Ok(make_report()));
    assert_eq!(client.slots.available_permits(), 1);
    assert_eq!(bytes.available_permits(), 1);
    assert!(matches!(late.wait().await, Err(Error::Timeout)));

    let stopped = ask();
    requests.try_recv().unwrap().respond(Err(Error::Closed));
    assert!(matches!(stopped.wait().await, Err(Error::Closed)));
    let expired = ask();
    tokio::time::advance(DEFAULT_TIMEOUT + Duration::from_millis(1)).await;
    requests.try_recv().unwrap().respond(Err(Error::Closed));
    assert!(matches!(expired.wait().await, Err(Error::Timeout)));
    assert_eq!(client.slots.available_permits(), 1);
}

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
