use super::*;
use ae_sync::chain::Error::Busy;

// The peer is withholding generation two. Keep it in flight throughout
// both requests, including the later selected-top sample in GetStatus.
pub(super) async fn verify(handle: &node::Handle, address: SocketAddr, progress: f64) {
    let importer = handle.importer().unwrap();
    let selected = importer.top_key().unwrap().wait().await.unwrap().selected;
    let hash = api::encode(ApiType::KeyBlockHash, selected.key.as_ref());
    let before = importer.available();
    for version in ["v3", "v2"] {
        // GetCurrency and GetNodeSettings retain this ordinary reservation
        // through output. The active generation holds the other 80 MiB.
        let ordinary = importer
            .service_work(48 << 20)
            .unwrap()
            .submit(|| ())
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        assert_eq!(importer.available().1, 0);
        assert!(matches!(importer.top_key(), Err(Busy)));
        assert!(matches!(importer.current(), Err(Busy)));
        let snapshot = importer
            .current_header(48 << 20, |_| ())
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        assert!(matches!(importer.current_header(0, |_| ()), Err(Busy)));
        let (release, keep) = if version == "v3" {
            (snapshot, ordinary)
        } else {
            // Exhaust the bounded admission allowance without exhausting
            // the outer request deadline or losing the live height marker.
            let (code, headers, body) =
                tokio::time::timeout(Duration::from_secs(1), get(address, "/v3/status"))
                    .await
                    .unwrap();
            assert_eq!((code, body), (503, json!({"reason":"Temporary overload"})));
            assert_eq!(headers["retry-after"], "3");
            assert_eq!(headers["x-ae-height"], selected.height.to_string());
            (ordinary, snapshot)
        };
        let path = format!("/{version}/status");
        let query = get(address, &path);
        tokio::pin!(query);
        tokio::select! {
            result = &mut query => panic!("{path} returned while both readers were held: {result:?}"),
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
        drop(release);
        let (code, headers, body) = query.await;
        assert_eq!(code, 200, "{path}: {body}");
        assert_eq!(headers["x-ae-height"], selected.height.to_string());
        assert_eq!(body["syncing"], true);
        assert_eq!(body["sync_progress"], json!(progress));
        assert_eq!(body["top_key_block_hash"], hash);
        assert_eq!(body["top_block_height"], selected.height);
        drop(keep);
        assert_eq!(importer.available(), before);
        // This weight can only fit the dedicated reader until the download
        // completes. Verify both samples released it after output.
        importer
            .current_header(48 << 20, |_| ())
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
}

pub(super) async fn pending_reply(
    address: SocketAddr,
    owner: &ae_sync::chain::sync::Handle,
    syncing: bool,
) {
    use ae_sync::chain::sync::{Error, statistics};
    let live = owner.progress().unwrap().wait().await.unwrap();
    assert_eq!(live.syncing, syncing);
    for version in ["v2", "v3"] {
        let (code, _, status) = get(address, &format!("/{version}/status")).await;
        assert_eq!(code, 200, "{version} status while awaiting peer: {status}");
        assert_eq!(status["syncing"], syncing);
        let (code, _, progress) = get(address, &format!("/{version}/sync-status")).await;
        if syncing {
            // Before the first generation there is a task but no statistics
            // window. aec_sync_stats:get_estimate/2 fails on hd(undefined).
            // GetStatus itself does not depend on this estimate.
            assert_eq!(live.target, 3);
            assert_eq!(status["sync_progress"], json!(live.percent));
            assert_eq!(
                owner.estimate(live.task.unwrap()),
                Err(Error::Statistics(statistics::Error::UndefinedEstimate))
            );
            assert_eq!(
                (code, progress),
                (500, json!({"reason":"Internal server error"}))
            );
        } else {
            assert_eq!(
                (code, progress),
                (404, json!({"reason":"Node is not syncing"}))
            );
        }
    }
}
