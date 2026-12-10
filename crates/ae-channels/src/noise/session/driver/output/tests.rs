use super::*;
use crate::noise::{
    MAX_PLAINTEXT,
    session::tests::{deadline, message, pair, read_packet},
};
use tokio::time::timeout_at;

#[tokio::test]
async fn first_partial_enqueue_and_low_watermark_release_preserve_frame_receipts() {
    for watermarks in [
        Watermarks { high: 1, low: 0 },
        Watermarks {
            high: 65538,
            low: 65537,
        },
    ] {
        let (a, b) = pair(true).await;
        let (socket, mut crypto, _) = a.into_parts().unwrap();
        let (mut peer, mut peer_crypto, _) = b.into_parts().unwrap();
        let budget = Budget::new(8 * 1024 * 1024, 8 * 1024 * 1024).unwrap();
        let payload = vec![42; MAX_PLAINTEXT - 35];
        let bytes = message(&[7; 32], &payload)
            .encode(Limits::default())
            .unwrap();
        let cost = outgoing_cost(bytes.len());
        let mut output = Output::new(watermarks);
        let mut receipts = Vec::new();
        timeout_at(deadline(), socket.writable())
            .await
            .unwrap()
            .unwrap();
        for index in 0..2 {
            let (reply, receipt) = oneshot::channel();
            let credits = budget
                .outgoing
                .clone()
                .try_acquire_many_owned(cost as u32)
                .unwrap();
            output
                .push(
                    &socket,
                    crypto.seal(&bytes).unwrap(),
                    deadline(),
                    Some(reply),
                    credits,
                )
                .unwrap();
            receipts.push(receipt);
            if index == 0 {
                assert!(output.pending > 0);
                assert!(output.can_accept());
                if watermarks.high == 1 {
                    assert!(output.pending > watermarks.high);
                }
            } else {
                assert!(!output.can_accept());
            }
        }
        for receipt in &mut receipts {
            assert!(matches!(
                receipt.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        let (resumed_with_pending, ()) = tokio::join!(
            async {
                let mut resumed = false;
                while !output.is_empty() {
                    timeout_at(deadline(), socket.writable())
                        .await
                        .unwrap()
                        .unwrap();
                    output.write(&socket).unwrap();
                    if output.frames.len() == 1 {
                        assert!(
                            output.vacant_credits.as_ref().unwrap().num_permits()
                                >= OUTGOING_METADATA
                        );
                        assert_eq!(
                            budget.available().1,
                            8 * 1024 * 1024 - cost - OUTGOING_METADATA
                        );
                    }
                    resumed |= output.can_accept() && !output.is_empty();
                }
                resumed
            },
            async {
                for _ in 0..2 {
                    assert_eq!(read_packet(&mut peer, &mut peer_crypto).await, bytes);
                }
            }
        );
        assert_eq!(resumed_with_pending, watermarks.low > 0);
        for receipt in receipts {
            assert_eq!(receipt.await.unwrap(), Ok(()));
        }
        assert_eq!(budget.available(), (8 * 1024 * 1024, 8 * 1024 * 1024));
        assert_eq!(output.frames.capacity(), 0);
        assert!(output.vacant_credits.is_none());
    }
}

#[tokio::test]
async fn nonwriting_retry_at_equal_watermarks_keeps_the_sender_busy() {
    let (a, b) = pair(true).await;
    let (socket, mut crypto, _) = a.into_parts().unwrap();
    let (mut peer, mut peer_crypto, _) = b.into_parts().unwrap();
    let budget = Budget::new(8 * 1024 * 1024, 8 * 1024 * 1024).unwrap();
    let payload = vec![42; MAX_PLAINTEXT - 35];
    let bytes = message(&[7; 32], &payload)
        .encode(Limits::default())
        .unwrap();
    let cost = outgoing_cost(bytes.len());
    let mut output = Output::new(Watermarks::default());
    let mut receipts = Vec::new();
    let mut blocked = false;
    timeout_at(deadline(), socket.writable())
        .await
        .unwrap()
        .unwrap();
    for index in 0..32 {
        let ciphertext = crypto.seal(&bytes).unwrap();
        let threshold = output.pending + ciphertext.len() + 2;
        output.watermarks = Watermarks {
            high: threshold,
            low: threshold,
        };
        let (reply, receipt) = oneshot::channel();
        let credits = budget
            .outgoing
            .clone()
            .try_acquire_many_owned(cost as u32)
            .unwrap();
        output
            .push(&socket, ciphertext, deadline(), Some(reply), credits)
            .unwrap();
        receipts.push(receipt);
        if index == 0 {
            assert!(output.pending > 0);
            continue;
        }
        assert_eq!(output.pending, threshold);
        assert!(!output.can_accept());
        let before = output.pending;
        // Exercise a real nonblocking retry with no reader. A readiness hint
        // can become stale; no transferred bytes must leave busy intact.
        output.write(&socket).unwrap();
        if output.pending == before {
            assert!(!output.can_accept());
            blocked = true;
            break;
        }
        assert!(output.can_accept());
    }
    assert!(blocked);
    let count = receipts.len();
    tokio::join!(
        async {
            while !output.is_empty() {
                timeout_at(deadline(), socket.writable())
                    .await
                    .unwrap()
                    .unwrap();
                output.write(&socket).unwrap();
            }
        },
        async {
            for _ in 0..count {
                assert_eq!(read_packet(&mut peer, &mut peer_crypto).await, bytes);
            }
        }
    );
    for receipt in receipts {
        assert_eq!(receipt.await.unwrap(), Ok(()));
    }
    assert_eq!(budget.available(), (8 * 1024 * 1024, 8 * 1024 * 1024));
    assert!(output.can_accept());
}
