use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

fn progress(owner: &Owner) -> (u64, u64, usize) {
    let status = owner.status();
    if let Some(group) = status.group {
        (group.samples, group.reports, group.mempool.history_len)
    } else {
        let sampler = status.sampler.unwrap();
        (sampler.samples, sampler.reports, sampler.history_len)
    }
}

#[tokio::test]
async fn typed_timing_reaches_both_root_modes_and_pending_reports_join_before_queue() {
    for grouped in [false, true] {
        let node = Node::new();
        let binding = bindings::Admission::fixed(&node.db, node.client());
        let calls = Arc::new(AtomicUsize::new(0));
        let reads = Arc::new(AtomicUsize::new(0));
        let cpu = grouped.then(|| {
            CpuConfig::native_fallback({
                let calls = calls.clone();
                let reads = reads.clone();
                Arc::new(move || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let reads = reads.clone();
                    Ok(Box::new(move || {
                        reads.fetch_add(1, Ordering::SeqCst);
                        Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(80.into())]))
                    }) as Box<dyn cpu::Source>)
                })
            })
        });
        let config = Config {
            timing: sampler::Timing::new(100, 40).unwrap(),
            cpu,
            ..Default::default()
        };
        let mut owner = Owner::new(binding, config).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        tokio::time::pause();
        owner.start().unwrap();
        let queue = owner.handle();
        let held = queue.ask().await.unwrap();
        assert_eq!(progress(&owner), (0, 0, 0));
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(grouped));
        assert_eq!(reads.load(Ordering::SeqCst), usize::from(grouped));
        tokio::time::advance(Duration::from_millis(99)).await;
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        assert_eq!(progress(&owner), (0, 0, 0));
        // The extra millisecond covers timer-wheel rounding, not a new period.
        tokio::time::advance(Duration::from_millis(3)).await;
        spin(|| progress(&owner).0 == 1).await;
        assert_eq!(progress(&owner), (1, 0, 1));
        tokio::time::advance(Duration::from_millis(39)).await;
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        assert_eq!(progress(&owner), (1, 0, 1));
        tokio::time::advance(Duration::from_millis(3)).await;
        spin(|| progress(&owner).1 == 1).await;
        assert_eq!(progress(&owner), (1, 1, 1));
        assert_eq!(reads.load(Ordering::SeqCst), if grouped { 2 } else { 0 });
        if grouped {
            owner.group.as_ref().unwrap().handle().trigger().unwrap();
        } else {
            owner.sampler.as_ref().unwrap().handle().trigger().unwrap();
        }
        spin(|| progress(&owner).0 == 2).await;
        assert_eq!(progress(&owner), (2, 1, 2));
        owner.stop_sampling().await.unwrap();
        let status = owner.status();
        assert!(
            status
                .group
                .map_or_else(|| status.sampler.unwrap().joined, |g| g.joined)
        );
        assert_eq!(queue.status().active, 1);
        assert!(!queue.status().closed);
        let mut finish = Box::pin(owner.finish());
        assert!(once(finish.as_mut()).await.is_pending());
        drop(finish);
        assert!(queue.status().closed && queue.status().active == 1);
        drop(held);
        owner.finish().await.unwrap();
        assert_eq!(queue.status().active, 0);
        tokio::time::resume();
    }
}
