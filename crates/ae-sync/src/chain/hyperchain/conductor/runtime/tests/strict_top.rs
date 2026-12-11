use super::*;
use crate::test_support::hyperchain::conductor::{config, new};

fn applied(ticket: Result<Ticket, RequestError>) {
    assert_eq!(
        ticket.unwrap().wait_timeout(Duration::from_secs(5)),
        Some(Ok(Reply::Applied))
    );
}

#[test]
fn strict_top_options_follow_stopped_start_and_fresh_session_boundaries() {
    for configured in [false, true] {
        for autostart in [false, true] {
            let node = Node::new(0);
            let mut cfg = config(&node, autostart);
            cfg.production.strictly_follow_top = configured;
            let authority = Authority::spawn(new(&node, cfg).unwrap(), settings())
                .unwrap_or_else(|e| panic!("{}", e.error));
            let handle = authority.handle();
            let old = handle.session();
            assert_eq!(handle.status().strictly_follow_top, configured);
            assert_eq!(handle.status().producing, autostart);

            // A running start preserves its options; a stopped empty start
            // replaces them, including clearing a configured true value.
            applied(old.start_production());
            assert_eq!(handle.status().strictly_follow_top, autostart && configured);
            applied(old.stop_production());
            let stopped = handle.status().strictly_follow_top;
            applied(old.stop_production());
            assert_eq!(handle.status().strictly_follow_top, stopped);
            applied(old.start_production_with_options(Options {
                strictly_follow_top: Some(true),
            }));
            assert!(handle.status().strictly_follow_top);
            applied(old.start_production_with_options(Options {
                strictly_follow_top: Some(false),
            }));
            assert!(handle.status().strictly_follow_top);
            applied(old.start_production());
            assert!(handle.status().strictly_follow_top);
            applied(old.stop_production());
            assert!(handle.status().strictly_follow_top);
            applied(old.start_production());
            assert!(!handle.status().strictly_follow_top);

            // No clock driver was started: controls and logical replacement
            // cannot silently submit production work during this test.
            assert_eq!(handle.status().attempts, 0);
            applied(old.restart());
            until(|| handle.status().session_generation == 2);
            assert_eq!(handle.status().strictly_follow_top, configured);
            assert_eq!(handle.status().producing, autostart);
            assert!(matches!(
                old.start_production_with_options(Options {
                    strictly_follow_top: Some(!configured),
                }),
                Err(RequestError::Stale {
                    requested: 1,
                    current: 2
                })
            ));
            let fresh = handle.session();
            applied(fresh.stop_production());
            applied(fresh.start_production_with_options(Options {
                strictly_follow_top: Some(!configured),
            }));
            assert_eq!(handle.status().strictly_follow_top, !configured);
            let queued = [
                fresh.stop_production(),
                fresh.start_production_with_options(Options {
                    strictly_follow_top: Some(true),
                }),
                fresh.start_production_with_options(Options {
                    strictly_follow_top: Some(false),
                }),
                fresh.stop_production(),
                fresh.start_production(),
            ];
            for ticket in queued {
                applied(ticket);
            }
            assert!(handle.status().producing);
            assert!(!handle.status().strictly_follow_top);
            handle.quiesce();
            until(|| handle.quiesced());
            assert!(!handle.status().producing);
            assert!(!handle.status().strictly_follow_top);
            assert!(matches!(
                fresh.start_production(),
                Err(RequestError::Closed)
            ));
            let report = authority.shutdown().unwrap();
            assert!(report.status.failure.is_none());
            assert!(report.owner.errors.is_empty() && report.pool.is_ok());
            assert_eq!(handle.usage(), Usage::default());
            assert!(handle.joined());
        }
    }
}
