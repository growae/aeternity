use super::*;
use repo::serving::{MicroHistoryLimits, micro_blocks_between};
use std::cell::RefCell;

#[derive(Clone)]
struct Traced {
    inner: Store,
    calls: Rc<RefCell<Vec<Vec<u8>>>>,
}
impl NodeReader for Traced {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        self.inner.node(hash)
    }
}
impl Read for Traced {
    fn source_id(&self) -> u64 {
        self.inner.source_id()
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.calls.borrow_mut().push(key.to_vec());
        self.inner.get(key)
    }
    fn prefix(&self, p: &[u8], n: usize) -> Result<repo::Entries, Error> {
        self.inner.prefix(p, n)
    }
    fn range(&self, a: &[u8], b: &[u8], n: usize) -> Result<repo::Entries, Error> {
        self.inner.range(a, b, n)
    }
    fn visit_range(
        &self,
        a: &[u8],
        b: &[u8],
        n: usize,
        v: &mut repo::Visitor<'_>,
    ) -> Result<(), Error> {
        self.inner.visit_range(a, b, n, v)
    }
}
fn fixture() -> Json {
    serde_json::from_str(include_str!("../fixtures/erlang_hc_micro_history.json")).unwrap()
}
fn limits() -> MicroHistoryLimits {
    MicroHistoryLimits {
        key_headers: 100,
        blocks: repo::serving::Limits {
            items: 100,
            bytes: 1 << 20,
        },
    }
}
fn view(profile: &Json, scenario: &Json, fail_after: Option<usize>) -> View<Traced> {
    let mut store = database(profile, scenario);
    for removed in scenario["removed"].as_array().unwrap() {
        Arc::make_mut(&mut store.values).remove(&key(repo::BLOCKS, bytes(removed)));
    }
    store.fail_after = fail_after.map(|n| n + 2);
    let store = Traced {
        inner: store,
        calls: Default::default(),
    };
    let view = View::load_with_config(
        store,
        ReadConfig {
            mode: mode(profile),
            ..Default::default()
        },
    )
    .unwrap();
    view.source().calls.borrow_mut().clear();
    view
}
fn encoded(blocks: &[Block]) -> Vec<Vec<u8>> {
    blocks.iter().map(|b| b.encode().unwrap()).collect()
}
#[test]
fn native_terminal_micro_history_matches_blocks_order_and_every_point_read() {
    let native = fixture();
    let mut count = 0;
    for profile in native["profiles"].as_array().unwrap() {
        for scenario in profile["scenarios"].as_array().unwrap() {
            let view = view(profile, scenario, None);
            for row in scenario["rows"].as_array().unwrap() {
                view.source().calls.borrow_mut().clear();
                let actual = micro_blocks_between(
                    &view,
                    row["from"].as_u64().unwrap(),
                    row["to"].as_u64().unwrap(),
                    limits(),
                );
                if row["result"]["kind"] == "blocks" {
                    assert_eq!(
                        encoded(&actual.unwrap()),
                        row["result"]["blocks"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(bytes)
                            .collect::<Vec<_>>(),
                        "{} {} {row}",
                        profile["mode"],
                        scenario["name"]
                    );
                } else {
                    assert!(
                        matches!(
                            actual,
                            Err(Error::Missing(_) | Error::MissingCanonicalKey(_))
                        ),
                        "{actual:?} {row}"
                    );
                }
                let expected: Vec<_> = row["calls"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|call| {
                        if call["op"] == "key" {
                            key(repo::KEYS, call["height"].as_u64().unwrap().to_be_bytes())
                        } else {
                            key(repo::BLOCKS, bytes(&call["hash"]))
                        }
                    })
                    .collect();
                assert_eq!(
                    *view.source().calls.borrow(),
                    expected,
                    "{} {} {row}",
                    profile["mode"],
                    scenario["name"]
                );
                count += 1;
            }
        }
    }
    assert_eq!(count, 600);
}
#[test]
fn header_and_output_limits_reject_whole_queries_and_backend_failures_retry() {
    let native = fixture();
    for profile in native["profiles"].as_array().unwrap() {
        let scenario = profile["scenarios"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"] == "ahead")
            .unwrap();
        let clean = view(profile, scenario, None);
        let expected = micro_blocks_between(&clean, 1, 3, limits()).unwrap();
        assert_eq!(expected.len(), 1);
        let reads = clean.source().calls.borrow().len();
        let exact = MicroHistoryLimits {
            key_headers: 4,
            blocks: repo::serving::Limits {
                items: 1,
                bytes: expected[0].encode().unwrap().len(),
            },
        };
        assert_eq!(
            encoded(&micro_blocks_between(&clean, 1, 3, exact).unwrap()),
            encoded(&expected)
        );
        let mut limited = exact;
        limited.key_headers -= 1;
        assert!(matches!(
            micro_blocks_between(&clean, 1, 3, limited),
            Err(Error::ResourceLimit)
        ));
        limited = exact;
        limited.blocks.items = 0;
        assert!(matches!(
            micro_blocks_between(&clean, 1, 3, limited),
            Err(Error::ResourceLimit)
        ));
        limited = exact;
        limited.blocks.bytes -= 1;
        assert!(matches!(
            micro_blocks_between(&clean, 1, 3, limited),
            Err(Error::ResourceLimit)
        ));
        assert!(
            micro_blocks_between(
                &clean,
                4,
                3,
                MicroHistoryLimits {
                    key_headers: 1,
                    blocks: repo::serving::Limits { items: 0, bytes: 0 }
                }
            )
            .unwrap()
            .is_empty()
        );
        assert!(matches!(
            micro_blocks_between(&clean, 5, 4, limits()),
            Err(Error::MissingCanonicalKey(4))
        ));
        for prefix in 0..reads {
            let failed = view(profile, scenario, Some(prefix));
            assert!(
                matches!(
                    micro_blocks_between(&failed, 1, 3, limits()),
                    Err(Error::Backend(_))
                ),
                "prefix {prefix}"
            );
            assert_eq!(
                encoded(&micro_blocks_between(&clean, 1, 3, limits()).unwrap()),
                encoded(&expected)
            );
        }
    }
}
#[test]
fn selected_end_and_retained_snapshot_keep_the_original_branch() {
    let native = fixture();
    for profile in native["profiles"].as_array().unwrap() {
        let find = |name: &str| {
            profile["scenarios"]
                .as_array()
                .unwrap()
                .iter()
                .find(|s| s["name"] == name && s["removed"].as_array().unwrap().is_empty())
                .unwrap()
        };
        let retained = view(profile, find("k2"), None);
        let expected = encoded(&micro_blocks_between(&retained, 1, 2, limits()).unwrap());
        let replacement = view(profile, find("f2"), None);
        assert_ne!(
            expected,
            encoded(&micro_blocks_between(&replacement, 1, 2, limits()).unwrap())
        );
        assert_eq!(
            encoded(&micro_blocks_between(&retained, 1, 2, limits()).unwrap()),
            expected
        );
        // A micro top does not invent its absent closing key.
        let unclosed = view(profile, find("m2"), None);
        assert!(matches!(
            micro_blocks_between(&unclosed, 1, 2, limits()),
            Err(Error::MissingCanonicalKey(2))
        ));
    }
}
