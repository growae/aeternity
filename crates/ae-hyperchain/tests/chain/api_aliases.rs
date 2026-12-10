use super::*;
use std::{cell::RefCell, rc::Rc};

#[derive(Clone)]
struct Recorded {
    selection: Arc<chain::Selection>,
    heights: Rc<RefCell<Vec<String>>>,
    captures: Rc<RefCell<usize>>,
}
impl chain::Source<MemoryStore, MemoryStore> for Recorded {
    type Snapshot = Self;
    fn capture(&self) -> Result<Self, chain::LookupError> {
        *self.captures.borrow_mut() += 1;
        Ok(self.clone())
    }
}
impl chain::source::Read<MemoryStore, MemoryStore> for Recorded {
    fn top_height(&self) -> Result<Option<BigInt>, chain::LookupError> {
        Ok(self.selection.top.clone())
    }
    fn key_hash(&self, height: &BigInt) -> Result<Option<Vec<u8>>, chain::LookupError> {
        self.heights.borrow_mut().push(height.to_string());
        Ok(self.selection.heights.get(height).cloned())
    }
    fn view(&self, hash: &[u8]) -> Result<Arc<chain::View>, chain::LookupError> {
        self.selection
            .views
            .get(hash)
            .cloned()
            .ok_or_else(|| chain::LookupError::Unavailable(hash.to_vec()))
    }
}

#[test]
fn original_top_aliases_and_epoch_selectors_preserve_results_and_height_reads() {
    let native: J =
        serde_json::from_str(include_str!("../fixtures/erlang_hc_chain_aliases.json")).unwrap();
    let mut count = 0;
    for order in ["profile", "repeat_profile"] {
        for case in native["profiles"].as_array().unwrap() {
            let mut selection = chain::Selection::default();
            let mut explicit = None;
            for row in case["views"].as_array().unwrap() {
                let height = row["height"].as_u64().unwrap();
                let hash = bytes(&row["hash"]);
                let t = trees(&row["trees"]);
                check(&t, &row["trees"]);
                let protocol = case["protocol"].as_u64().unwrap();
                if height == 49 {
                    explicit = Some(Arc::new(view(
                        t.clone(),
                        protocol,
                        row["explicit_height"].as_u64().unwrap(),
                    )));
                }
                let mut v = view(t, protocol, height);
                v.environment.key_hash = hash.as_slice().try_into().unwrap();
                v.environment.timestamp = 1.into();
                selection.heights.insert(height.into(), hash.clone());
                selection.views.insert(hash, Arc::new(v));
            }
            let mut p = profile(case["vm"].as_u64().unwrap());
            p.order = otp_order::profile(&native[order]);
            let p = Arc::new(p);
            for row in case["rows"].as_array().unwrap() {
                let mut selected = selection.clone();
                let alias = row["kind"] == "alias";
                selected.top = if alias {
                    row["top"].as_u64().map(BigInt::from)
                } else {
                    Some(80.into())
                };
                let recorded = Recorded {
                    selection: Arc::new(selected),
                    heights: Default::default(),
                    captures: Default::default(),
                };
                let r = Reader::new(recorded.clone(), p.clone());
                let env = if alias {
                    RunEnv::Top
                } else {
                    match row["env"].as_str().unwrap() {
                        "top" => RunEnv::Top,
                        "height" => RunEnv::Height(69.into()),
                        "hash" => RunEnv::Hash(key(59).to_vec()),
                        "view" => RunEnv::View(explicit.clone().unwrap()),
                        "future" => RunEnv::Height(99.into()),
                        "negative" => RunEnv::Height((-1).into()),
                        _ => unreachable!(),
                    }
                };
                let roots: Vec<_> = recorded
                    .selection
                    .views
                    .values()
                    .map(|v| v.trees.roots())
                    .collect();
                let result = if alias {
                    match row["name"].as_str().unwrap() {
                        "epoch" => r.epoch(&env).map(|v| reply(value(&v))),
                        "epoch_length" => r.epoch_length(&env).map(|v| reply(value(&v))),
                        "epoch_info" => r.epoch_info(&env).map(|v| reply(epoch_json(v))),
                        "epoch_info_for_epoch" => r
                            .epoch_info_for_epoch(&env, Value::Integer(5.into()))
                            .map(|v| reply(epoch_json(v))),
                        "pin_info" => r.pin_info(&env).map(|v| ok(optional(v, |v| value(&v)))),
                        "pin_reward_info" => r.pin_reward(&env).map(|v| {
                            ok(named(vec![
                                ("base_pin_reward", value(&v.base)),
                                ("cur_pin_reward", value(&v.current)),
                                ("carry_over_pin_reward", value(&v.carry_over)),
                            ]))
                        }),
                        "finalize_info" => {
                            r.finalize_info(&env).map(|v| ok(optional(v, final_json)))
                        }
                        _ => unreachable!(),
                    }
                } else {
                    let epoch = row["requested"].as_str().unwrap().parse().unwrap();
                    r.epoch_info_for_epoch(&env, Value::Integer(epoch))
                        .map(|v| reply(epoch_json(v)))
                };
                assert_eq!(
                    normalize(&result.unwrap_or_else(chain_error)),
                    normalize(&row["result"]),
                    "protocol {} VM {} {row}",
                    case["protocol"],
                    case["vm"]
                );
                assert_eq!(json!(*recorded.heights.borrow()), row["reads"]);
                let bypass = matches!(env, RunEnv::View(_))
                    || matches!(env, RunEnv::Height(ref n) if n < &BigInt::from(0));
                assert_eq!(*recorded.captures.borrow(), usize::from(!bypass));
                assert_eq!(
                    recorded
                        .selection
                        .views
                        .values()
                        .map(|v| v.trees.roots())
                        .collect::<Vec<_>>(),
                    roots
                );
                count += 1;
            }
        }
    }
    assert_eq!(count, 460);
}
