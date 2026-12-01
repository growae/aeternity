use super::*;
use ae_execution::dry_run as core;
use std::sync::Arc;

#[tokio::test]
async fn native_funding_layouts_amounts_and_failure_order_survive_worker_transport() {
    let data: J =
        serde_json::from_str(include_str!("../fixtures/erlang_dry_run_funding.json")).unwrap();
    let data = unpack(&data["root"], data["values"].as_array().unwrap());
    let rows = data["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 192);
    let p = process();
    let (client, owner) = admission::create(admission::Config {
        threads: 1,
        requests: 1,
        bytes: p.reservation(p.input_bytes).unwrap(),
    })
    .unwrap();
    let mut negative = 0;
    let mut malformed = 0;
    let mut success = 0;
    for (index, row) in rows.iter().enumerate() {
        for profile in [&data["profile"], &data["repeat_profile"]] {
            let mut source = Backend::new(row);
            let original = source.trees.roots();
            let view = source.view(hash(&row["seed"]["hash"])).unwrap();
            let weak = Arc::downgrade(&view);
            let funding = row["accounts"]
                .as_array()
                .unwrap()
                .iter()
                .map(|a| core::Funding {
                    account: ae_types::AccountPublicKey(bytes(&a["pub_key"]).try_into().unwrap()),
                    amount: a["amount"].as_str().unwrap().parse().unwrap(),
                })
                .collect();
            let floor = Unsigned::from(0u64);
            let ticket = configured(profile, |base| {
                worker::submit(
                    &client,
                    process(),
                    view,
                    worker::Request {
                        inputs: if row["call"].is_null() {
                            vec![]
                        } else {
                            vec![core::prepare::Input::CallRequest(&row["call"])]
                        },
                        funding,
                        options: core::Options {
                            profile: if row["input"]["profile"] == "public" {
                                core::Profile::Public
                            } else {
                                core::Profile::Internal
                            },
                            ..Default::default()
                        },
                    },
                    parameters(base, Some(&floor)),
                    Timeout::After(Duration::from_secs(10)),
                )
            })
            .unwrap();
            let held = ticket.wait_retained().await.unwrap();
            assert!(held.value.observation.as_ref().unwrap().status.success());
            let reply = worker::decode_reply(held.value.result.as_ref().unwrap()).unwrap();
            match reply {
                worker::Reply::Done(result) => {
                    assert_eq!(row["result"]["kind"], "ok", "row {index}");
                    assert_eq!(result.body, json!({"results": []}));
                    success += 1;
                }
                worker::Reply::Failed(f) => {
                    assert_eq!(f.stage, worker::Stage::Execution);
                    assert_eq!(
                        f.native_reason.as_deref(),
                        row["result"]["reason"].as_str(),
                        "row {index}"
                    );
                    assert_eq!(
                        dry_run::failure::body(dry_run::failure::worker(&f).unwrap(), 1 << 20)
                            .unwrap(),
                        (400, row["result"]["body"].clone())
                    );
                    if let Some(exception) = row["portable_exceptions"].as_array().unwrap().first()
                    {
                        assert_eq!(f.kind, worker::Kind::NegativeBalance);
                        assert_eq!(
                            f.index,
                            Some(row["input"]["prefix"].as_u64().unwrap() as usize)
                        );
                        assert_eq!(
                            f.account,
                            Some(ae_types::AccountPublicKey(
                                bytes(
                                    &row["accounts"].as_array().unwrap().last().unwrap()["pub_key"]
                                )
                                .try_into()
                                .unwrap()
                            ))
                        );
                        assert_eq!(
                            f.balance,
                            Some(
                                exception["tuple"][0]["tuple"][3]["integer"]
                                    .as_str()
                                    .unwrap()
                                    .parse()
                                    .unwrap()
                            )
                        );
                        negative += 1;
                    } else {
                        assert_eq!(f.kind, worker::Kind::BadCallRequest);
                        malformed += 1;
                    }
                }
            }
            assert_eq!(
                held.value.broker.view.as_ref().unwrap().trees.roots(),
                original
            );
            assert_eq!(source.trees.roots(), original);
            assert_eq!(client.available().0, 0);
            assert!(weak.upgrade().is_some());
            drop(held);
            assert_eq!(client.available().0, 1);
            assert!(weak.upgrade().is_none());
        }
    }
    assert_eq!((negative, malformed, success), (272, 56, 56));
    owner.shutdown().await;
}
