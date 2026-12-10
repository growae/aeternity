use super::*;
use ae_chain::repository::Read;
use ae_sync::chain::pending::service;

#[derive(Clone, Copy, Debug)]
enum Accounts {
    Missing,
    Empty,
    PinnerOnly,
    Stakers,
}
impl Accounts {
    fn eligible(self) -> bool {
        matches!(self, Self::Stakers)
    }
    fn configure(self, lab: &mut Hc, persist: bool) {
        let mut value = lab.config.user_map().clone();
        value["chain"]["persist"] = json!(persist);
        let plugin = value["chain"]["consensus"]["0"]["config"]
            .as_object_mut()
            .unwrap();
        let stakers = plugin.remove("stakers").unwrap();
        match self {
            Self::Missing => (),
            Self::Empty => {
                plugin.insert("stakers".into(), json!([]));
            }
            Self::PinnerOnly => {
                // A valid configured signing key does not make a node a
                // producer: native eligibility considers only the stakers list.
                let mut key = stakers[0]["hyper_chain_account"].clone();
                key["owner"] = json!(api::encode(ApiType::AccountPubkey, &super::key(1)));
                plugin.insert("pinners".into(), json!([{"parent_chain_account":key}]));
            }
            Self::Stakers => {
                plugin.insert("stakers".into(), stakers);
            }
        }
        lab.config = Configuration::from_value(value).unwrap();
    }
}

#[test]
fn configured_recipe_derives_producer_eligibility_from_stakers_across_protocols() {
    let parent = Parent::start();
    for protocol in [6, 7, 8] {
        for accounts in [
            Accounts::Missing,
            Accounts::Empty,
            Accounts::PinnerOnly,
            Accounts::Stakers,
        ] {
            let mut lab = Hc::new(protocol, json!({"dev_mode":true}), &parent);
            accounts.configure(&mut lab, false);
            let p = prepare(&lab, Default::default());
            let config = p.hyperchain().unwrap().runtime();
            assert_eq!(
                config.block_producer,
                accounts.eligible(),
                "{protocol}/{accounts:?}"
            );
            assert!(!config.producing);
        }
    }
}

#[tokio::test]
async fn configured_eligibility_controls_live_start_and_pending_queries_in_both_stores() {
    let parent = Parent::start();
    for persist in [false, true] {
        for accounts in [
            Accounts::Missing,
            Accounts::Empty,
            Accounts::PinnerOnly,
            Accounts::Stakers,
        ] {
            let mut lab = Hc::new(8, json!({"dev_mode":true}), &parent);
            accounts.configure(&mut lab, persist);
            let p = prepare(&lab, Default::default());
            let db = p.configured().chain().database().clone();
            let clock = Clock::new();
            let tick = clock.clone();
            let s = settings(&lab, &p, Arc::new(move |_| Ok(clock.clone())));
            let running = p.launch(s, || Ok(Default::default())).unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            let hc = h.hyperchain().unwrap();
            let status = hc.status().producer.unwrap();
            assert_eq!(
                status.block_producer,
                accounts.eligible(),
                "{persist}/{accounts:?}"
            );
            assert!(!status.producing && status.attempts == 0);
            let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
            let pending = h.pending_key().unwrap();
            let result = pending.get().unwrap().await.unwrap();
            assert_eq!(
                result.result,
                Err(if accounts.eligible() {
                    service::Error::BeneficiaryNotApplicable
                } else {
                    service::Error::BeneficiaryNotConfigured
                })
            );
            assert_eq!(
                db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
                before
            );
            if accounts.eligible() {
                h.set_producing(true).unwrap();
                tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        assert!(h.status().failure.is_none(), "{:?}", h.status());
                        if h.importer()
                            .unwrap()
                            .current()
                            .unwrap()
                            .wait()
                            .await
                            .unwrap()
                            .height
                            >= 1
                        {
                            break;
                        }
                        tick.tick(&hc);
                        while h.try_output().is_some() {}
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                })
                .await
                .unwrap();
                h.set_producing(false).unwrap();
            } else {
                for _ in 0..2 {
                    assert!(
                        matches!(h.set_producing(true), Err(node::Error::Hyperchain(error))
                        if *error == root::Error::Producer(conductor::Error::NotBlockProducer))
                    );
                    h.set_producing(false).unwrap();
                }
                assert_eq!(hc.status().producer.unwrap().attempts, 0);
                assert_eq!(
                    db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
                    before
                );
            }
            drop(result);
            let exit = tokio::time::timeout(Duration::from_secs(15), running.shutdown())
                .await
                .unwrap()
                .unwrap();
            assert!(exit.status().joined && exit.status().failure.is_none());
            assert!(pending.status().joined);
        }
    }
}
