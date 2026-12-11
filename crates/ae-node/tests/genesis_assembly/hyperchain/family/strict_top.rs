use super::*;

#[tokio::test]
async fn resolved_strict_top_reaches_hyperchain_and_public_start_controls() {
    let parent = Parent::start();
    for (development, user, application, expected) in [
        (false, None, None, false),
        (false, None, Some(true), true),
        (false, Some(false), Some(true), false),
        (false, Some(true), Some(false), true),
        (true, None, Some(false), true),
        (true, Some(false), Some(true), false),
    ] {
        let lab = Hc::new(
            8,
            json!({"dev_mode": development, "offline_mode": true}),
            &parent,
        );
        let (configuration, options) = application_inputs(&lab, false);
        let mut value = configuration.user_map().clone();
        value["mining"] = json!({"autostart": false});
        if let Some(strict) = user {
            value["mining"]["strictly_follow_top"] = json!(strict);
        }
        let configuration = Configuration::from_value(value).unwrap();
        let mut context = lab.temp.context();
        if let Some(strict) = application {
            context
                .set("aecore".into(), "strictly_follow_top".into(), json!(strict))
                .unwrap();
        }
        let prepared = ae_node::application::Prepared::load(
            &configuration,
            Arc::new(context),
            &lab.profile,
            options,
        )
        .unwrap();
        let running = prepared.launch().unwrap();
        let mut handle = running.handle();
        ready(&mut handle).await;
        let hc = handle.hyperchain().unwrap();
        let status = hc.status().producer.unwrap();
        assert!(!status.producing);
        assert_eq!(status.strictly_follow_top, expected);
        hc.start_production_with_options(conductor::Options {
            strictly_follow_top: Some(!expected),
        })
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let status = hc.status().producer.unwrap();
                assert!(status.failure.is_none());
                if status.producing {
                    assert_eq!(status.strictly_follow_top, !expected);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let exit = tokio::time::timeout(Duration::from_secs(20), running.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
    }
}
