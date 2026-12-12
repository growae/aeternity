use super::*;

#[test]
fn configured_hc_reward_delay_uses_settings_unless_explicitly_overridden() {
    // This is pure configuration/genesis assembly: no runtime or parent reads.
    let parent = Parent::start();
    let mut lab = Hc::new(6, json!({"dev_mode":false,"offline_mode":true}), &parent);
    let mut value = lab.config.user_map().clone();
    value["mining"]["beneficiary_reward_delay"] = json!(2);
    lab.config = Configuration::from_value(value).unwrap();
    let prepared = startup::Prepared::new(
        lab.open(Default::default(), "delay-default"),
        Default::default(),
    )
    .unwrap();
    assert_eq!(prepared.execution().rules.reward_delay, 2);
    let open = prepared.into_open();
    let prepared = startup::Prepared::new(
        open,
        startup::Limits {
            reward_delay: Some(9),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(prepared.execution().rules.reward_delay, 9);
    let Err(failure) = startup::Prepared::new(
        prepared.into_open(),
        startup::Limits {
            reward_delay: Some(1),
            ..Default::default()
        },
    ) else {
        panic!("delay1 accepted");
    };
    assert!(matches!(
        failure.error,
        startup::Error::Field("beneficiary_reward_delay")
    ));
    let recovered = startup::Prepared::new(failure.open, Default::default()).unwrap();
    assert_eq!(recovered.execution().rules.reward_delay, 2);
    assert!(parent.requests.lock().unwrap().is_empty());
    drop(recovered);
    drop(parent);
}
