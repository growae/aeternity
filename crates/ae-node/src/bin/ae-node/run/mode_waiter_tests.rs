use super::*;
use ae_node::configuration::resolution::ApplicationMode;
use std::{os::unix::fs::MetadataExt, path::Path};

fn request(
    path: &Path,
    command: &[&str],
) -> impl Future<Output = admin::Response> + Send + 'static {
    let args = admin::Arguments::parse(
        [OsString::from("--socket"), path.as_os_str().into()]
            .into_iter()
            .chain(command.iter().map(OsString::from)),
    )
    .unwrap();
    async move { admin::execute(args).await.unwrap() }
}

#[tokio::test]
async fn held_switch_serves_status_and_joins_both_waiters_across_detachment() {
    let fixture = Fixture::new();
    let directory = admin_socket::Directory::new();
    let path = directory.path();
    let control_path = path.with_file_name("control");
    let (launch, mut config) = operator_launch(&fixture, &path);
    config["system"]["offline_mode"] = json!(true);
    fixture.write("node.json", &config);
    let mut plan = launch
        .arguments
        .clone()
        .stage(&launch.cwd, &launch.environment, &launch.executable)
        .unwrap();
    let mut logger = None;
    logging::prepare(&launch, &mut logger, &plan).unwrap();
    let mut running = plan.clone().open().unwrap().launch().unwrap();
    within(running.start_http()).await.unwrap();
    assert_eq!(running.handle().mode(), ApplicationMode::Offline);
    let server = logging::start_admin(&launch, admin::Listener::bind(&path).unwrap(), &running);
    let inode = std::fs::metadata(&path).unwrap().ino();
    let mut active = Active::new(running);
    active.accepted(&launch);
    active.admin = Some(server);
    let mut owner = control::Owner::new();
    let release = control::Server::bind(&control_path, owner.handle()).unwrap();
    owner.ready().unwrap();
    let generation = || async {
        super::super::tests::request(&control_path, "ping").await["generation"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(generation().await, 1);

    // Hold the owner after it receives the first request. No sleeps or
    // process scheduling assumptions decide whether the second call joined.
    let first = tokio::spawn(request(&path, &["maintenance", "on"]));
    let change = within(active.next_mode_change()).await.unwrap();
    assert_eq!(change.target, ApplicationMode::Maintenance);
    assert_eq!(
        within(request(&path, &["maintenance", "status"]))
            .await
            .text,
        "on\n"
    );
    assert_eq!(
        within(request(&path, &["offline", "status"])).await.text,
        "off\n"
    );
    let expired = within(request(&path, &["maintenance", "on", "-t5"])).await;
    assert!(!expired.success);
    assert_eq!(
        expired.text,
        "TIMEOUT - Remaining: [{not_stopped,[aehttp,aemon]}]\n"
    );
    assert_eq!(
        active.running.as_ref().unwrap().handle().mode(),
        ApplicationMode::Offline
    );

    let admin = active.admin.as_mut().unwrap();
    admin.suspend();
    within(admin.drain()).await;
    assert!(!within(request(&path, &["config", "status"])).await.success);
    assert_eq!(
        within(request(&path, &["maintenance", "status"]))
            .await
            .text,
        "on\n"
    );
    assert!(
        !within(request(&path, &["maintenance", "on", "-t0"]))
            .await
            .success
    );
    let second = tokio::spawn(request(&path, &["maintenance", "on"]));
    within(async {
        while change.waiting() != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(!first.is_finished() && !second.is_finished());
    assert_eq!(generation().await, 1);

    let progress = Progress::default();
    let shutdown = std::future::pending::<()>();
    tokio::pin!(shutdown);
    let mut transition = Transition {
        launch: &launch,
        owner: &mut owner,
        control: Some(&release),
        progress: &progress,
        shutdown: shutdown.as_mut(),
    };
    assert!(
        within(transition.switch(&mut active, &mut plan, change))
            .await
            .unwrap()
    );
    for task in [first, second] {
        let result = within(task).await.unwrap();
        assert!(result.success && result.text.is_empty(), "{result:?}");
    }
    assert_eq!(generation().await, 2);
    assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
    assert_eq!(
        active.running.as_ref().unwrap().handle().mode(),
        ApplicationMode::Maintenance
    );
    assert!(within(request(&path, &["config", "status"])).await.success);
    assert!(within(request(&path, &["maintenance", "on"])).await.success);
    assert_eq!(generation().await, 2);
    assert!(!within(transition.stop(&mut active, false)).await.unwrap());
    assert!(!path.exists());
    owner.close();
    within(release.join()).await.unwrap();
    let status = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(status.joined && !status.running);
}

#[tokio::test]
async fn disconnected_rollback_releases_the_slot_without_publishing_or_writing() {
    let fixture = Fixture::new();
    let directory = admin_socket::Directory::new();
    let path = directory.path();
    let control_path = path.with_file_name("control");
    let (launch, mut config) = operator_launch(&fixture, &path);
    config["system"]["offline_mode"] = json!(true);
    fixture.write("node.json", &config);
    let mut plan = launch
        .arguments
        .clone()
        .stage(&launch.cwd, &launch.environment, &launch.executable)
        .unwrap();
    let mut logger = None;
    logging::prepare(&launch, &mut logger, &plan).unwrap();
    let mut running = plan.clone().open().unwrap().launch().unwrap();
    within(running.start_http()).await.unwrap();
    assert_eq!(running.handle().mode(), ApplicationMode::Offline);
    let server = logging::start_admin(&launch, admin::Listener::bind(&path).unwrap(), &running);
    let inode = std::fs::metadata(&path).unwrap().ino();
    let mut active = Active::new(running);
    active.accepted(&launch);
    active.admin = Some(server);
    let mut owner = control::Owner::new();
    let release = control::Server::bind(&control_path, owner.handle()).unwrap();
    owner.ready().unwrap();
    let generation = || async {
        super::super::tests::request(&control_path, "ping").await["generation"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(generation().await, 1);

    let db = active
        .running
        .as_ref()
        .unwrap()
        .storage()
        .database()
        .clone();
    let before = db.view().unwrap().status();
    let mut socket = tokio::net::UnixStream::connect(&path).await.unwrap();
    let frame = serde_json::to_vec(&["db_rollback", "-h", "0"]).unwrap();
    socket.write_u32(frame.len() as u32).await.unwrap();
    socket.write_all(&frame).await.unwrap();
    let admin::TransitionRequest::Rollback(ticket) =
        within(active.next_transition()).await.unwrap()
    else {
        panic!("unexpected mode change")
    };
    assert!(ticket.is_open());
    assert!(
        !within(request(&path, &["maintenance", "on", "-t0"]))
            .await
            .success
    );
    assert!(
        !within(request(&path, &["db_rollback", "-h", "0"]))
            .await
            .success
    );
    drop(socket);
    within(async {
        while ticket.is_open() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let progress = Progress::default();
    let mut transition = Transition {
        launch: &launch,
        owner: &mut owner,
        control: Some(&release),
        progress: &progress,
        shutdown: std::pin::pin!(std::future::pending::<()>()),
    };
    assert!(
        within(transition.admin(
            &mut active,
            &mut plan,
            admin::TransitionRequest::Rollback(ticket)
        ))
        .await
        .unwrap()
    );
    assert_eq!(db.view().unwrap().status(), before);
    assert_eq!(generation().await, 1);
    assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
    assert!(within(request(&path, &["config", "status"])).await.success);
    assert_eq!(
        within(request(&path, &["offline", "status"])).await.text,
        "on\n"
    );
    let retry = tokio::spawn(request(&path, &["db_rollback", "-h", "999"]));
    let next = within(active.next_transition()).await.unwrap();
    assert!(
        within(transition.admin(&mut active, &mut plan, next))
            .await
            .unwrap()
    );
    assert!(!within(retry).await.unwrap().success);
    assert_eq!(db.view().unwrap().status(), before);
    assert_eq!(generation().await, 1);
    assert!(!within(transition.stop(&mut active, false)).await.unwrap());
    assert!(!path.exists());
    owner.close();
    within(release.join()).await.unwrap();
    let status = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(status.joined && !status.running);
}
