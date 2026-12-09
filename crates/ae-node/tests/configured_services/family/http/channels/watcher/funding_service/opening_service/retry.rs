use super::*;

#[derive(Clone, Copy)]
pub enum Case {
    Stop,
    ClientDrop,
    Shutdown,
}
async fn check(case: Case) {
    super::super::run(super::super::Case::Opening(super::Case::Retry(case))).await;
}
#[tokio::test]
async fn opening_stop_retires_connect_retry_without_waiting_for_backoff() {
    check(Case::Stop).await;
}
#[tokio::test]
async fn opening_client_loss_retires_connect_retry_and_admission() {
    check(Case::ClientDrop).await;
}
#[tokio::test]
async fn node_shutdown_joins_opening_connect_retry() {
    check(Case::Shutdown).await;
}
pub(super) async fn run(case: Case, node: &node::Handle, input: Input) {
    let Input {
        listener,
        setup,
        admission,
        budget,
    } = input;
    drop(listener);
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    drop(socket);
    let (mut service, mut client) = node
        .start_channel_opening(
            Request::Connect(Box::new(Connect {
                address,
                temporary: [9; 32],
                setup,
                admission: admission.clone(),
                budget: budget.clone(),
                transport: opening::Config {
                    connect_retry: opening::ConnectRetry {
                        attempts: 20,
                        tcp_timeout: Duration::from_millis(50),
                        delay: Duration::from_secs(1),
                    },
                    ..Default::default()
                },
            })),
            Config::default(),
        )
        .unwrap();
    up(&mut client).await;
    assert!(matches!(
        service
            .finish(Instant::now() + Duration::from_millis(25))
            .await,
        Err(Error::Timeout)
    ));
    assert_eq!(admission.admitted().unwrap(), 1);
    let start = Instant::now();
    match case {
        Case::Stop => {
            service.stop();
            assert!(matches!(
                service.finish(deadline()).await,
                Err(Error::Stopped)
            ));
        }
        Case::ClientDrop => {
            drop(client);
            assert!(matches!(
                service.finish(deadline()).await,
                Err(Error::ClientDisconnected)
            ));
        }
        Case::Shutdown => {
            node.request_shutdown();
            assert!(matches!(
                service.finish(deadline()).await,
                Err(Error::Runtime(_))
            ));
        }
    }
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(admission.admitted().unwrap(), 0);
    assert_eq!(budget.available(), (8 << 20, 8 << 20));
}
