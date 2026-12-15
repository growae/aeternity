use ae_node::http;
use serde_json::Value;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

pub(crate) async fn get(http: &http::Handle, path: &str) -> (u16, Value) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut socket = TcpStream::connect(http.status().address).await.unwrap();
        socket
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut bytes = vec![];
        socket.take(8 << 20).read_to_end(&mut bytes).await.unwrap();
        let mut fields = [httparse::EMPTY_HEADER; 64];
        let mut response = httparse::Response::new(&mut fields);
        let end = response.parse(&bytes).unwrap().unwrap();
        (
            response.code.unwrap(),
            serde_json::from_slice(&bytes[end..]).unwrap(),
        )
    })
    .await
    .unwrap()
}
