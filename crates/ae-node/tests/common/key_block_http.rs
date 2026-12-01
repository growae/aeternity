use ae_codec::{
    api::{self, ApiType},
    headers::{Header, KeyHeader},
};
use serde_json::{Value, json};
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

pub fn body(key: &KeyHeader) -> Value {
    let header = Header::Key(key.clone());
    let wire = header.encode().unwrap();
    json!({
        "hash":api::encode(ApiType::KeyBlockHash, header.hash().unwrap().as_ref()),
        "height":key.common.height,"version":key.common.version,
        "prev_hash":api::encode(ApiType::KeyBlockHash,&key.common.previous_hash),
        "prev_key_hash":api::encode(ApiType::KeyBlockHash,&key.common.previous_key_hash),
        "state_hash":api::encode(ApiType::BlockStateHash,&key.common.state_hash),
        "miner":api::encode(ApiType::AccountPubkey,&key.miner),
        "beneficiary":api::encode(ApiType::AccountPubkey,&key.beneficiary),
        "info":api::encode(ApiType::ContractBytearray,key.info.as_ref().map_or(&[],|x|x)),
        "flags":api::encode(ApiType::Bytearray,&wire[4..8]),
        "target":key.target,"nonce":key.nonce,"pow":key.seal.as_slice(),"time":key.time,
    })
}
pub async fn post(address: SocketAddr, path: &str, value: &Value) -> (u16, Value) {
    tokio::time::timeout(Duration::from_secs(10), async {
        let body = value.to_string();
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        let mut raw = vec![];stream.read_to_end(&mut raw).await.unwrap();
        let mut headers = [httparse::EMPTY_HEADER;32];
        let mut response = httparse::Response::new(&mut headers);
        let end = response.parse(&raw).unwrap().unwrap();
        (response.code.unwrap(),serde_json::from_slice(&raw[end..]).unwrap_or(Value::Null))
    }).await.unwrap()
}
