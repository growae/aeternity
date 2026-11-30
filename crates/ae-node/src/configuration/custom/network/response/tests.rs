use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use std::task::{Context, Poll};

struct Input<'a> {
    bytes: &'a [u8],
    block: usize,
}
impl AsyncRead for Input<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let n = self.bytes.len().min(self.block).min(buf.remaining());
        buf.put_slice(&self.bytes[..n]);
        self.bytes = &self.bytes[n..];
        Poll::Ready(Ok(()))
    }
}
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}
#[test]
fn native_response_bytes_across_read_boundaries() {
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/schema_http/wire_body.json"
    ))
    .unwrap();
    let runtime = runtime();
    let mut differences = Vec::new();
    for case in cases {
        let bytes = STANDARD.decode(case["wire"].as_str().unwrap()).unwrap();
        for block in [1, 2, 3, 7, 4096] {
            let result = runtime.block_on(read(
                &mut Input {
                    bytes: &bytes,
                    block,
                },
                &Limits {
                    header_bytes: 65536,
                    body_bytes: 65536,
                },
            ));
            let matches = match result {
                Ok(received) if case["ok"] == true => {
                    // Nonrepresentable native status codes cannot be HTTP 200;
                    // the internal decoder uses zero for that rejected class.
                    let status = case["status"]
                        .as_u64()
                        .and_then(|n| u16::try_from(n).ok())
                        .unwrap_or(0);
                    received.response.status == status
                        && STANDARD.encode(received.response.body) == case["body"].as_str().unwrap()
                }
                Err(Error::Http | Error::Io(_)) if case["ok"] == false => true,
                _ => false,
            };
            if !matches {
                differences.push(format!("{} block {block}", case["name"]));
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}
#[test]
fn decoder_bounds_count_headers_chunks_trailers_and_interims() {
    let runtime = runtime();
    let ordinary = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
    let header_len = ordinary.len() - 2;
    let accepted = runtime
        .block_on(read(
            &mut Input {
                bytes: ordinary,
                block: 1,
            },
            &Limits {
                header_bytes: header_len,
                body_bytes: 2,
            },
        ))
        .unwrap();
    assert_eq!(accepted.response.body, b"{}");
    let mut cases = vec![
        (
            ordinary.to_vec(),
            Limits {
                header_bytes: header_len - 1,
                body_bytes: 2,
            },
        ),
        (
            ordinary.to_vec(),
            Limits {
                header_bytes: header_len,
                body_bytes: 1,
            },
        ),
        (
            [
                b"HTTP/1.1 200 OK\r\n".as_slice(),
                b"X: y\r\n".repeat(65).as_slice(),
                b"\r\n{}",
            ]
            .concat(),
            Limits {
                header_bytes: 4096,
                body_bytes: 2,
            },
        ),
        (
            [b"HTTP/1.1 100 OK\r\n\r\n".repeat(17), ordinary.to_vec()].concat(),
            Limits {
                header_bytes: 4096,
                body_bytes: 2,
            },
        ),
    ];
    cases.push((
        [
            b"HTTP/1.1 200 OK\r\n".as_slice(),
            vec![b'x'; 4000].as_slice(),
            b"\r\n\r\n{}",
        ]
        .concat(),
        Limits {
            header_bytes: 128,
            body_bytes: 4096,
        },
    ));
    let chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
    for chunk in [
        b"3\r\n{} \r\n0\r\n\r\n".to_vec(),
        [
            b"2;".as_slice(),
            vec![b'x'; 1024].as_slice(),
            b"\r\n{}\r\n0\r\n\r\n",
        ]
        .concat(),
        [
            b"2\r\n{}\r\n0\r\nX:".as_slice(),
            vec![b'x'; 4096].as_slice(),
            b"\r\n\r\n",
        ]
        .concat(),
    ] {
        cases.push((
            [chunked.as_slice(), chunk.as_slice()].concat(),
            Limits {
                header_bytes: 4096,
                body_bytes: 2,
            },
        ));
    }
    for (bytes, limits) in cases {
        for block in [1, 7, 4096] {
            assert!(
                matches!(
                    runtime.block_on(read(
                        &mut Input {
                            bytes: &bytes,
                            block
                        },
                        &limits
                    )),
                    Err(Error::Limit)
                ),
                "block {block}, bytes {}, limits {limits:?}",
                bytes.len()
            );
        }
    }
}
