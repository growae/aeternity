use std::time::Duration;

// OTP httpc retries only values shorter than three byte-list elements.
// Missing or longer values leave the503 response terminal; malformed short
// values fail the request. The reader maps each source byte to one scalar.
pub(super) fn delay(value: Option<&str>) -> Result<Option<Duration>, ()> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.chars().count() >= 3 {
        return Ok(None);
    }
    let seconds = value.parse::<i64>().map_err(|_| ())?;
    let seconds = u64::try_from(seconds).map_err(|_| ())?;
    Ok(Some(Duration::from_secs(seconds)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{Engine, engine::general_purpose::STANDARD};

    #[tokio::test]
    async fn retained_native_retry_headers_preserve_terminal_and_failed_decisions() {
        let rows: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/parent_retry_after.json"
        ))
        .unwrap();
        assert_eq!(rows.len(), 14);
        for row in rows {
            let raw = STANDARD
                .decode(row["response_base64"].as_str().unwrap())
                .unwrap();
            let mut bytes = raw.as_slice();
            let received = crate::http::read_with_policy(
                &mut bytes,
                &crate::http::Limits {
                    header_bytes: 16 << 10,
                    body_bytes: 16 << 10,
                },
                crate::http::ReadPolicy {
                    native_retry_after: true,
                    ..Default::default()
                },
            )
            .await;
            let result = received.map_err(|_| ()).and_then(|reply| {
                assert_eq!(reply.response.status, 503);
                delay(reply.retry_after.as_deref())
            });
            let expected = &row["expected"];
            if !expected["ok"].as_bool().unwrap() {
                assert_eq!(result, Err(()), "{}", row["name"]);
                assert_eq!(expected["requests"], 1);
            } else if expected["status"] == 200 {
                assert_eq!(result, Ok(Some(Duration::ZERO)), "{}", row["name"]);
                assert_eq!(expected["requests"], 2);
            } else {
                assert_eq!(expected["status"], 503);
                assert_eq!(result, Ok(None), "{}", row["name"]);
                assert_eq!(expected["requests"], 1);
            }
        }
    }

    #[tokio::test]
    async fn default_http_reader_keeps_retry_metadata_disabled() {
        let raw = b"HTTP/1.1 503 Busy\r\nRetry-After: 0\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
        let limits = crate::http::Limits {
            header_bytes: 1024,
            body_bytes: 16,
        };
        let mut bytes = raw.as_slice();
        let received = crate::http::read(&mut bytes, &limits).await.unwrap();
        assert_eq!(received.response.status, 503);
        assert_eq!(received.response.body, b"{}");
        assert_eq!(received.retry_after, None);
        let mut bytes = raw.as_slice();
        let received = crate::http::read_with_policy(
            &mut bytes,
            &limits,
            crate::http::ReadPolicy {
                native_retry_after: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(received.response.status, 503);
        assert_eq!(received.retry_after.as_deref(), Some("0"));
    }

    #[test]
    fn source_derived_retry_delay_keeps_byte_length_and_signed_integer_rules() {
        for (text, expected) in [
            (None, Ok(None)),
            (Some("1"), Ok(Some(Duration::from_secs(1)))),
            (Some("99"), Ok(Some(Duration::from_secs(99)))),
            (Some("-1"), Err(())),
            (Some("000"), Ok(None)),
            (Some("Wed, 21 Oct 2015 07:28:00 GMT"), Ok(None)),
            (Some("éé"), Err(())),
            (Some("ééé"), Ok(None)),
        ] {
            assert_eq!(delay(text), expected, "{text:?}");
        }
    }
}
