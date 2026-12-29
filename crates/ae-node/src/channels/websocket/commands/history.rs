use super::{Error, Outcome, client, response};

pub(super) fn reply(history: &client::HistorySnapshot, maximum: usize) -> Result<Outcome, Error> {
    // The socket can allow a larger response than the history writer supports.
    let limit = maximum.min(client::HistorySnapshot::MAXIMUM_JSON_BYTES);
    let bytes = match history.json(limit) {
        Ok(bytes) => bytes,
        // A local limit must not reach reply(no_reply, ...) as a successful "ok".
        Err(client::HistoryFormatError::Capacity) => return Err(Error::Capacity),
        // sc_ws_api_jsonrpc catches ordinary fold_history exceptions as no_reply.
        Err(_) => return Ok(Outcome::NoReply),
    };
    Ok(response(
        "history",
        "fetch",
        serde_json::from_slice(&bytes).map_err(|_| Error::Report)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ae_channels::{client::Policy, jsonrpc};
    use serde_json::json;
    use std::time::Duration;
    use tokio::time::Instant;

    #[test]
    fn empty_history_remains_an_array_at_the_largest_socket_limit() {
        let (session, _receiver) = client::Session::new(Policy::default(), None).unwrap();
        let history = session.history_snapshot(&Default::default()).unwrap();
        let outcome = reply(&history, 64 << 20).unwrap();
        let request = json!({"jsonrpc":"2.0","method":"channels.history.fetch","params":{},"id":9});
        let frame =
            jsonrpc::finish(&[request.as_object().unwrap().clone()], &[outcome], None).unwrap();
        assert_eq!(frame["id"], 9);
        assert_eq!(frame["result"], json!([]));
    }

    #[tokio::test]
    async fn oversized_history_is_never_acknowledged_as_a_successful_command() {
        let (mut session, mut receiver) = client::Session::new(Policy::default(), None).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        // Distinct adjacent reports survive add_new even on the same clock tick.
        for event in ["channel_reestablished", "open"]
            .into_iter()
            .cycle()
            .take(10)
        {
            session
                .report("info", client::Payload::Info(event.into()), None, deadline)
                .await
                .unwrap();
            drop(receiver.recv(deadline).await.unwrap());
        }
        let query = client::HistoryQuery::new(10, None, None).unwrap();
        let history = session.history_snapshot(&query).unwrap();
        assert!(matches!(reply(&history, 1024), Err(Error::Capacity)));
        for maximum in [4096, 64 << 20] {
            let Outcome::Reply(message) = reply(&history, maximum).unwrap() else {
                panic!("missing history");
            };
            assert!(message.reply);
            assert_eq!(message.action, "history");
            assert_eq!(message.tag.as_deref(), Some("fetch"));
            assert_eq!(message.payload.unwrap().as_array().unwrap().len(), 10);
        }
    }
}
