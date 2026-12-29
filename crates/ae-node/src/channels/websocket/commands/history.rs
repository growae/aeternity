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
    async fn history_selectors_match_native_membership_across_both_generations() {
        let policy = Policy {
            log_keep: 2,
            ..Default::default()
        };
        let (mut session, mut receiver) = client::Session::new(policy, None).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        for event in ["open", "channel_reestablished", "open"] {
            session
                .report("info", client::Payload::Info(event.into()), None, deadline)
                .await
                .unwrap();
            drop(receiver.recv(deadline).await.unwrap());
        }
        let all = session.history_snapshot(&Default::default()).unwrap();
        assert_eq!(all.entries().len(), 3);
        let mut types = vec!["snd"; 65];
        types.push("rpt");
        let mut tags = vec!["debug"; 65];
        tags.push("info");
        let zeros = "0".repeat(4096);
        let digits = "9".repeat(4097);
        for (params, count) in [
            (json!({"n":format!("+{zeros}2")}), 2),
            (json!({"n":format!("{zeros}0")}), 1),
            (json!({"n":format!("-{zeros}")}), 1),
            (json!({"n":format!("-{digits}")}), 1),
            (json!({"n":digits}), 3),
            (json!({"n":format!("{zeros}9223372036854775808")}), 3),
            (json!({}), 3),
            (json!({"type":[]}), 0),
            (json!({"tag":[]}), 0),
            (json!({"type":vec!["rpt";65]}), 3),
            (json!({"tag":vec!["info";65]}), 3),
            (json!({"n":"+0002","type":types,"tag":tags}), 2),
            (
                json!({"n":"999999999999999999999999","tag":vec!["info";1024]}),
                3,
            ),
            (json!({"n":0,"tag":vec!["info";65]}), 1),
            (json!({"n":-2,"type":vec!["rpt";65]}), 1),
        ] {
            let direct = client::HistoryQuery::from_params(&params).unwrap();
            let request =
                json!({"jsonrpc":"2.0","method":"channels.history.fetch","params":params,"id":9});
            let frame = serde_json::to_vec(&request).unwrap();
            let requests = jsonrpc::unpack_websocket(&frame, Default::default())
                .unwrap()
                .unwrap();
            let jsonrpc::Action::Invoke(invocation) = jsonrpc::decode(&requests[0]) else {
                panic!("history request was rejected");
            };
            let [jsonrpc::Argument::Options(options)] = invocation.arguments.as_slice() else {
                panic!("missing history options");
            };
            let socket = super::super::history_query(options).unwrap();
            for query in [&direct, &socket] {
                let snapshot = session.history_snapshot(query).unwrap();
                assert_eq!(snapshot.entries(), &all.entries()[..count]);
            }
        }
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
