use super::*;

pub(super) fn encoded(tx: &Signed) -> String {
    api::encode(ApiType::Transaction, &tx.encode())
}

pub(super) fn decode(frame: &Value) -> Signed {
    let raw = frame["params"]["data"]["signed_tx"]
        .as_str()
        .expect("transaction");
    Signed::decode(&api::decode_as(ApiType::Transaction, raw).unwrap()).unwrap()
}

pub(super) fn signed(
    proposal: &Signed,
    keys: &[&Ed25519SecretKey],
    network: &NetworkProfile,
) -> Signed {
    let tx = proposal.transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(tx.encode());
    Signed::new(tx, keys.iter().map(|k| k.sign(&bytes)).collect())
}

impl Owner {
    pub(super) async fn call(
        &mut self,
        method: &str,
        params: Value,
        id: Option<Value>,
        refused: bool,
    ) {
        let mut command =
            json!({"jsonrpc":"2.0","method":format!("channels.{method}"),"params":params});
        if let Some(id) = &id {
            command["id"] = id.clone();
        }
        send(&mut self.socket, command.clone()).await;
        let mut reply = json!({"jsonrpc":"2.0","version":1,"channel_id":self.channel,"id":id});
        if refused {
            reply["error"] = json!({"code":-32603,"message":"Internal error","request":command});
        } else if id.is_some() {
            reply["result"] = json!("ok");
        } else {
            // The next exact report, reply or close frame also checks silence.
            return;
        }
        assert_eq!(next(&mut self.socket).await, reply, "{method}");
    }
    fn notification(&self, method: &str, data: Value) -> Value {
        json!({
            "jsonrpc":"2.0","version":1,"method":format!("channels.{method}"),
            "params":{"channel_id":self.channel,"data":data}
        })
    }
    pub(super) async fn expect(&mut self, method: &str, data: Value) {
        let expected = self.notification(method, data);
        assert_eq!(next(&mut self.socket).await, expected, "{method}");
    }
    pub(super) async fn info(&mut self, name: &str) {
        if self.policy.info {
            self.expect("info", json!({"event":name})).await;
        }
    }
    pub(super) async fn on_chain(&mut self, info: &str, tx: &Signed) {
        if self.policy.on_chain {
            let kind = match info {
                "funding_signed" | "funding_created" | "channel_changed" => "channel_create_tx",
                "close_mutual" | "channel_closed" => "channel_close_mutual_tx",
                _ => panic!("unexpected chain event {info}"),
            };
            self.expect(
                "on_chain_tx",
                json!({"info":info,"type":kind,"tx":encoded(tx)}),
            )
            .await;
        }
    }
    pub(super) async fn lock(&mut self, create: &Signed) {
        let hash = api::encode(ApiType::TxHash, &create.hash().0);
        self.call(
            "assume_minimum_depth",
            json!({"tx_hash":hash}),
            Some(json!("channels.assume_minimum_depth")),
            false,
        )
        .await;
        self.info("own_funding_locked").await;
    }
    pub(super) async fn confirmed(&mut self, create: &Signed) {
        if self.policy.info {
            self.expect(
                "info",
                json!({
                    "event":"minimum_depth_achieved","notice":"already_assumed",
                    "tx_hash":api::encode(ApiType::TxHash, &create.hash().0),
                    "tx_type":"channel_create_tx"
                }),
            )
            .await;
        }
    }
    pub(super) async fn receive(&mut self, mut message: Value) -> Value {
        let frame = next(&mut self.socket).await;
        message["channel_id"] = json!(self.channel);
        assert_eq!(
            frame,
            self.notification("message", json!({"message":message}))
        );
        let mut received = frame["params"]["data"]["message"].clone();
        received.as_object_mut().unwrap().remove("channel_id");
        received
    }
    pub(super) async fn check_history(&mut self, expected: &Value) {
        // History API identifiers are encoded twice. Match every accepted
        // frame so the signed-phase payload cannot satisfy an open-phase wait.
        self.received.push(json!({
            "channel_id":api::encode(ApiType::Channel,self.channel.as_bytes()),
            "from":api::encode(ApiType::AccountPubkey,expected["from"].as_str().unwrap().as_bytes()),
            "to":api::encode(ApiType::AccountPubkey,expected["to"].as_str().unwrap().as_bytes()),
            "info":expected["info"]
        }));
        timeout_at(deadline(), async {
            loop {
                let reply = request(
                    &mut self.socket,
                    "channels.history.fetch",
                    json!({"n":64,"type":["rcv"]}),
                )
                .await;
                assert_eq!(reply["channel_id"], self.channel, "{reply}");
                let received: Vec<_> = reply["result"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .rev()
                    .filter(|m| m["tag"] == "inband_msg")
                    .map(|m| m["info"].clone())
                    .collect();
                assert!(
                    self.received.starts_with(&received),
                    "unexpected receive history {received:?}, expected {:?}",
                    self.received
                );
                if self.received == received {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("missing message in receive history");
    }
    pub(super) async fn approve_close(
        &mut self,
        keys: &[&Ed25519SecretKey],
        network: &NetworkProfile,
        proposal: Option<&Signed>,
        id: Option<Value>,
    ) -> Signed {
        let tag = if proposal.is_some() {
            "shutdown_sign_ack"
        } else {
            "shutdown_sign"
        };
        let frame = next(&mut self.socket).await;
        let offered = decode(&frame);
        if let Some(proposal) = proposal {
            assert_eq!(offered.encode(), proposal.encode());
            assert_eq!(offered.signatures().len(), 1);
        } else {
            assert!(offered.signatures().is_empty());
        }
        assert_eq!(
            frame,
            self.notification(
                &format!("sign.{tag}"),
                json!({"signed_tx":encoded(&offered),"updates":[]})
            )
        );
        let accepted = signed(&offered, keys, network);
        self.call(tag, json!({"signed_tx":encoded(&accepted)}), id, false)
            .await;
        accepted
    }
    pub(super) async fn terminal(&mut self) {
        self.info("closed_confirmed").await;
        self.info("died").await;
        let frame = timeout_at(deadline(), self.socket.next()).await.unwrap();
        let Some(Ok(Message::Close(Some(close)))) = frame else {
            panic!("expected a closing status, got {frame:?}");
        };
        assert_eq!(u16::from(close.code), 1000);
        assert!(close.reason.is_empty());
    }
}

impl Owner {
    pub(super) async fn wait_received(&mut self, tag: &str) {
        timeout_at(deadline(), async {
            loop {
                let reply = request(
                    &mut self.socket,
                    "channels.history.fetch",
                    json!({"n":64,"type":["rcv"]}),
                )
                .await;
                assert_eq!(reply["channel_id"], self.channel, "{reply}");
                if reply["result"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["tag"] == tag)
                {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing {tag} in receive history"));
    }
}
