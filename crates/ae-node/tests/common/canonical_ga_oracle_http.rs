// Public serializer maps from the native GA history, observed through the
// configured HTTP listener on every recorded top and matching reopen.
use super::*;
use ae_node::http;
use serde_json::json;

#[path = "http_get.rs"]
mod http_get;

pub(super) struct Client {
    listener: http::Handle,
    requests: u64,
}
impl Client {
    pub(super) async fn start(running: &mut node::Running) -> Self {
        let listener = within(running.listen_http(http::Config {
            listen: ([127, 0, 0, 1], 0).into(),
            groups: ["oracle".into(), "transaction".into()].into(),
            timeout: Duration::from_secs(5),
            ..Default::default()
        }))
        .await
        .unwrap();
        Self {
            listener,
            requests: 0,
        }
    }

    async fn expect(&mut self, suffix: &str, status: u16, body: &J) {
        for version in ["v2", "v3"] {
            let path = format!("/{version}/{suffix}");
            let (code, actual) = http_get::get(&self.listener, &path).await;
            assert_eq!(code, status, "{path}: {actual}");
            assert_eq!(&actual, body, "{path}");
            self.requests += 1;
        }
    }

    async fn object(&mut self, path: &str, value: &J, missing: &str) {
        if value.is_null() {
            self.expect(
                path,
                404,
                &json!({"reason":missing,"error_code":"not_found"}),
            )
            .await;
        } else {
            self.expect(path, 200, &value["public"]).await;
        }
    }

    async fn lists(&mut self, path: &str, queries: &[&J]) {
        // The tree compares raw query keys, not their encoded HTTP strings.
        let mut live: Vec<_> = queries
            .iter()
            .copied()
            .filter(|q| !q["value"].is_null())
            .collect();
        live.sort_by_key(|q| bytes(&q["id"]));
        let all: Vec<_> = live.iter().map(|q| &q["value"]["public"]).collect();
        // The wire response is encoded even for an unanswered query.
        let (open, closed): (Vec<_>, Vec<_>) = all
            .iter()
            .copied()
            .partition(|q| q["response"] == "or_Xfbg4g==");
        for (suffix, rows) in [("", &all), ("?type=open", &open), ("?type=closed", &closed)] {
            self.expect(
                &format!("{path}/queries{suffix}"),
                200,
                &json!({"oracle_queries":rows}),
            )
            .await;
        }
        let first = format!("{path}/queries?limit=1");
        let mut page = first.clone();
        for row in all {
            self.expect(&page, 200, &json!({"oracle_queries":[row]}))
                .await;
            page = format!("{first}&from={}", row["id"].as_str().unwrap());
        }
        self.expect(&page, 200, &json!({"oracle_queries":[]})).await;
    }

    pub(super) async fn stage(&mut self, step: &J) {
        let queries = step["queries"].as_array().unwrap();
        let mut checked = 0;
        for o in step["oracles"].as_array().unwrap() {
            let oracle = api::encode(ApiType::OraclePubkey, &bytes(&o["public"]));
            let path = format!("oracles/{oracle}");
            self.object(&path, &o["value"], "Oracle not found").await;
            let selected: Vec<_> = queries
                .iter()
                .filter(|q| q["oracle"] == o["public"])
                .collect();
            for q in &selected {
                let id = api::encode(ApiType::OracleQueryId, &bytes(&q["id"]));
                self.object(
                    &format!("{path}/queries/{id}"),
                    &q["value"],
                    "Query not found",
                )
                .await;
            }
            checked += selected.len();
            self.lists(&path, &selected).await;
        }
        assert_eq!(checked, 5);
    }

    pub(super) async fn transaction(&mut self, step: &J) {
        let id = api::encode(ApiType::TxHash, &bytes(&step["transaction_hash"]));
        assert_eq!(step["lookup"]["status"], 200);
        self.expect(&format!("transactions/{id}"), 200, &step["lookup"]["body"])
            .await;
    }

    pub(super) async fn settle(&mut self) {
        within(async {
            while self.listener.status().completed < self.requests {
                let state = self.listener.status();
                assert!(state.running && state.failure.is_none(), "{state:?}");
                self.listener.changed().await.unwrap();
            }
        })
        .await;
        assert_eq!(self.listener.status().accepted, self.requests);
    }
    pub(super) fn joined(self) -> u64 {
        ga_client::joined(self.listener);
        self.requests
    }
}
