use super::*;
use ae_sync::analytics::{Host, NodeInfo, PeerInfo, Stat};
use ae_types::{PeerPublicKey, Unsigned};
#[path = "../../../tests/common/network_status.rs"]
mod fixture;
fn snapshot(shape: &str) -> Snapshot {
    let mut s = Stat {
        host: Host::Binary(b"example.org".to_vec()),
        port: 3015.into(),
        first_seen: 100000,
        last_seen: 103601,
        genesis: [vec![0; 31], vec![1]].concat(),
        top: [vec![0; 31], vec![2]].concat(),
        difficulty: 123.into(),
        info: PeerInfo::Unresolved,
    };
    let mut info = NodeInfo {
        network_id: b"ae_mainnet".to_vec(),
        version: b"7.2".to_vec(),
        os: b"unix:darwin".to_vec(),
        revision: b"rev".to_vec(),
        vendor: b"epoch".to_vec(),
    };
    match shape {
        "resolved" => s.info = PeerInfo::Resolved(info),
        "unknown" => s.info = PeerInfo::Unknown,
        "list" => s.host = Host::List(vec![0, 255, 128512]),
        "invalid_utf8" => {
            s.host = Host::Binary(vec![255, 0, 195, 169]);
            info.vendor = vec![255, 192, 128];
            s.info = PeerInfo::Resolved(info)
        }
        "large" => {
            s.port = Unsigned::from_field_bytes(&[vec![1], vec![0; 10]].concat()).unwrap();
            s.difficulty = Unsigned::from_field_bytes(&[vec![1], vec![0; 25]].concat()).unwrap()
        }
        "negative" => {
            s.first_seen = -1;
            s.last_seen = -2
        }
        _ => {}
    }
    let stats = if shape == "empty" {
        Default::default()
    } else {
        let keys: Vec<u8> = if shape == "many" {
            (1..=35).collect()
        } else {
            vec![7]
        };
        keys.into_iter()
            .map(|n| {
                let mut key = [0; 32];
                key[31] = n;
                let mut stat = s.clone();
                if shape == "many" {
                    stat.port = u64::from(n).into();
                }
                (PeerPublicKey(key), stat)
            })
            .collect()
    };
    Snapshot {
        enabled: true,
        stats,
        pending: 0,
    }
}
#[test]
fn network_status_matches_original_analytics_dispatch_and_http_in_both_versions() {
    let f = fixture::corpus();
    let rows = f["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 6240);
    let config = Config {
        target: crate::http::Target::Internal,
        groups: ["internal".into()].into(),
        ..Default::default()
    };
    for row in rows {
        let i = &f["inputs"][row["id"].as_u64().unwrap() as usize];
        let v3 = row["module"] == "oas_endpoints";
        let query = row["query"]["query"].as_str().unwrap();
        let strings = if v3 {
            crate::http::transport::strings(query)
        } else {
            Ok(false)
        };
        assert_eq!(row["logic_reads"], u64::from(strings.is_ok()));
        let response = if let Some(d) = row["logic_params"].get("dispatcher") {
            if i["enabled"] == true && i["failure"] == "none" && i["shape"] != "missing" {
                let generated = body(&snapshot(i["shape"].as_str().unwrap()), || true).unwrap();
                assert_eq!(generated, d["body"], "{i}");
                assert_eq!(d["queue"], "http_read");
            }
            let mut r = Response::json(d["code"].as_u64().unwrap() as u16, d["body"].clone());
            for (k, v) in d["headers"].as_object().unwrap() {
                r.headers.insert(k.clone(), v.as_str().unwrap().into());
            }
            r
        } else {
            Response::internal()
        };
        let mut actual = strings
            .map(|strings| {
                internal::finish(internal::Operation::NetworkStatus, v3, strings, response)
            })
            .unwrap_or_else(|r| r);
        actual.stamp(
            &config,
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        let expected = &row["result"]["response"];
        assert_eq!(u64::from(actual.status), expected["code"], "{i} {row}");
        if row["result"]["kind"] == "stream_error" {
            assert!(actual.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&actual.body).unwrap(),
                expected["body"],
                "{i}"
            );
        }
        for (k, v) in expected["headers"].as_object().unwrap() {
            if !matches!(k.as_str(), "date" | "server" | "content-length") {
                assert_eq!(
                    actual.headers.get(k).map(String::as_str),
                    v.as_str(),
                    "{i} {k}"
                );
            }
        }
    }
}
#[test]
fn network_status_rendering_preflights_output_before_encoding_large_fields() {
    let mut s = snapshot("basic");
    s.stats.values_mut().next().unwrap().host = Host::Binary(vec![0; RESPONSE_BYTES / 6 + 1]);
    assert_eq!(body(&s, || true).unwrap_err().status, 503);
    s.stats.values_mut().next().unwrap().host = Host::Binary(b"restored".to_vec());
    assert!(body(&s, || true).is_ok());
}

#[test]
fn network_status_cancels_rendering_between_peers_and_caps_individual_conversions() {
    let s = snapshot("many");
    let calls = std::cell::Cell::new(0usize);
    let result = body(&s, || {
        calls.set(calls.get() + 1);
        calls.get() <= s.stats.len() + 1
    });
    assert_eq!(result.unwrap_err().status, 503);
    assert_eq!(calls.get(), s.stats.len() + 2);
    let mut s = snapshot("basic");
    s.stats.values_mut().next().unwrap().genesis = vec![1; 4097];
    assert_eq!(body(&s, || true).unwrap_err().status, 503);
}
