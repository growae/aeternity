use super::*;
use ae_hyperchain::{chain::EpochInfo, producer::epoch_slot};
use ae_vm_fate::value::Value as Fate;
use num_bigint::BigInt;
use serde_json::Value;
#[path = "../../../tests/common/beneficiary.rs"]
mod fixture;

fn replay(i: &Value) -> Response {
    if i["failure"] == "unstable" {
        return internal::admit(false, Arc::new(tokio::sync::Semaphore::new(1)))
            .err()
            .unwrap();
    }
    if i["failure"] == "overload" {
        return internal::admit(true, Arc::new(tokio::sync::Semaphore::new(0)))
            .err()
            .unwrap();
    }
    if i["fault"] != "none" {
        return failure(hc::Error::State("controlled dependency failure"));
    }
    let family = if i["height"].as_u64().unwrap() >= i["activation"].as_u64().unwrap() {
        &i["after"]
    } else {
        &i["family"]
    };
    let bytes = if family == "hyperchain" {
        let slot = if i["previous_height"] == -1 {
            BigInt::from(1)
        } else {
            let first = BigInt::from(i["first"].as_i64().unwrap());
            let info = EpochInfo {
                epoch: Fate::Integer(i["epoch"].as_i64().unwrap().into()),
                first: first.clone(),
                length: 10.into(),
                last: first + 9,
                seed: None,
                validators: None,
            };
            let Some(slot) = epoch_slot(
                info,
                &i["now"].as_str().unwrap().parse().unwrap(),
                i["t0"].as_str().unwrap().parse().unwrap(),
                &i["block_time"].as_str().unwrap().parse().unwrap(),
            ) else {
                return failure(hc::Error::State("zero block time"));
            };
            slot.slot
        };
        let found = if i["cache"] == "missing" {
            None
        } else {
            i["schedule"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["height"].as_str().unwrap().parse::<BigInt>().unwrap() == slot)
        };
        match found {
            Some(row) => hex::decode(row["key_hex"].as_str().unwrap()).unwrap(),
            None => return failure(hc::Error::NotInCache),
        }
    } else {
        let key = hex::decode(i["key_hex"].as_str().unwrap()).unwrap();
        let encoded = match i["ordinary"].as_str().unwrap() {
            "missing" => return pow(Ok(None)).unwrap_err(),
            "valid" => api::encode(ApiType::AccountPubkey, &key),
            "wrong_prefix" => api::encode(ApiType::PeerPubkey, &key),
            "empty_key" => api::encode(ApiType::AccountPubkey, &[]),
            "short_key" => api::encode(ApiType::AccountPubkey, &[1; 31]),
            "long_key" => api::encode(ApiType::AccountPubkey, &[1; 33]),
            "bad" | "nonbinary" => "not_an_account".into(),
            other => panic!("{other}"),
        };
        let result = api::decode_as(ApiType::AccountPubkey, &encoded).and_then(|v| {
            v.try_into()
                .map(AccountPublicKey)
                .map(Some)
                .map_err(|_| api::SafeDecodeError::InvalidEncoding)
        });
        match pow(result) {
            Ok(key) => key.0.to_vec(),
            Err(r) => return r,
        }
    };
    Response::json(
        200,
        json!({"pub_key":api::encode(ApiType::AccountPubkey,&bytes)}),
    )
}

#[test]
fn native_beneficiary_configuration_and_cached_slot_vectors() {
    let fixture = fixture::corpus();
    let rows = fixture["core"].as_array().unwrap();
    assert_eq!(rows.len(), 171);
    for row in rows {
        let response = replay(&row["input"]);
        assert_eq!(u64::from(response.status), row["code"], "{row}");
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            row["body"],
            "{row}"
        );
        for (k, v) in row["headers"].as_object().unwrap() {
            assert_eq!(response.headers.get(k).map(String::as_str), v.as_str());
        }
    }
}

#[test]
fn native_beneficiary_wrappers_preserve_schemas_and_parameterless_conversion() {
    let f = fixture::corpus();
    let rows = f["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1098);
    for row in rows {
        let i = &f["inputs"][row["id"].as_u64().unwrap() as usize];
        assert_eq!(row["logic_reads"], 1, "{row}");
        let response = if i["kind"] == "real" {
            replay(&i["core"])
        } else {
            Response::json(i["code"].as_u64().unwrap() as u16, i["body"].clone())
        };
        let mut response = internal::finish(
            internal::Operation::Beneficiary,
            row["module"] == "oas_endpoints",
            false,
            response,
        );
        response.stamp(
            &Config::default(),
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        let expected = &row["result"]["response"];
        assert_eq!(u64::from(response.status), expected["code"], "{row}");
        if row["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap(),
                expected["body"],
                "{row}"
            );
        }
        for (k, v) in expected["headers"].as_object().unwrap() {
            if k == "content-length" {
                assert_eq!(response.body.len().to_string(), v.as_str().unwrap());
            } else if !matches!(k.as_str(), "server" | "date") {
                assert_eq!(
                    response.headers.get(k).map(String::as_str),
                    v.as_str(),
                    "{row}"
                );
            }
        }
    }
}
