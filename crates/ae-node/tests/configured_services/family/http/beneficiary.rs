use super::*;
use ae_node::http::Target;

fn internal() -> Config {
    Config {
        target: Target::Internal,
        groups: ["internal".into()].into(),
        ..config()
    }
}
async fn check(address: SocketAddr, code: u16, body: Value) {
    for version in ["v2", "v3"] {
        for query in [
            "",
            "int-as-string=true",
            "int-as-string=invalid",
            "ignored=%zz",
            "ignored=%FF",
        ] {
            let actual = get(
                address,
                &format!("/{version}/debug/accounts/beneficiary?{query}"),
            )
            .await;
            assert_eq!(
                (actual.0, actual.2),
                (code, body.clone()),
                "{version} {query}"
            );
            assert_eq!(actual.1["x-ae-height"], "0");
        }
    }
}
#[tokio::test]
async fn beneficiary_http_reads_command_configuration_without_using_signing_or_pending_keys() {
    for persist in [false, true] {
        for beneficiary in [None, Some(AccountPublicKey([42; 32]))] {
            let lab = Lab::new();
            let p = super::internal::prepared(&lab, persist, true);
            let mut settings = commands(&lab);
            let node::Settings::OnDemand(s) = &mut settings else {
                unreachable!()
            };
            s.config.production.controller.beneficiary = Ok(beneficiary);
            let mut running = p.launch(settings, || Ok(Default::default())).unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            let keys = h
                .pow()
                .unwrap()
                .workers()
                .unwrap()
                .bindings()
                .keys
                .unwrap()
                .current()
                .unwrap();
            if let Some(key) = beneficiary {
                assert_ne!(key, keys.signing_public_key().unwrap().await.unwrap());
                assert_ne!(key, keys.candidate_public_key().unwrap().await.unwrap());
            }
            let before = keys.info().submitted;
            let server = running.listen_http(internal()).await.unwrap();
            let (code, body) = beneficiary.map_or(
                (404, json!({"reason":"beneficiary_not_configured"})),
                |key| {
                    (
                        200,
                        json!({"pub_key":api::encode(ApiType::AccountPubkey,key.as_ref())}),
                    )
                },
            );
            check(server.status().address, code, body).await;
            assert_eq!(keys.info().submitted, before);
            assert!(within(running.shutdown()).await.unwrap().status().joined);
        }
    }
}

#[tokio::test]
async fn beneficiary_http_reads_ordinary_cuckoo_configuration_without_command_owner() {
    for persist in [false, true] {
        for beneficiary in [
            Ok(None),
            Ok(Some(AccountPublicKey([43; 32]))),
            Err(api::SafeDecodeError::InvalidEncoding),
        ] {
            let lab = Lab::new();
            let p = super::internal::prepared_family(&lab, persist, true, "pow_cuckoo");
            let mut settings = cuckoo(&lab);
            let node::Settings::Cuckoo(s) = &mut settings else {
                unreachable!()
            };
            s.config.production.command_beneficiary = Some(beneficiary);
            let mut running = p.launch(settings, || Ok(Default::default())).unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            assert!(h.commands().is_none());
            let server = running.listen_http(internal()).await.unwrap();
            let (code, body) = match beneficiary {
                Ok(Some(key)) => (
                    200,
                    json!({"pub_key":api::encode(ApiType::AccountPubkey,key.as_ref())}),
                ),
                Ok(None) => (404, json!({"reason":"beneficiary_not_configured"})),
                Err(_) => (500, json!({"reason":"Internal server error"})),
            };
            check(server.status().address, code, body).await;
            assert!(within(running.shutdown()).await.unwrap().status().joined);
        }
    }
}

#[tokio::test]
async fn beneficiary_http_enforces_debug_gate_and_recovers_from_exhausted_source_capacity() {
    for debug in [false, true] {
        let lab = Lab::new();
        let p = super::internal::prepared(&lab, false, debug);
        let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let server = running.listen_http(internal()).await.unwrap();
        let importer = h.importer().unwrap();
        let mut held = vec![];
        while let Ok(work) = importer.service_work(1024) {
            held.push(work);
            assert!(held.len() <= 1024);
        }
        assert!(!held.is_empty());
        for version in ["v2", "v3"] {
            let (code,_,body)=request(server.status().address,&format!("GET /{version}/debug/accounts/beneficiary?ignored=%zz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).await;
            assert_eq!(code, if debug { 503 } else { 403 });
            if debug {
                assert_eq!(
                    serde_json::from_slice::<Value>(&body).unwrap(),
                    json!({"reason":"Temporary overload"})
                );
            } else {
                assert!(body.is_empty());
            }
        }
        drop(held);
        if debug {
            check(
                server.status().address,
                200,
                json!({"pub_key":api::encode(ApiType::AccountPubkey,&[42;32])}),
            )
            .await;
        }
        assert!(within(running.shutdown()).await.unwrap().status().joined);
    }
}
