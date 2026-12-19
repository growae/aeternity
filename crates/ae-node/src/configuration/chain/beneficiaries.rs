// User-supplied protocol reward settings from aec_dev_reward, fa2a6d7.
use super::{Error, NetworkProfile, Resolved};
use ae_chain::rewards::{AllocationError, Policy};
use ae_codec::api::{self, ApiType};
use ae_types::AccountPublicKey;
use serde_json::Value;

pub(super) fn resolve(
    resolved: &Resolved<'_>,
    network: &NetworkProfile,
) -> Result<Option<Policy>, Error> {
    // Public networks always use the built-in allocation in Policy::for_network.
    if matches!(network.network_id(), b"ae_mainnet" | b"ae_uat") {
        return Ok(None);
    }
    let enabled = resolved
        .get(&["chain", "protocol_beneficiaries_enabled"])
        .map_err(Error::Resolution)?;
    let entries = resolved
        .get(&["chain", "protocol_beneficiaries"])
        .map_err(Error::Resolution)?;
    if enabled.is_none() && entries.is_none() {
        // Preserve the optional caller-owned policy for an unconfigured chain.
        return Ok(None);
    }
    let enabled = enabled.map_or(Ok(true), |v| {
        v.as_bool()
            .ok_or(Error::Beneficiaries(AllocationError::InvalidFormat))
    })?;

    let rows = if enabled {
        entries
            .map(|v| {
                v.as_array()
                    .map(|items| items.iter().map(parse))
                    .ok_or(Error::Beneficiaries(AllocationError::InvalidFormat))
            })
            .transpose()?
    } else {
        None
    };
    Policy::configured(network, enabled, rows)
        .map(Some)
        .map_err(Error::Beneficiaries)
}

fn parse(entry: &Value) -> Result<(AccountPublicKey, &str), AllocationError> {
    let (address, allocation) = entry
        .as_str()
        .and_then(|s| s.split_once(':'))
        .ok_or(AllocationError::InvalidFormat)?;
    let account = api::decode_as(ApiType::AccountPubkey, address)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or(AllocationError::InvalidAccount)?;
    Ok((AccountPublicKey(account), allocation))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::configuration::{
        Configuration,
        chain::Settings,
        resolution::{Context, Directories},
    };
    use ae_protocol::Protocol;
    use serde_json::json;

    fn settings(network: &[u8], chain: Value) -> Result<Settings, Error> {
        let mut context = Context::new(Directories {
            home: "/release".into(),
            data: "/data".into(),
            log: "/logs".into(),
        })
        .unwrap();
        context
            .set(
                "aecore".into(),
                "protocol_beneficiaries_enabled".into(),
                json!(false),
            )
            .unwrap();
        let config = Configuration::from_value(json!({"chain":chain})).unwrap();
        Settings::resolve(&config.resolve(&context).unwrap(), Some(network))
    }

    fn row(byte: u8, suffix: &str) -> String {
        format!(
            "{}:{suffix}",
            api::encode(ApiType::AccountPubkey, &[byte; 32])
        )
    }

    #[test]
    fn disabled_and_public_profiles_ignore_unusable_rows() {
        let invalid = json!({"protocol_beneficiaries":["ak_1:0"]});
        let disabled = json!({
            "protocol_beneficiaries_enabled":false,"protocol_beneficiaries":["ak_1:0"]
        });
        for network in [b"ae_mainnet".as_slice(), b"ae_uat"] {
            for chain in [invalid.clone(), disabled.clone()] {
                let s = settings(network, chain).unwrap();
                assert!(s.reward_policy().is_none());
                let policy = Policy::for_network(s.profile(), None);
                let (retained, rows) = policy.split(&1000.into(), &0.into(), Protocol::Fortuna);
                assert_eq!(retained, (891.into(), 0.into()));
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].1, 109.into());
            }
        }
        let s = settings(b"local_iris_testnet", disabled).unwrap();
        let policy = s.reward_policy().unwrap();
        assert_eq!(
            policy.split(&1000.into(), &99.into(), Protocol::Iris),
            ((1000.into(), 99.into()), vec![])
        );
        assert_eq!(
            settings(b"local_iris_testnet", invalid),
            Err(Error::Beneficiaries(AllocationError::InvalidAccount))
        );
    }

    #[test]
    fn absent_empty_and_default_allocations_keep_distinct_startup_bindings() {
        let network = b"local_iris_testnet";
        let absent = settings(network, json!({})).unwrap();
        let empty = settings(network, json!({"protocol_beneficiaries":[]})).unwrap();
        let defaults = settings(network, json!({"protocol_beneficiaries_enabled":true})).unwrap();
        assert!(absent.reward_policy().is_none());
        assert_ne!(absent, empty);
        assert_ne!(empty, defaults);
        let share = |s: &Settings| {
            s.reward_policy()
                .unwrap()
                .split(&0.into(), &1000.into(), Protocol::Iris)
        };
        assert_eq!(share(&empty), ((0.into(), 1000.into()), vec![]));
        assert_eq!(share(&defaults).0, (0.into(), 891.into()));
    }

    #[test]
    fn startup_pays_only_scheduled_versions_and_checks_totals_per_version() {
        let chain = |a: &str, b: &str| {
            json!({
                "hard_forks":{"1":0,"3":1,"5":2},
                "protocol_beneficiaries":[row(1,a),row(2,b)]
            })
        };
        let allocations = chain("600:3:4", "600:4:5");
        let s = settings(b"private", allocations.clone()).unwrap();
        assert_eq!(s, settings(b"private", allocations).unwrap());
        let policy = s.reward_policy().unwrap();
        for (p, id) in [(Protocol::Fortuna, 1), (Protocol::Iris, 2)] {
            assert_eq!(
                policy.split(&12.into(), &19.into(), p),
                (
                    (5.into(), 8.into()),
                    vec![(AccountPublicKey([id; 32]), 18.into())]
                )
            );
        }
        assert_eq!(
            settings(b"private", chain("600:3:5", "600:4:5")),
            Err(Error::Beneficiaries(AllocationError::SumSharesTooLarge))
        );
        assert_eq!(
            settings(b"private", chain("1", "0")),
            Err(Error::Beneficiaries(AllocationError::InvalidShare))
        );
    }

    #[test]
    fn default_private_schedule_skips_disjoint_rewards_before_totaling_shares() {
        let recipients = json!([row(1, "900:3:5"), row(2, "900:3:5")]);
        let mut chain = json!({"protocol_beneficiaries":recipients});
        let s = settings(b"private", chain.clone()).unwrap();
        assert_eq!(s.profile().scheduled_protocol_at(1), Protocol::Ceres);
        assert_eq!(
            s.reward_policy()
                .unwrap()
                .split(&1000.into(), &0.into(), Protocol::Ceres),
            ((1000.into(), 0.into()), vec![])
        );
        chain["hard_forks"] = json!({"1":0,"3":1,"6":2});
        assert_eq!(
            settings(b"private", chain),
            Err(Error::Beneficiaries(AllocationError::SumSharesTooLarge))
        );
    }

    #[test]
    fn setup_reports_the_first_parse_error_even_after_an_excessive_share() {
        for (rows, error) in [
            (
                vec![row(1, "1001"), row(2, "0")],
                AllocationError::InvalidShare,
            ),
            (
                vec![row(1, "1:0:"), "ak_1:100".into()],
                AllocationError::InvalidFromProtocol,
            ),
            (
                vec![row(1, "1001"), "ak_1:100".into()],
                AllocationError::InvalidAccount,
            ),
            (vec![row(1, "1:5:3")], AllocationError::InvalidToProtocol),
        ] {
            let config = json!({"protocol_beneficiaries":rows});
            assert_eq!(
                settings(b"local_iris_testnet", config),
                Err(Error::Beneficiaries(error))
            );
        }
    }
}
