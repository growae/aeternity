use super::*;
use ae_sync::chain::{
    hyperchain::conductor,
    pow::{configuration as mining, group, producer},
};
use ae_types::AccountPublicKey;
use configuration::resolution::{Resolved, Strategy};
use serde_json::{Value, json};
use std::time::Duration;

mod candidate;

// aeu_info:block_info discards release suffixes and concatenates the three
// decimal components. The header retains the low 32 bits of that integer.
const RELEASE_INFO: u32 = {
    let digits = concat!(
        env!("CARGO_PKG_VERSION_MAJOR"),
        env!("CARGO_PKG_VERSION_MINOR"),
        env!("CARGO_PKG_VERSION_PATCH")
    )
    .as_bytes();
    let mut value = 0_u32;
    let mut i = 0;
    while i < digits.len() {
        value = value
            .wrapping_mul(10)
            .wrapping_add((digits[i] - b'0') as u32);
        i += 1;
    }
    value
};

pub(super) struct Plan {
    candidate: candidate::Setting,
    beneficiary: Option<AccountPublicKey>,
    autostart: bool,
    strict: bool,
}
impl Plan {
    fn command_beneficiary(
        resolved: &Resolved<'_>,
    ) -> Result<ae_sync::chain::on_demand::runtime::Beneficiary, Error> {
        use ae_codec::api::{ApiType, SafeDecodeError, decode_as};
        let value = resolved
            .find(
                &["mining", "beneficiary"],
                &[
                    Strategy::User,
                    Strategy::Application {
                        app: "aecore",
                        key: "beneficiary",
                    },
                ],
            )
            .map_err(|e| Error::at("beneficiary", e))?;
        Ok(value
            .map(|value| {
                let text = value.as_str().ok_or(SafeDecodeError::InvalidEncoding)?;
                let key = decode_as(ApiType::AccountPubkey, text)?;
                Ok(AccountPublicKey(
                    key.try_into()
                        .map_err(|_| SafeDecodeError::InvalidEncoding)?,
                ))
            })
            .transpose())
    }
    pub fn resolve(
        resolved: &Resolved<'_>,
        family: runtime::Family,
        stratum: bool,
    ) -> Result<Self, Error> {
        let read = |name, application, fallback| {
            resolved
                .user_or_application(&["mining", name], "aecore", application, &fallback)
                .map_err(|e| Error::at("production configuration", e))
        };
        let flag = |value: Value| {
            value
                .as_bool()
                .ok_or_else(|| Error::at("production configuration", "boolean required"))
        };
        let mode = resolved
            .mode()
            .map_err(|e| Error::at("application mode", e))?;
        let autostart = flag(read("autostart", "autostart", json!(false))?)? && !mode.maintenance;
        const STRICT: &str = "strictly_follow_top";
        let path = &["mining", STRICT];
        let strict = if mode.development
            && resolved
                .get(path)
                .map_err(|e| Error::at("production configuration", e))?
                .is_none()
        {
            true
        } else if let Some(value) = resolved
            .find(
                path,
                &[
                    Strategy::User,
                    Strategy::Application {
                        app: "aecore",
                        key: STRICT,
                    },
                ],
            )
            .map_err(|e| Error::at("production configuration", e))?
        {
            flag(value)?
        } else {
            // The conductor reads application:get_env directly. Only boolean
            // atoms are valid when no user or embedding override was supplied.
            match resolved
                .operator_environment()
                .and_then(|env| env.get("aecore", STRICT))
            {
                None => false,
                Some(term) => match term.atom() {
                    Some("true") => true,
                    Some("false") => false,
                    _ => return Err(Error::at("production configuration", "boolean required")),
                },
            }
        };
        let beneficiary = if family == runtime::Family::Hyperchain || stratum {
            None
        } else {
            resolved
                .find(
                    &["mining", "beneficiary"],
                    &[
                        Strategy::User,
                        Strategy::Application {
                            app: "aecore",
                            key: "beneficiary",
                        },
                    ],
                )
                .map_err(|e| Error::at("beneficiary", e))?
                .map(|v| {
                    let text = v
                        .as_str()
                        .ok_or_else(|| Error::at("beneficiary", "account address required"))?;
                    let key = ae_codec::api::decode_as(ae_codec::api::ApiType::AccountPubkey, text)
                        .map_err(|e| Error::at("beneficiary", e))?;
                    Ok(AccountPublicKey(key.try_into().map_err(|_| {
                        Error::at("beneficiary", "account key length")
                    })?))
                })
                .transpose()?
        };
        Ok(Self {
            candidate: candidate::Setting::resolve(resolved)
                .map_err(|e| Error::at("micro block candidate timeout", e))?,
            beneficiary,
            autostart,
            strict,
        })
    }
    pub(super) fn candidate_warning(&self, cycle: u64) -> Option<&'static str> {
        self.candidate.warning(cycle)
    }
    fn miners(resolved: &Resolved<'_>) -> Result<mining::Configuration, Error> {
        // Native init_instances runs for local PoW and Stratum, even without
        // a local beneficiary or autostart. The resolver also validates the
        // expanded instance count, before any executable is prepared.
        resolved
            .mining(&mining::System::default())
            .map_err(|e| Error::at("miner configuration", e))
    }
    fn timeout(resolved: &Resolved<'_>) -> Result<Option<Duration>, Error> {
        let value = resolved
            .user_or_application(
                &["mining", "attempt_timeout"],
                "aecore",
                "mining_attempt_timeout",
                &json!(3_600_000),
            )
            .map_err(|e| Error::at("mining attempt timeout", e))?;
        if value == json!("infinity") {
            Ok(None)
        } else {
            value
                .as_u64()
                .filter(|n| *n > 0)
                .map(|n| Some(Duration::from_millis(n)))
                .ok_or_else(|| {
                    Error::at("mining attempt timeout", "positive milliseconds required")
                })
        }
    }
    pub fn settings(
        &self,
        resolved: &Resolved<'_>,
        node: &runtime::Prepared,
        directories: &mining::Directories,
        cache_source: Arc<dyn ae_mempool::gossip::CapacitySource>,
        stratum: Option<crate::stratum::configured::Config>,
    ) -> Result<runtime::Settings, Error> {
        Ok(match node.family() {
            family @ (runtime::Family::Cuckoo | runtime::Family::OnDemand) => {
                let configuration = Self::miners(resolved)?;
                if self.autostart && self.beneficiary.is_none() && stratum.is_none() {
                    // Native init accepts this state, then its ready-key
                    // continuation fails. Report the same unavailable mode
                    // before launching owners, after consuming instance input.
                    return Err(Error::at(
                        "autostart: beneficiary not configured",
                        "local block production requires a beneficiary",
                    ));
                }
                let mut config: crate::pow::Config = crate::pow::Config {
                    stratum: stratum.map(Arc::new),
                    ..Default::default()
                };
                config.production.producer.external_key_work = config.stratum.is_some();
                if config.stratum.is_some()
                    && node
                        .configured()
                        .chain()
                        .identity()
                        .consensus_schedule()
                        .iter()
                        .any(|(_, algorithm)| {
                            *algorithm == ae_protocol::ConsensusAlgorithm::OnDemand
                        })
                {
                    config.production.command_beneficiary =
                        Some(Self::command_beneficiary(resolved)?);
                }
                let cycle = node.configured().chain().settings().micro_cycle_ms();
                config.production.producer.micro_cycle_ms = cycle;
                config.production.generator.packing.timeout = self.candidate.timeout();
                config.production.generator.packing.window_ms =
                    i64::try_from(cycle).map_err(|e| Error::at("micro cycle", e))?;
                config.production.producer.enabled = self.autostart;
                config.production.producer.strictly_follow_top = self.strict;
                if let Some(beneficiary) = self.beneficiary {
                    let mut mining = producer::mining::Config::new(beneficiary);
                    mining.release_info = RELEASE_INFO;
                    mining.attempt_timeout = Self::timeout(resolved)?;
                    let prepared = if family == runtime::Family::OnDemand {
                        configuration.prepare_on_demand(mining)
                    } else {
                        configuration.prepare(directories, Default::default(), mining)
                    };
                    config.production.mining = Some(
                        prepared
                            .map_err(|e| Error::at("miner configuration", e))?
                            .config,
                    );
                }
                let automatic = Box::new(runtime::Automatic {
                    config,
                    clocks: Arc::new(group::SystemClocks::default()),
                });
                if family == runtime::Family::OnDemand {
                    runtime::Settings::OnDemandAutomatic(automatic)
                } else {
                    runtime::Settings::Cuckoo(automatic)
                }
            }
            runtime::Family::Hyperchain => {
                let (gossip, cache) = ae_storage::pool::worker::GossipCache::managed_with_source(
                    cache_source,
                    100_000,
                )
                .map_err(|e| Error::at("gossip cache", e))?;
                let mut runtime = node.hyperchain().expect("checked family").runtime();
                runtime.gossip = gossip;
                runtime.producing = self.autostart;
                runtime.production.release_info = RELEASE_INFO;
                runtime.production.strictly_follow_top = self.strict;
                runtime.production.timeout = self.candidate.timeout();
                runtime::Settings::Hyperchain(Box::new(runtime::Hyperchain {
                    config: Default::default(),
                    runtime,
                    services: Default::default(),
                    cache,
                    identity: crate::hyperchain::Identity::Managed,
                    clocks: Arc::new(|_| Ok(conductor::runtime::SystemClock)),
                }))
            }
        })
    }
}

#[cfg(test)]
mod tests;
