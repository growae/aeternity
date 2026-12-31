use super::*;
use crate::configuration::application_input::Term;
use ae_sync::{
    chain::{hyperchain, pow},
    keys,
    registry::startup,
};
use serde_json::json;
use zeroize::Zeroizing;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mode {
    pub maintenance: bool,
    pub offline: bool,
    pub development: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplicationMode {
    Normal,
    Offline,
    Maintenance,
    Development,
}
impl Mode {
    // aecore_app:set_app_ctrl_mode/0, with maintenance taking precedence.
    pub fn application(self) -> ApplicationMode {
        if self.maintenance {
            ApplicationMode::Maintenance
        } else if self.offline {
            ApplicationMode::Offline
        } else if self.development {
            ApplicationMode::Development
        } else {
            ApplicationMode::Normal
        }
    }
}
impl Resolved<'_> {
    pub fn mode(&self) -> Result<Mode, Error> {
        let flag = |name| {
            self.get(&["system", name])?.map_or(Ok(false), |v| {
                v.as_bool().ok_or(Error::Field("system mode"))
            })
        };
        let development = match self.get(&["system", "dev_mode"])? {
            Some(v) => v.as_bool().ok_or(Error::Field("dev_mode"))?,
            None => self.get(&["fork_management", "network_id"])? == Some(&json!("ae_dev")),
        };
        Ok(Mode {
            maintenance: flag("maintenance_mode")?,
            offline: flag("offline_mode")?,
            development,
        })
    }
    pub fn network_id(&self, command_line: Option<&[u8]>) -> Result<Vec<u8>, Error> {
        fn bounded(bytes: &[u8]) -> Result<Vec<u8>, Error> {
            if bytes.len() > 65536 {
                return Err(Error::Limit);
            }
            Ok(bytes.to_vec())
        }
        if let Some(bytes) = command_line {
            return bounded(bytes);
        }
        if let Some(v) = self.find(
            &["fork_management", "network_id"],
            &[
                Strategy::User,
                Strategy::Application {
                    app: "aecore",
                    key: "network_id",
                },
            ],
        )? {
            let s = v.as_str().ok_or(Error::Field("network_id"))?;
            return bounded(s.as_bytes());
        }
        // aec_governance accepts a binary (including non-UTF8), never a
        // character list. Only the user setting participates in dev inference.
        if let Some(value) = typed::application_term(self.context, "aecore", &["network_id"])?
            && value.atom() != Some("undefined")
        {
            return bounded(value.binary().ok_or(Error::Field("network_id"))?);
        }
        Ok(if self.mode()?.development {
            b"ae_dev".to_vec()
        } else {
            b"ae_mainnet".to_vec()
        })
    }
    // Returns the actual key worker configuration; no files are created until
    // its existing owned worker is spawned. Password diagnostics stay redacted.
    pub fn keys(&self) -> Result<keys::Config, Error> {
        let default = self.data_directory("aecore")?.join("keys");
        let directory = match self.find(
            &["keys", "dir"],
            &[
                Strategy::User,
                Strategy::Application {
                    app: "aecore",
                    key: "keys_dir",
                },
            ],
        )? {
            Some(v) => path(&v)?,
            None => typed::key_directory(self.context)?.unwrap_or(default),
        };
        let password = match self.find(
            &["keys", "peer_password"],
            &[
                Strategy::User,
                Strategy::Application {
                    app: "aecore",
                    key: "peer_password",
                },
            ],
        )? {
            Some(value) => bytes(&value)?,
            None => typed::peer_password(self.context)?,
        };
        if password.len() > 65536 {
            return Err(Error::Limit);
        }
        Ok(keys::Config::new(directory, password))
    }
    pub fn peers(&self) -> Result<startup::Configuration, Error> {
        let configured = self.get(&["peers"])?;
        let blocked =
            self.user_or_application(&["blocked_peers"], "aecore", "blocked_peers", &json!([]))?;
        let captured_blocked = if self.get(&["blocked_peers"])?.is_none()
            && self.raw_application("aecore", "blocked_peers").is_none()
        {
            typed::startup_peer_list(self.context, "blocked_peers")?
        } else {
            None
        };
        let defaults = self.include_default_setting()?;
        fn peers(value: Option<&Value>) -> Result<Vec<Vec<u8>>, Error> {
            value.map_or(Ok(Vec::new()), |v| {
                v.as_array()
                    .ok_or(Error::Field("peers"))?
                    .iter()
                    .map(bytes)
                    .collect()
            })
        }
        Ok(startup::Configuration {
            peers: peers(configured)?,
            blocked_peers: captured_blocked.map_or_else(|| peers(Some(&blocked)), Ok)?,
            include_default_peers: defaults
                .as_bool()
                .ok_or(Error::Field("include_default_peers"))?,
            ..Default::default()
        })
    }
    fn include_default_setting(&self) -> Result<Value, Error> {
        self.find(
            &["include_default_peers"],
            &[
                Strategy::User,
                Strategy::SchemaDefault,
                Strategy::Value(&json!(true)),
            ],
        )?
        .ok_or(Error::Lookup)
    }
    // Called only when there are no caller-owned defaults. Check the default
    // flag before expanding the list for the configured chain identity.
    pub(crate) fn default_peer_inputs(
        &self,
        network: &[u8],
    ) -> Result<Option<Vec<Vec<u8>>>, Error> {
        if !self
            .include_default_setting()?
            .as_bool()
            .ok_or(Error::Field("include_default_peers"))?
        {
            return Ok(None);
        }

        let key = match network {
            b"ae_mainnet" => "mainnet_peers",
            b"ae_uat" => "testnet_peers",
            _ => "peers",
        };
        if self.raw_application("aecore", key).is_some() {
            let value = self
                .context
                .application("aecore", key)?
                .ok_or(Error::Lookup)?;
            let rows = value.as_array().ok_or(Error::Field("peer list"))?;
            return rows.iter().map(bytes).collect::<Result<_, _>>().map(Some);
        }
        typed::startup_peer_list(self.context, key)
    }
    pub fn mining(
        &self,
        system: &pow::configuration::System,
    ) -> Result<pow::configuration::Configuration, Error> {
        let empty = json!({});
        let user = self.get(&["mining", "cuckoo"])?.unwrap_or(&empty);
        // An empty modern list also suppresses the application list.
        let select = user.get("miners").is_none() && user.get("miner").is_none();
        let system = self.mining_system(system.clone(), select)?;
        pow::configuration::Configuration::from_value(user, &system).map_err(Error::Mining)
    }

    pub fn mining_edge_bits(
        &self,
        fallback: &num_bigint::BigInt,
    ) -> Result<num_bigint::BigInt, Error> {
        // Verification reads the pair but never constructs the worker list.
        let system = pow::configuration::System {
            edge_bits: fallback.clone(),
            miners: Vec::new(),
        };
        Ok(self.mining_system(system, false)?.edge_bits)
    }

    fn mining_system(
        &self,
        mut system: pow::configuration::System,
        select_miners: bool,
    ) -> Result<pow::configuration::System, Error> {
        let user = self.get(&["mining", "cuckoo", "edge_bits"])?;
        let edge = |value: &Value| {
            super::super::protocols::integer(value).ok_or(Error::Field("edge_bits"))
        };
        // aec_mining:get_options always requires a pair, even with an
        // edge override. Explicit embedding settings supersede sys.config.
        if let Some(application) = self.context.application("aecore", "aec_mining")? {
            let pair = application
                .as_array()
                .filter(|v| v.len() == 2)
                .ok_or(Error::Field("aec_mining"))?;
            if user.is_none() {
                system.edge_bits = edge(&pair[0])?;
            }
            if select_miners {
                system = system.with_miners(&pair[1]).map_err(Error::Mining)?;
            }
        } else if let Some([bits, miners]) = typed::mining_pair(self.context)? {
            if user.is_none() {
                system.edge_bits = bits.integer().ok_or(Error::Field("edge_bits"))?.clone();
            }
            if select_miners {
                system.miners = miners
                    .list()
                    .ok_or(Error::Field("system miners"))?
                    .iter()
                    .map(operator_miner)
                    .collect::<Result<_, _>>()?;
            }
        }
        if let Some(value) = user {
            system.edge_bits = edge(value)?;
        }
        Ok(system)
    }

    pub fn hyperchain(
        &self,
        height: &str,
    ) -> Result<hyperchain::configuration::Configuration, Error> {
        let value = self
            .get(&["chain", "consensus", height])?
            .ok_or(Error::Field("consensus"))?;
        if value.get("type").and_then(Value::as_str) != Some("hyperchain") {
            return Err(Error::Field("consensus type"));
        }
        let value = value
            .get("config")
            .ok_or(Error::Field("consensus config"))?;
        let data = Zeroizing::new(serde_json::to_vec(value).map_err(|_| Error::Encoding)?);
        hyperchain::configuration::Configuration::parse(&data).map_err(Error::Hyperchain)
    }
}

// Erlang system definitions use six-element tuples. The shared PoW
// configuration validates bounds, reverses the list and expands devices.
fn operator_miner(term: &Term) -> Result<pow::configuration::Miner, Error> {
    let Some([executable, arguments, header, repeats, devices, group]) = term.tuple() else {
        return Err(Error::Field("system miner"));
    };
    let text = |value: &Term, name| {
        let bytes = value.binary().ok_or(Error::Field(name))?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| Error::Encoding)
    };
    let addressed_instances = match devices {
        Term::Atom(s) if s == "undefined" => None,
        Term::List(ids) => Some(
            ids.iter()
                .map(|id| {
                    id.integer()
                        .cloned()
                        .ok_or(Error::Field("addressed_instances"))
                })
                .collect::<Result<_, _>>()?,
        ),
        _ => return Err(Error::Field("addressed_instances")),
    };
    Ok(pow::configuration::Miner {
        executable: text(executable, "executable")?,
        extra_args: text(arguments, "extra_args")?,
        hex_encoded_header: match header.atom() {
            Some("true") => true,
            Some("false") => false,
            _ => return Err(Error::Field("hex_encoded_header")),
        },
        repeats: repeats.integer().cloned().ok_or(Error::Field("repeats"))?,
        addressed_instances,
        executable_group: text(group, "executable_group")?,
    })
}
