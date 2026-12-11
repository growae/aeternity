// aec_fork_block_settings:is_custom_fork/1 and aec_block_fork:apply/3,
// aeternity fa2a6d7. ISC notice in repository LICENSE.
use super::{
    chain::Settings,
    consensus::Kind,
    presets::{self, Asset, Error, Limits},
    protocols,
    resolution::{Resolved, Strategy},
};
use ae_chain::forks::{Allocations, CustomForks, Migration, PresetForks};
use ae_protocol::Protocol;
pub mod contracts;
use ae_codec::rlp::{self, Rlp};
use ae_types::{AccountPublicKey, Unsigned};
use serde_json::Value;
use std::path::Path;

// The native selector considers a missing entry in a present map custom too.
// Public network IDs do not bypass it; a matching community version does.
pub fn is_custom(
    forks: Option<&Value>,
    protocol: u32,
    community: Option<u32>,
) -> Result<bool, Error> {
    let Some(forks) = forks else {
        return Ok(false);
    };
    let map = forks
        .as_object()
        .ok_or(Error::Configuration("hard_forks"))?;
    Ok(map
        .get(&protocol.to_string())
        .and_then(protocols::integer)
        .is_none()
        && community != Some(protocol))
}

#[derive(Debug, Clone, Default)]
pub struct Loaded {
    allocations: CustomForks,
    canonical: Vec<u8>,
    presets: PresetForks,
    preset_canonical: Vec<u8>,
}
impl Loaded {
    // Capture future custom allocations and noncustom presets before opening storage.
    // Limits cover total bytes, accounts and contracts across all forks.
    pub fn load(
        resolved: &Resolved<'_>,
        settings: &Settings,
        cwd: &Path,
        limits: Limits,
    ) -> Result<Self, Error> {
        let forks = resolved
            .find(
                &["chain", "hard_forks"],
                &[
                    Strategy::User,
                    Strategy::Application {
                        app: "aecore",
                        key: "hard_forks",
                    },
                    Strategy::SchemaDefault,
                ],
            )
            .map_err(Error::Resolution)?;
        let custom = resolved
            .get(&["system", "custom_prefunded_accs_file"])
            .map_err(Error::Resolution)?;
        let data = resolved
            .data_directory("aecore")
            .map_err(Error::Resolution)?;
        let profile = settings.profile();
        let community = profile.community_fork().map(|f| f.version);
        let pos = settings.consensus().genesis().kind() == Kind::Hyperchain;
        let mut remaining = Limits {
            accounts: limits
                .accounts
                .min(ae_chain::forks::Limits::default().max_accounts),
            contracts: limits
                .contracts
                .min(ae_chain::forks::Limits::default().max_contracts),
            ..limits
        };
        let mut allocations = CustomForks::new();
        let mut presets = PresetForks::new();
        let mut future: std::collections::BTreeSet<_> = profile
            .activations()
            .iter()
            .skip(1)
            .map(|a| a.protocol)
            .collect();
        if let Some(protocol) = community.and_then(|v| Protocol::try_from(v).ok()) {
            future.insert(protocol);
        }
        for protocol in future {
            let custom_fork = is_custom(forks.as_ref(), protocol as u32, community)?;
            if !custom_fork
                && !matches!(
                    protocol,
                    Protocol::Minerva | Protocol::Fortuna | Protocol::Lima
                )
            {
                continue;
            }
            let mut read = |asset| -> Result<Vec<(AccountPublicKey, Unsigned)>, Error> {
                let source = presets::source(
                    &data,
                    profile.network_id(),
                    pos,
                    protocol as u32,
                    asset,
                    forks.as_ref(),
                    custom,
                )?;
                let bytes = source.read_at(cwd, remaining.bytes)?;
                let rows = presets::parse_accounts(&bytes, remaining)?;
                remaining.bytes -= bytes.len();
                remaining.accounts -= rows.len();
                let mut entries = rows
                    .into_iter()
                    .map(|a| Ok((a.public_key, presets::balance(&a.amount)?)))
                    .collect::<Result<Vec<_>, Error>>()?;
                // Stable ordering preserves duplicate entries, unlike genesis
                // map merging. Even a zero allocation creates a missing account.
                entries.sort_by_key(|(key, _)| *key);
                Ok(entries)
            };
            let primary = read(Asset::Accounts)?;
            let extra = if custom_fork || protocol == Protocol::Lima {
                read(Asset::ExtraAccounts)?
            } else {
                vec![]
            };
            let account_sets = Allocations {
                accounts: primary,
                extra,
            };
            if custom_fork {
                allocations.insert(protocol, account_sets);
            } else {
                let contracts = if protocol == Protocol::Lima {
                    // lima_contracts/0 always reads its hardcoded filename;
                    // generic contracts_file configuration is not consulted.
                    let source = presets::source(
                        &data,
                        profile.network_id(),
                        pos,
                        protocol as u32,
                        Asset::Contracts,
                        None,
                        None,
                    )?;
                    let bytes = source.read_at(cwd, remaining.bytes)?;
                    let contracts = contracts::decode(&bytes, remaining)?;
                    remaining.bytes -= bytes.len();
                    remaining.contracts -= contracts.len();
                    contracts
                } else {
                    vec![]
                };
                let migration = Migration {
                    allocations: account_sets,
                    contracts,
                };
                let bundled = ae_chain::forks::public(profile, protocol)
                    .map_err(|_| Error::Configuration("bundled fork"))?;
                // Identical packaged public data and empty private defaults
                // retain established identities and the bundled execution path.
                if migration != bundled {
                    presets.insert(protocol, migration);
                }
            }
        }
        let canonical = canonical_allocations(&allocations);
        let preset_canonical = contracts::canonical(&presets);
        Ok(Self {
            allocations,
            canonical,
            presets,
            preset_canonical,
        })
    }
    pub fn allocations(&self) -> &CustomForks {
        &self.allocations
    }
    pub fn presets(&self) -> &PresetForks {
        &self.presets
    }
    pub(crate) fn preset_canonical(&self) -> &[u8] {
        &self.preset_canonical
    }
    pub(crate) fn canonical(&self) -> &[u8] {
        &self.canonical
    }
}

fn canonical_allocations(allocations: &CustomForks) -> Vec<u8> {
    if allocations.is_empty() {
        vec![]
    } else {
        let versions: Vec<_> = allocations.keys().map(|p| [*p as u8]).collect();
        let entries = |accounts: &[(AccountPublicKey, Unsigned)]| {
            rlp::encode(&Rlp::List(
                accounts
                    .iter()
                    .map(|(key, amount)| {
                        Rlp::List(vec![Rlp::Bytes(&key.0), Rlp::Bytes(amount.as_bytes())])
                    })
                    .collect(),
            ))
        };
        let encoded: Vec<_> = allocations
            .values()
            .map(|a| (entries(&a.accounts), entries(&a.extra)))
            .collect();
        rlp::encode(&Rlp::List(
            versions
                .iter()
                .zip(&encoded)
                .map(|(version, (accounts, extra))| {
                    Rlp::List(vec![
                        Rlp::Bytes(version),
                        Rlp::Bytes(accounts),
                        Rlp::Bytes(extra),
                    ])
                })
                .collect(),
        ))
    }
}
