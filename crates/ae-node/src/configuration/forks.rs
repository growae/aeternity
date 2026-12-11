// aec_fork_block_settings:is_custom_fork/1 and aec_block_fork:apply/3,
// aeternity fa2a6d7. ISC notice in repository LICENSE.
use super::{
    chain::Settings,
    consensus::Kind,
    presets::{self, Asset, Error, Limits},
    protocols,
    resolution::{Resolved, Strategy},
};
use ae_chain::forks::{Allocations, CustomForks};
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
}
impl Loaded {
    // Capture all future scheduled custom allocations before opening storage.
    // Limits cover the total bytes and entries across both files and all forks.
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
            ..limits
        };
        let mut allocations = CustomForks::new();
        for activation in profile.activations().iter().skip(1) {
            let protocol = activation.protocol;
            if !is_custom(forks.as_ref(), protocol as u32, community)? {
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
            allocations.insert(
                protocol,
                Allocations {
                    accounts: read(Asset::Accounts)?,
                    extra: read(Asset::ExtraAccounts)?,
                },
            );
        }
        // Empty custom forks must remain present: they suppress built-in public
        // migrations, including Lima contracts. Paths and whitespace do not
        // affect the execution binding; ordered account entries do.
        let canonical = if allocations.is_empty() {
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
        };
        Ok(Self {
            allocations,
            canonical,
        })
    }
    pub fn allocations(&self) -> &CustomForks {
        &self.allocations
    }
    pub(crate) fn canonical(&self) -> &[u8] {
        &self.canonical
    }
}
