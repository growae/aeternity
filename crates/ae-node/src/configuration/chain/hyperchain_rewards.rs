use super::{Resolved, presets};
use ae_types::Unsigned;

// aec_consensus_hc reads its reward policy from the user configuration at
// literal height zero. The application can select a different plugin config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Rewards {
    pub(crate) fixed_coinbase: Unsigned,
    pub(crate) fee_distribution: [Unsigned; 3],
}

impl Rewards {
    pub(super) fn resolve(resolved: &Resolved<'_>) -> Result<Self, presets::Error> {
        let config = resolved
            .get(&["chain", "consensus", "0", "config"])
            .map_err(presets::Error::Resolution)?;
        let fixed_coinbase = config
            .and_then(|c| c.get("fixed_coinbase"))
            .map_or(Ok(0.into()), presets::balance)?;
        let fee_distribution = match config.and_then(|c| c.get("fee_distribution")) {
            None => [0.into(), 100.into(), 0.into()],
            Some(value) => {
                let Some([before, current, after]) = value.as_array().map(Vec::as_slice) else {
                    return Err(presets::Error::Configuration("fee_distribution"));
                };
                [
                    presets::balance(before)?,
                    presets::balance(current)?,
                    presets::balance(after)?,
                ]
            }
        };
        Ok(Self {
            fixed_coinbase,
            fee_distribution,
        })
    }
}
