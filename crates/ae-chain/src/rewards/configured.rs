use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllocationError {
    InvalidFormat,
    InvalidAccount,
    InvalidShare,
    InvalidFromProtocol,
    InvalidToProtocol,
    SumSharesTooLarge,
}

// The original parser accepts arbitrary-length decimal text. Saturation is
// exact for the only comparisons here: a u32 protocol or at most 1000 shares.
// A large share on a range outside the schedule must remain ignorable.
fn decimal(text: &str) -> Result<u64, AllocationError> {
    if text.is_empty() {
        return Err(AllocationError::InvalidFormat);
    }
    text.bytes().try_fold(0u64, |value, digit| {
        if !digit.is_ascii_digit() {
            return Err(AllocationError::InvalidFormat);
        }
        Ok(value
            .saturating_mul(10)
            .saturating_add(u64::from(digit - b'0')))
    })
}

fn numbers(text: &str, min: u64, max: u64) -> Result<(u64, u64, u64), AllocationError> {
    let mut parts = text.split(':');
    let shares = decimal(parts.next().ok_or(AllocationError::InvalidFormat)?)?;
    match (parts.next(), parts.next(), parts.next()) {
        (None, None, None) => Ok((shares, min, max)),
        (Some(from), Some(to), None) => Ok((
            shares,
            if from.is_empty() { min } else { decimal(from)? },
            if to.is_empty() { max } else { decimal(to)? },
        )),
        _ => Err(AllocationError::InvalidFormat),
    }
}

impl Policy {
    // Each input pairs the caller's resolved recipient with the numeric
    // suffix "shares" or "shares:from:through". An absent list uses the
    // defaults. An explicit empty list distributes nothing.
    pub fn configured<'a>(
        network: &NetworkProfile,
        enabled: bool,
        rows: Option<
            impl IntoIterator<Item = Result<(AccountPublicKey, &'a str), AllocationError>>,
        >,
    ) -> Result<Self, AllocationError> {
        if matches!(network.network_id(), b"ae_mainnet" | b"ae_uat") {
            return Ok(Self::for_network(network, None));
        }
        if !enabled {
            return Ok(Self {
                enabled,
                beneficiaries: Vec::new(),
            });
        }
        // aec_dev_reward:protocols/0 also counts the pending community fork.
        let mut versions: Vec<_> = network
            .activations()
            .iter()
            .map(|entry| entry.protocol as u32)
            .chain(network.community_fork().map(|fork| fork.version))
            .map(|version| (version, 0u64))
            .collect();
        let min = u64::from(versions.first().ok_or(AllocationError::InvalidFormat)?.0);
        let max = u64::from(versions.last().ok_or(AllocationError::InvalidFormat)?.0);
        let mut beneficiaries = Vec::new();
        let mut overallocated = false;
        let mut add = |key, shares: u64, from: u64, through: u64| {
            if shares == 0 {
                return Err(AllocationError::InvalidShare);
            }
            if from == 0 {
                return Err(AllocationError::InvalidFromProtocol);
            }
            // The native callback ignores wholly disjoint intervals before
            // checking whether the endpoints are reversed.
            if through < min || from > max {
                return Ok(());
            }
            if through < from {
                return Err(AllocationError::InvalidToProtocol);
            }
            for (version, total) in &mut versions {
                if !(from..=through).contains(&u64::from(*version)) {
                    continue;
                }
                if shares > 1000 - *total {
                    // The original parses every row before checking totals.
                    // A later malformed row takes precedence over this error.
                    overallocated = true;
                    continue;
                }
                *total += shares;
                // Validate even a future numeric fork. Only representable
                // versions can be passed to split(). Expanding exact versions
                // prevents a gap in this schedule from admitting an overdraw.
                if let Ok(protocol) = Protocol::try_from(*version) {
                    beneficiaries.push(Beneficiary {
                        key,
                        shares,
                        from: protocol,
                        through: protocol,
                    });
                }
            }
            Ok(())
        };
        match rows {
            None => {
                for entry in Self::for_network(network, None).beneficiaries {
                    add(
                        entry.key,
                        entry.shares,
                        entry.from as u64,
                        entry.through as u64,
                    )?;
                }
            }
            Some(items) => {
                for row in items {
                    let (key, text) = row?;
                    let (shares, from, through) = numbers(text, min, max)?;
                    add(key, shares, from, through)?;
                }
            }
        }
        if overallocated {
            return Err(AllocationError::SumSharesTooLarge);
        }
        beneficiaries.sort_by_key(|b| (b.from, b.key, b.shares));
        Ok(Self {
            enabled,
            beneficiaries,
        })
    }
}
