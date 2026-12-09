use super::*;
use crate::configuration::{application_input::Term, resolution::PeerPool};
use num_traits::ToPrimitive;

fn integer(value: &Term, field: &'static str) -> Result<u64, Error> {
    value
        .integer()
        .and_then(ToPrimitive::to_u64)
        .ok_or(Error::Range(field))
}
fn size(value: &Term, field: &'static str) -> Result<usize, Error> {
    usize::try_from(integer(value, field)?).map_err(|_| Error::Range(field))
}
fn number(value: &Term, field: &'static str) -> Result<f64, Error> {
    match value {
        Term::Integer(n) => n.to_f64(),
        Term::Float(bits) => Some(f64::from_bits(*bits)),
        _ => None,
    }
    .filter(|v| v.is_finite())
    .ok_or(Error::Range(field))
}

pub(super) fn pool(
    resolved: &Resolved<'_>,
    input: PeerPool<'_>,
) -> Result<(discovery::Config, BTreeSet<&'static str>), Error> {
    // Explicit entropy controls retain the embedding API's unsupported boundary.
    // Pure configuration does not reproduce native eager random-source effects.
    for name in ["secret", "seed"] {
        if input.raw(name)?.is_some() {
            return Err(Error::Unsupported(name));
        }
    }
    let mut raw_geometry = Vec::with_capacity(9);
    for name in [
        "verif_bcount",
        "verif_bsize",
        "verif_group_shard",
        "unver_bcount",
        "unver_bsize",
        "unver_source_shard",
        "unver_group_shard",
        "unver_max_refs",
        "eviction_skew",
    ] {
        raw_geometry.push((name, input.raw(name)?));
    }
    if input
        .raw("disable_strong_random")?
        .is_some_and(|value| value.atom() != Some("false"))
    {
        return Err(Error::Unsupported("disable_strong_random"));
    }
    let read = |key, raw_key, fallback| {
        input.read(
            key,
            raw_key,
            resolved.get(&["sync", "peer_pool", key])?,
            fallback,
        )
    };
    // All four eager defaults run in original new/1 order before strict Rust
    // numeric conversion. Whole-value setup failures remain visible even if a
    // raw option later overrides that getter's return value.
    let probability = read(
        "select_verified_peer_probability",
        "select_verif_prob",
        Term::Float(1.0_f64.to_bits()),
    )?;
    let lapse = read(
        "max_update_lapse",
        "max_update_lapse",
        Term::Integer(10_800_000.into()),
    )?;
    let standby = read(
        "standby_times",
        "standby_times",
        Term::List(
            [5000, 15000, 30000, 60000, 120000, 300000, 600000]
                .into_iter()
                .map(|n| Term::Integer(n.into()))
                .collect(),
        ),
    )?;
    let rejections = read("max_rejections", "max_rejections", Term::Integer(7.into()))?;

    let mut config = discovery::Config::default();
    let mut geometry = BTreeSet::new();
    for (name, value) in raw_geometry {
        let Some(value) = value else { continue };
        match name {
            "verif_bcount" => config.verified_buckets = size(&value, name)?,
            "verif_bsize" => config.verified_size = size(&value, name)?,
            "verif_group_shard" => config.verified_group_shard = size(&value, name)?,
            "unver_bcount" => config.unverified_buckets = size(&value, name)?,
            "unver_bsize" => config.unverified_size = size(&value, name)?,
            "unver_source_shard" => config.unverified_source_shard = size(&value, name)?,
            "unver_group_shard" => config.unverified_group_shard = size(&value, name)?,
            "unver_max_refs" => config.maximum_references = size(&value, name)?,
            "eviction_skew" => config.eviction_skew = number(&value, name)?,
            _ => unreachable!(),
        }
        geometry.insert(name);
    }
    config.verified_probability = number(&probability, "select_verified_peer_probability")?;
    config.maximum_update_lapse = integer(&lapse, "max_update_lapse")?;
    let times = standby
        .list()
        .filter(|values| !values.is_empty() && values.len() <= 1024)
        .ok_or(Error::Range("standby_times"))?;
    config.standby_times = times
        .iter()
        .map(|v| integer(v, "standby_times"))
        .collect::<Result<_, _>>()?;
    config.maximum_rejections = integer(&rejections, "max_rejections")?;
    config.validate().map_err(|_| Error::Range("peer_pool"))?;
    Ok((config, geometry))
}
