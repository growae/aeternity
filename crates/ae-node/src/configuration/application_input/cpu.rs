//! Fixed callback profile, separate from acquisition availability. Native
//! jobs_sampler accepts arbitrary modules; this projection deliberately does not.
use super::{Error, Term};
use ae_sync::{
    jobs::{sampler::cpu, scalar::Bounds},
    tx_pool_feedback::Sampling,
};
use num_bigint::BigInt;

type Levels = Vec<(cpu::Number, BigInt)>;

fn mempool(term: &Term) -> bool {
    let Some(fields) = term.tuple().filter(|fields| fields.len() == 3) else {
        return false;
    };
    fields[0].binary() == Some(b"mempool.size")
        && fields[1].atom() == Some("aec_sampler_tx_pool")
        && fields[2].list().is_some_and(|values| values.is_empty())
}

fn cpu(term: &Term) -> Result<Levels, Error> {
    let unsupported = || Error::Unsupported("jobs CPU sampler declaration");
    let fields = term
        .tuple()
        .filter(|v| v.len() == 3)
        .ok_or_else(unsupported)?;
    if fields[0].atom() != Some("cpu") || fields[1].atom() != Some("jobs_sampler_cpu") {
        return Err(unsupported());
    }
    let options = fields[2].list().ok_or_else(unsupported)?;
    // The supported option profile is [] or one {levels, List}. Other native
    // proplist forms remain explicit unsupported input, not normalized options.
    let rows = match options {
        [] => {
            return Ok(vec![
                (cpu::Number::Integer(80.into()), 1.into()),
                (cpu::Number::Integer(90.into()), 2.into()),
                (cpu::Number::Integer(100.into()), 3.into()),
            ]);
        }
        [Term::Tuple(pair)] if pair.len() == 2 && pair[0].atom() == Some("levels") => {
            pair[1].list().ok_or_else(unsupported)?
        }
        _ => return Err(unsupported()),
    };
    let bounds = Bounds::default();
    if rows.len() > bounds.entries {
        return Err(Error::Limit);
    }
    rows.iter()
        .map(|row| {
            let pair = row
                .tuple()
                .filter(|v| v.len() == 2)
                .ok_or_else(unsupported)?;
            let level = pair[1].integer().ok_or_else(unsupported)?;
            if level.bits() > bounds.integer_bits {
                return Err(Error::Limit);
            }
            let threshold = match &pair[0] {
                Term::Integer(value) if value.bits() <= bounds.integer_bits => {
                    cpu::Number::Integer(value.clone())
                }
                Term::Integer(_) => return Err(Error::Limit),
                Term::Float(bits) => cpu::Number::Float(
                    cpu::FiniteF64::new(f64::from_bits(*bits)).map_err(|_| unsupported())?,
                ),
                _ => return Err(unsupported()),
            };
            Ok((threshold, level.clone()))
        })
        .collect()
}

pub(super) fn selection(term: Option<&Term>) -> Result<(Sampling, Option<Levels>), Error> {
    let Some(term) = term else {
        return Ok((Sampling::Disabled, None));
    };
    match term.list().ok_or(Error::Unsupported("jobs.samplers"))? {
        [] => Ok((Sampling::Disabled, None)),
        [only] if mempool(only) => Ok((Sampling::Mempool, None)),
        [only] => Ok((Sampling::Cpu, Some(cpu(only)?))),
        [first, second] if mempool(first) => Ok((Sampling::MempoolCpu, Some(cpu(second)?))),
        [first, second] if mempool(second) => Ok((Sampling::CpuMempool, Some(cpu(first)?))),
        // Preserve declaration order without dropping or merging repeated callbacks.
        _ => Err(Error::Unsupported("jobs sampler order or callback profile")),
    }
}
