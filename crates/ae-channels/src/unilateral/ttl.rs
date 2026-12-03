// aesc_fsm:default_ttl/adjust_ttl and maps:merge, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::{RawTtl, funding};
use ae_types::Unsigned;

#[cfg(test)]
mod tests;

pub enum Progress {
    Height(Height),
    Ready(RawTtl),
}
pub struct Height {
    caller: Option<RawTtl>,
    limits: funding::Limits,
}
// The selected default is evaluated even when maps:merge later discards it.
pub fn defaults(
    selected: &RawTtl,
    caller: Option<&RawTtl>,
    limits: funding::Limits,
) -> Result<Progress, funding::Error> {
    selected.validate(limits)?;
    Ok(match selected {
        RawTtl::Undefined => Progress::Height(Height {
            caller: caller.cloned(),
            limits,
        }),
        _ => Progress::Ready(caller.unwrap_or(selected).clone()),
    })
}
pub fn adjust(value: &RawTtl, limits: funding::Limits) -> Result<Progress, funding::Error> {
    defaults(value, None, limits)
}
impl Height {
    pub fn resume(self, height: &Unsigned) -> Result<RawTtl, funding::Error> {
        self.limits.check(height)?;
        let value = height.add(&100.into());
        self.limits.check(&value)?;
        Ok(self
            .caller
            .unwrap_or_else(|| RawTtl::Integer(funding::number(&value))))
    }
}
// Fixed-context convenience for pure callers; node owners supply a fresh
// header to each Height continuation instead of reusing the signing pin.
pub fn resolve(progress: Progress, height: &Unsigned) -> Result<RawTtl, funding::Error> {
    match progress {
        Progress::Height(next) => next.resume(height),
        Progress::Ready(value) => Ok(value),
    }
}
