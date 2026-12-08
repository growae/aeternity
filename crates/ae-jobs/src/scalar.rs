//! Pure local-modifier arithmetic. No queue, timer, sampler or metrics owner is
//! created or updated here. Callers retain responsibility for those lifetimes.
use num_bigint::{BigInt, Sign};
use num_traits::{FromPrimitive, ToPrimitive, Zero};
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeFault {
    Badarg,
    BadmatchFalse,
    Badarith,
    FunctionClause,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Limit,
    UnsupportedText,
    Native(NativeFault),
}

/// Native atom `cpu` is distinct from every binary indicator, including `cpu`.
/// Variant order preserves Erlang atom-before-binary ordering in active records.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Indicator {
    Cpu,
    Binary(Vec<u8>),
}
impl From<Vec<u8>> for Indicator {
    fn from(value: Vec<u8>) -> Self {
        Self::Binary(value)
    }
}
impl Indicator {
    pub fn text_len(&self) -> usize {
        match self {
            Self::Cpu => 3,
            Self::Binary(value) => value.len(),
        }
    }
}
mod sealed {
    pub trait Key {}
    impl Key for Vec<u8> {}
    impl Key for super::Indicator {}
}
/// The two supported owned key domains. External implementations are sealed.
pub trait ModifierKey: sealed::Key + Clone + Eq {
    fn text_len(&self) -> usize;
}
impl ModifierKey for Vec<u8> {
    fn text_len(&self) -> usize {
        self.len()
    }
}
impl ModifierKey for Indicator {
    fn text_len(&self) -> usize {
        Indicator::text_len(self)
    }
}

/// Local scalar-input allowances, independent of operational queue limits.
/// These bound retained input and arithmetic work, not physical heap usage.
#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    pub entries: usize,
    pub text_bytes: usize,
    pub integer_bits: u64,
}
impl Default for Bounds {
    fn default() -> Self {
        Self {
            entries: 256,
            text_bytes: 16_384,
            integer_bits: 4096,
        }
    }
}
impl Bounds {
    fn number(self, n: &BigInt) -> Result<(), Error> {
        if n.bits() > self.integer_bits {
            Err(Error::Limit)
        } else {
            Ok(())
        }
    }
    pub(crate) fn pairs<K: ModifierKey>(self, pairs: &[(K, BigInt)]) -> Result<(), Error> {
        if pairs.len() > self.entries {
            return Err(Error::Limit);
        }
        let mut bytes = 0usize;
        for (key, value) in pairs {
            bytes = bytes.checked_add(key.text_len()).ok_or(Error::Limit)?;
            if bytes > self.text_bytes {
                return Err(Error::Limit);
            }
            self.number(value)?;
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct Thresholds(Vec<(BigInt, BigInt)>);
impl Thresholds {
    /// Preserve order and duplicates; native pick_step stops at the first
    /// threshold greater than the latest successful sample.
    pub fn new(pairs: Vec<(BigInt, BigInt)>, bounds: Bounds) -> Result<Self, Error> {
        if pairs.len() > bounds.entries {
            return Err(Error::Limit);
        }
        for (threshold, level) in &pairs {
            bounds.number(threshold)?;
            bounds.number(level)?;
            if threshold.sign() == Sign::Minus || level.sign() == Sign::Minus {
                return Err(Error::Native(NativeFault::BadmatchFalse));
            }
        }
        Ok(Self(pairs))
    }
    pub fn pairs(&self) -> &[(BigInt, BigInt)] {
        &self.0
    }
    pub fn level(&self, latest_success: Option<&BigInt>) -> BigInt {
        let Some(value) = latest_success else {
            return BigInt::zero();
        };
        let mut level = BigInt::zero();
        for (threshold, next) in &self.0 {
            if value < threshold {
                break;
            }
            level = next.clone();
        }
        level
    }
    /// ASCII binary-form parser. Horizontal space around delimiters is
    /// consumed; unmatched segments are skipped as in the native comprehension.
    /// Other text is explicitly unsupported, not classified as native badarg.
    pub fn parse_ascii(text: &[u8], bounds: Bounds) -> Result<Self, Error> {
        if text.len() > bounds.text_bytes {
            return Err(Error::Limit);
        }
        if !text.is_ascii() {
            return Err(Error::UnsupportedText);
        }
        let mut pairs = Vec::new();
        for segment in split_horizontal(text, b',') {
            let fields = split_horizontal(segment, b':');
            if let [threshold, level] = fields.as_slice() {
                if pairs.len() == bounds.entries {
                    return Err(Error::Limit);
                }
                pairs.push((integer(threshold, bounds)?, integer(level, bounds)?));
            }
        }
        Self::new(pairs, bounds)
    }
}
fn split_horizontal(mut text: &[u8], separator: u8) -> Vec<&[u8]> {
    let mut fields = Vec::new();
    while let Some(at) = text.iter().position(|b| *b == separator) {
        let mut before = &text[..at];
        while before.last().is_some_and(|b| matches!(b, b' ' | b'\t')) {
            before = &before[..before.len() - 1];
        }
        fields.push(before);
        text = &text[at + 1..];
        while text.first().is_some_and(|b| matches!(b, b' ' | b'\t')) {
            text = &text[1..];
        }
    }
    fields.push(text);
    fields
}
fn integer(text: &[u8], bounds: Bounds) -> Result<BigInt, Error> {
    let digits = match text.first() {
        Some(b'+' | b'-') => &text[1..],
        _ => text,
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return Err(Error::Native(NativeFault::Badarg));
    }
    let value = BigInt::parse_bytes(text, 10).ok_or(Error::Native(NativeFault::Badarg))?;
    bounds.number(&value)?;
    Ok(value)
}

/// Append order, not timestamp sorting or a running maximum. A failed/ignored
/// sample (`None`) retains the successful history. Sampling/logging is external.
#[derive(Debug)]
pub struct History {
    values: VecDeque<BigInt>,
    capacity: usize,
    bounds: Bounds,
}
impl History {
    pub fn new(capacity: usize, bounds: Bounds) -> Result<Self, Error> {
        if capacity == 0 || capacity > bounds.entries {
            return Err(Error::Limit);
        }
        Ok(Self {
            values: VecDeque::new(),
            capacity,
            bounds,
        })
    }
    pub fn record(&mut self, successful: Option<&BigInt>) -> Result<(), Error> {
        if let Some(value) = successful {
            self.bounds.number(value)?;
            let value = value.clone();
            if self.values.len() == self.capacity {
                self.values.pop_front();
            }
            self.values.push_back(value);
        }
        Ok(())
    }
    pub fn latest(&self) -> Option<&BigInt> {
        self.values.back()
    }
    pub fn len(&self) -> usize {
        self.values.len()
    }
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

/// Only the integer local weight form is represented. Remote averages/maxima
/// and arbitrary modifier callbacks require separate integration and evidence.
#[derive(Debug)]
pub struct KeyedModifiers<K> {
    preset: BigInt,
    configured: Vec<(K, BigInt)>,
    active: Vec<(K, BigInt)>,
    bounds: Bounds,
}
pub type Modifiers = KeyedModifiers<Vec<u8>>;
pub type IndicatorModifiers = KeyedModifiers<Indicator>;
impl<K: ModifierKey> KeyedModifiers<K> {
    pub fn new(
        preset: BigInt,
        configured: Vec<(K, BigInt)>,
        active: Vec<(K, BigInt)>,
        bounds: Bounds,
    ) -> Result<Self, Error> {
        bounds.number(&preset)?;
        bounds.pairs(&configured)?;
        bounds.pairs(&active)?;
        Ok(Self {
            preset,
            configured,
            active,
            bounds,
        })
    }
    // Consuming, internal conversion after the caller has validated this record
    // and evaluated its arithmetic in its original key domain. No key is coerced.
    pub(crate) fn into_indicators(self) -> IndicatorModifiers
    where
        K: Into<Indicator>,
    {
        IndicatorModifiers {
            preset: self.preset,
            configured: self
                .configured
                .into_iter()
                .map(|(k, v)| (k.into(), v))
                .collect(),
            active: self
                .active
                .into_iter()
                .map(|(k, v)| (k.into(), v))
                .collect(),
            bounds: self.bounds,
        }
    }
    pub fn preset(&self) -> &BigInt {
        &self.preset
    }
    pub fn configured(&self) -> &[(K, BigInt)] {
        &self.configured
    }
    pub fn active(&self) -> &[(K, BigInt)] {
        &self.active
    }
    fn apply_local_by(
        &mut self,
        text_len: usize,
        matches: impl Fn(&K) -> bool,
        owned: impl FnOnce() -> K,
        level: &BigInt,
    ) -> Result<(), Error> {
        self.bounds.number(level)?;
        let Some((_, weight)) = self.configured.iter().find(|(key, _)| matches(key)) else {
            return Ok(());
        };
        let correction = level * weight;
        self.apply_correction_by(text_len, matches, owned, &correction)
    }
    // Native keydelete/keystore affect the first match and retain list order.
    // Check all allowances before cloning a new key or mutating the active list.
    fn apply_correction_by(
        &mut self,
        text_len: usize,
        matches: impl Fn(&K) -> bool,
        owned: impl FnOnce() -> K,
        correction: &BigInt,
    ) -> Result<(), Error> {
        self.bounds.number(correction)?;
        if text_len > self.bounds.text_bytes {
            return Err(Error::Limit);
        }
        let index = self.active.iter().position(|(key, _)| matches(key));
        if correction.is_zero() {
            if let Some(i) = index {
                self.active.remove(i);
            }
            return Ok(());
        }
        let old_bytes: usize = self.active.iter().map(|(key, _)| key.text_len()).sum();
        let bytes = old_bytes
            .checked_add(if index.is_none() { text_len } else { 0 })
            .ok_or(Error::Limit)?;
        if bytes > self.bounds.text_bytes
            || (index.is_none() && self.active.len() == self.bounds.entries)
        {
            return Err(Error::Limit);
        }
        if let Some(i) = index {
            self.active[i].1 = correction.clone();
        } else {
            self.active.push((owned(), correction.clone()));
        }
        Ok(())
    }
    pub fn effective(&self) -> Result<EffectiveRate, Error> {
        let mut limit = self.preset.clone();
        for (_, correction) in &self.active {
            // BigInt multiplication comes BEFORE conversion/division. Each
            // correction uses the original preset and is rounded separately.
            let product = correction * &self.preset;
            let rounded = (finite(&product)? / 100.0).round();
            limit -= BigInt::from_f64(rounded).ok_or(Error::Native(NativeFault::Badarith))?;
        }
        self.bounds.number(&limit)?;
        let interval_ms = if limit.is_zero() {
            None
        } else {
            Some(1000.0 / finite(&limit)?)
        };
        Ok(EffectiveRate { limit, interval_ms })
    }
}
fn finite(value: &BigInt) -> Result<f64, Error> {
    value
        .to_f64()
        .filter(|v| v.is_finite())
        .ok_or(Error::Native(NativeFault::Badarith))
}
#[derive(Debug, PartialEq)]
pub struct EffectiveRate {
    limit: BigInt,
    interval_ms: Option<f64>,
}
impl EffectiveRate {
    pub fn limit(&self) -> &BigInt {
        &self.limit
    }
    /// None is native `undefined` on a PRESENT zero rate, not no regulator.
    pub fn interval_ms(&self) -> Option<f64> {
        self.interval_ms
    }
}
#[derive(Debug, PartialEq, Eq)]
pub enum Dispatch {
    Unrestricted,
    Count(BigInt),
}
/// Pure check_rr classification, not dispatch or queue mutation. An absent
/// regulator differs from a present zero rate. Native guard failure is retained.
pub fn dispatch(
    rate: Option<&EffectiveRate>,
    timestamp: &BigInt,
    latest_dispatch: &BigInt,
    bounds: Bounds,
) -> Result<Dispatch, Error> {
    let Some(rate) = rate else {
        return Ok(Dispatch::Unrestricted);
    };
    bounds.number(timestamp)?;
    bounds.number(latest_dispatch)?;
    let Some(interval) = rate.interval_ms else {
        return Ok(Dispatch::Count(BigInt::zero()));
    };
    if latest_dispatch.is_zero() {
        return Ok(Dispatch::Count(BigInt::from(u8::from(interval > 0.0))));
    }
    if timestamp <= latest_dispatch || interval <= 0.0 {
        return Err(Error::Native(NativeFault::FunctionClause));
    }
    let n = (finite(&(timestamp - latest_dispatch))? / (interval * 1000.0)).trunc();
    let count = BigInt::from_f64(n).ok_or(Error::Native(NativeFault::Badarith))?;
    bounds.number(&count)?;
    Ok(Dispatch::Count(count))
}

impl Modifiers {
    pub fn apply_local(&mut self, key: &[u8], level: &BigInt) -> Result<(), Error> {
        self.apply_local_by(key.len(), |k| k.as_slice() == key, || key.to_vec(), level)
    }
    pub fn apply_correction(&mut self, key: &[u8], correction: &BigInt) -> Result<(), Error> {
        self.apply_correction_by(
            key.len(),
            |k| k.as_slice() == key,
            || key.to_vec(),
            correction,
        )
    }
}
impl IndicatorModifiers {
    pub fn apply_binary(&mut self, key: &[u8], level: &BigInt) -> Result<(), Error> {
        self.apply_local_by(
            key.len(),
            |k| matches!(k, Indicator::Binary(value) if value.as_slice() == key),
            || Indicator::Binary(key.to_vec()),
            level,
        )
    }
    pub fn apply_indicator(&mut self, key: &Indicator, level: &BigInt) -> Result<(), Error> {
        self.apply_local_by(key.text_len(), |k| k == key, || key.clone(), level)
    }
    pub fn apply_indicator_correction(
        &mut self,
        key: &Indicator,
        correction: &BigInt,
    ) -> Result<(), Error> {
        self.apply_correction_by(key.text_len(), |k| k == key, || key.clone(), correction)
    }
}

#[cfg(test)]
mod tests;
