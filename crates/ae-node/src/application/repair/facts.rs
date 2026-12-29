use super::{Failure, Target, preflight};
use ae_chain::repository::{self as repo, hyperchain::inputs};
use ae_hyperchain::{block::Pin, parent_block::ParentBlock, parent_cache};
use ae_sync::{chain::hyperchain::configuration, parent_pins::Chain};
use ae_types::Unsigned;
use num_bigint::{BigInt, Sign};
use serde_json::Value;
use std::{collections::BTreeMap, path::Path, sync::Arc};

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub file_bytes: usize,
    pub inputs: inputs::Limits,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            file_bytes: 16 * 1024 * 1024,
            inputs: Default::default(),
        }
    }
}
// Version 1 is an array-only JSON envelope so duplicate object keys cannot
// silently alter bindings. All integers and binary fields are explicit strings.
// [1, child_identity_hex, kh_or_mh, parent_binding, entropy_rows, pin_rows]
// parent_binding = [chain, network_hex, start, epoch_length, finality, cache_size, retry_ms]
// Heights bind consensus inputs. When the selected cache starts at another
// height or uses different finality, append both cache_start and cache_finality.
// entropy_rows = [[height, null | [hash_hex,height,previous_hex_or_null,time]], ...]
// pin_rows = [[tx_hash_hex, null | [epoch,child_height,child_hash_hex,parent_height]], ...]
pub(super) struct Facts {
    cache: parent_cache::Config,
    start: Unsigned,
    length: Unsigned,
    entropy: BTreeMap<BigInt, Option<ParentBlock>>,
    pins: Arc<inputs::Pins>,
    limits: inputs::Limits,
}
fn fields(value: &Value, count: usize) -> Result<&[Value], Failure> {
    value
        .as_array()
        .filter(|v| v.len() == count)
        .map(Vec::as_slice)
        .ok_or_else(|| preflight("parent facts array shape"))
}
fn text(value: &Value) -> Result<&str, Failure> {
    value
        .as_str()
        .ok_or_else(|| preflight("parent facts string"))
}
fn bytes(value: &Value, maximum: usize) -> Result<Vec<u8>, Failure> {
    let value = text(value)?;
    if value.len() % 2 != 0 || value.len() / 2 > maximum {
        return Err(preflight("parent facts binary limit"));
    }
    hex::decode(value).map_err(|_| preflight("parent facts hexadecimal"))
}
fn number(value: &Value, limits: inputs::Limits) -> Result<BigInt, Failure> {
    let text = text(value)?;
    // Decimal digits cannot allocate beyond the configured binary bound by
    // more than a small constant factor before the exact check below.
    if text.is_empty()
        || text.len()
            > limits
                .maximum_integer_bytes
                .saturating_mul(3)
                .saturating_add(2)
    {
        return Err(preflight("parent facts integer limit"));
    }
    let n = BigInt::parse_bytes(text.as_bytes(), 10)
        .ok_or_else(|| preflight("parent facts decimal integer"))?;
    if n.to_string() != text
        || n.to_bytes_be().1.len().saturating_add(1) > limits.maximum_integer_bytes
    {
        return Err(preflight("parent facts integer encoding"));
    }
    Ok(n)
}
fn unsigned(value: &Value, limits: inputs::Limits) -> Result<Unsigned, Failure> {
    let n = number(value, limits)?;
    let (sign, bytes) = n.to_bytes_be();
    if sign == Sign::Minus {
        return Err(preflight("negative parent facts unsigned integer"));
    }
    Unsigned::from_field_bytes(&bytes).map_err(preflight)
}
impl Facts {
    pub(super) fn load(
        path: &Path,
        identity: &repo::Identity,
        target: Target,
        parent: &configuration::Configuration,
        limits: Limits,
    ) -> Result<Self, Failure> {
        let data = crate::configuration::presets::Source::File {
            path: path.to_owned(),
            custom_prefunded: false,
        }
        .read(limits.file_bytes)
        .map_err(preflight)?;
        let value: Value =
            serde_json::from_slice(&data).map_err(|_| preflight("parent facts JSON"))?;
        Self::parse(&value, identity, target, parent, limits.inputs)
    }
    fn parse(
        value: &Value,
        identity: &repo::Identity,
        target: Target,
        parent: &configuration::Configuration,
        limits: inputs::Limits,
    ) -> Result<Self, Failure> {
        let row = fields(value, 6)?;
        if row[0].as_u64() != Some(1)
            || !identity
                .matches_hyperchain_repair_identity(&bytes(&row[1], identity.encode().len())?)
            || Target::parse(text(&row[2])?)? != target
        {
            return Err(preflight("parent facts child binding"));
        }
        let split = parent.parent_start() != &parent.cache.child_start_height
            || parent.parent_finality() != &parent.cache.finality;
        let binding = fields(&row[3], if split { 9 } else { 7 })?;
        let chain = match parent.chain {
            Chain::Aeternity => "AE2AE",
            Chain::Bitcoin => "AE2BTC",
            Chain::Dogecoin => "AE2DOGE",
        };
        let length = parent
            .parent_epoch_length
            .clone()
            .ok_or_else(|| preflight("parent epoch length required"))?;
        if text(&binding[0])? != chain
            || bytes(&binding[1], parent.network.len())? != parent.network
            || &unsigned(&binding[2], limits)? != parent.parent_start()
            || unsigned(&binding[3], limits)? != length
            || &unsigned(&binding[4], limits)? != parent.parent_finality()
            || unsigned(&binding[5], limits)? != parent.cache.max_size
            || unsigned(&binding[6], limits)? != parent.cache.retry_interval
            || (split
                && (unsigned(&binding[7], limits)? != parent.cache.child_start_height
                    || unsigned(&binding[8], limits)? != parent.cache.finality))
        {
            return Err(preflight("parent facts configuration binding"));
        }
        let rows = row[4]
            .as_array()
            .filter(|r| r.len() <= limits.maximum_entropy_entries)
            .ok_or_else(|| preflight("parent entropy entry limit"))?;
        let mut entropy = BTreeMap::new();
        let mut retained_bytes = 0usize;
        for row in rows {
            let row = fields(row, 2)?;
            let height = number(&row[0], limits)?;
            let block = if row[1].is_null() {
                None
            } else {
                let b = fields(&row[1], 4)?;
                let block = ParentBlock {
                    hash: bytes(&b[0], limits.maximum_entropy_bytes)?,
                    height: unsigned(&b[1], limits)?,
                    previous_hash: if b[2].is_null() {
                        None
                    } else {
                        Some(bytes(&b[2], limits.maximum_entropy_bytes)?)
                    },
                    time: unsigned(&b[3], limits)?,
                };
                if BigInt::from_bytes_be(Sign::Plus, block.height.as_bytes()) != height {
                    return Err(preflight("parent entropy height mismatch"));
                }
                Some(block)
            };
            let mut size = height.to_bytes_be().1.len().saturating_add(2);
            if let Some(b) = &block {
                for n in [
                    b.hash.len(),
                    b.height.as_bytes().len(),
                    b.previous_hash.as_ref().map_or(0, Vec::len),
                    b.time.as_bytes().len(),
                ] {
                    size = size
                        .checked_add(n)
                        .ok_or_else(|| preflight("parent entropy byte limit"))?;
                }
            }
            retained_bytes = retained_bytes
                .checked_add(size)
                .filter(|n| *n <= limits.maximum_entropy_bytes)
                .ok_or_else(|| preflight("parent entropy byte limit"))?;
            if entropy.insert(height, block).is_some() {
                return Err(preflight("duplicate parent entropy height"));
            }
        }
        let rows = row[5]
            .as_array()
            .filter(|r| r.len() <= limits.maximum_pin_entries)
            .ok_or_else(|| preflight("parent pin entry limit"))?;
        let mut pins = inputs::Pins::default();
        let mut hashes = std::collections::BTreeSet::new();
        for row in rows {
            let row = fields(row, 2)?;
            let hash = bytes(&row[0], limits.maximum_pin_bytes)?;
            if !hashes.insert(hash.clone()) {
                return Err(preflight("duplicate parent pin hash"));
            }
            let pin = if row[1].is_null() {
                None
            } else {
                let p = fields(&row[1], 4)?;
                Some(Pin {
                    epoch: number(&p[0], limits)?,
                    child_height: number(&p[1], limits)?,
                    child_hash: bytes(&p[2], limits.maximum_pin_bytes)?,
                    parent_height: number(&p[3], limits)?,
                })
            };
            pins.insert(hash, pin, limits).map_err(preflight)?;
        }
        Ok(Self {
            cache: parent.cache.clone(),
            start: parent.parent_start().clone(),
            length,
            entropy,
            pins: Arc::new(pins),
            limits,
        })
    }
    pub(super) fn capture<S: repo::Read>(
        &self,
        view: &repo::View<S>,
    ) -> Result<inputs::Captured<S>, Failure> {
        let tip = view
            .status()
            .tip
            .ok_or_else(|| preflight(repo::Error::Uninitialized))?;
        let child = parent_cache::ChildTop {
            hash: tip,
            height: view
                .require_header(tip)
                .map_err(preflight)?
                .common()
                .height
                .into(),
        };
        let cache = Arc::new(parent_cache::Cache::new(self.cache.clone(), child));
        let mut host = inputs::Captured::new(
            view.clone(),
            cache,
            self.pins.clone(),
            self.start.clone(),
            self.length.clone(),
            Default::default(),
            self.limits,
        )
        .map_err(preflight)?;
        host.require_entropy();
        for (height, block) in &self.entropy {
            host.capture_entropy(height.clone(), block.clone())
                .map_err(preflight)?;
        }
        Ok(host)
    }
}
