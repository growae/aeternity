use super::*;
use ae_mempool::pool::Config;
use ae_storage::pool::{ConfigurationError, ConfigurationSource};
use serde_json::{Value, json};

pub(super) fn project(
    configuration: &Configuration,
    context: &resolution::Context,
) -> Result<Arc<Config>, Error> {
    let resolved = configuration
        .resolve(context)
        .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
    runtime::pool_policy(&resolved)
        .map(Arc::new)
        .map_err(|e| Error::Publication(PublishError::Policy(e)))
}

pub(super) fn file_changes(before: &Config, after: &Config, current: &Config) -> Config {
    let mut value = current.clone();
    macro_rules! changed {
        ($($field:ident),+ $(,)?) => { $(if before.$field != after.$field { value.$field = after.$field.clone(); })+ };
    }
    changed!(
        nonce_baseline,
        nonce_offset,
        maximum_auth_gas,
        minimum_miner_gas_price
    );
    if before.tx_ttl != after.tx_ttl {
        value.tx_ttl = after.tx_ttl.clone();
    }
    if before.future_nonce_ttl != after.future_nonce_ttl {
        value.future_nonce_ttl = after.future_nonce_ttl.clone();
    }
    if before.invalid_tx_ttl != after.invalid_tx_ttl {
        value.invalid_tx_ttl = after.invalid_tx_ttl.clone();
    }
    if before.allow_reentry != after.allow_reentry {
        value.allow_reentry = after.allow_reentry;
    }
    value
}

fn signed(value: &num_bigint::BigInt) -> Value {
    Value::Number(value.to_string().parse().expect("canonical integer"))
}

fn integer(value: &ae_types::Unsigned) -> Value {
    let decimal = num_bigint::BigUint::from_bytes_be(value.as_bytes()).to_str_radix(10);
    Value::Number(decimal.parse().expect("canonical nonnegative integer"))
}

pub(super) fn reflect(
    configuration: Configuration,
    context: &resolution::Context,
    value: &Config,
) -> Result<Configuration, Error> {
    let before = project(&configuration, context)?;
    let mut mempool = serde_json::Map::new();
    let mut mining = serde_json::Map::new();
    macro_rules! copy {
        ($map:ident, $name:literal, $field:ident, $convert:expr) => {
            if before.$field != value.$field {
                $map.insert($name.into(), ($convert)(&value.$field));
            }
        };
    }
    copy!(mempool, "nonce_baseline", nonce_baseline, integer);
    copy!(mempool, "nonce_offset", nonce_offset, integer);
    copy!(mempool, "tx_ttl", tx_ttl, signed);
    copy!(mempool, "future_nonce_tx_ttl", future_nonce_ttl, signed);
    copy!(mempool, "invalid_tx_ttl", invalid_tx_ttl, signed);
    copy!(
        mempool,
        "allow_reentry_of_txs",
        allow_reentry,
        |v: &bool| json!(v)
    );
    copy!(
        mining,
        "min_miner_gas_price",
        minimum_miner_gas_price,
        integer
    );
    copy!(mining, "max_auth_fun_gas", maximum_auth_gas, integer);
    let mut patch = serde_json::Map::new();
    if !mempool.is_empty() {
        patch.insert("mempool".into(), mempool.into());
    }
    if !mining.is_empty() {
        patch.insert("mining".into(), mining.into());
    }
    if patch.is_empty() {
        return Ok(configuration);
    }
    let patch = Configuration::from_value(patch.into()).map_err(Error::Configuration)?;
    configuration
        .update(patch, false)
        .map(Update::into_configuration)
        .map_err(Error::Configuration)
}

fn failure(error: Error) -> ConfigurationError {
    match error {
        Error::Closed => ConfigurationError::Closed,
        Error::Busy => ConfigurationError::Busy,
        Error::Conflict => ConfigurationError::Conflict,
        _ => ConfigurationError::Invalid,
    }
}

impl ConfigurationSource for Client {
    fn failure_settings(
        &self,
    ) -> Result<Option<Arc<ae_mempool::pool::FailureSettings>>, ConfigurationError> {
        let shared = self.0.upgrade().ok_or(ConfigurationError::Closed)?;
        let _state = shared.lock().map_err(failure)?;
        Ok(Some(shared.failures.clone()))
    }
    fn read(&self) -> Result<Arc<Config>, ConfigurationError> {
        let shared = self.0.upgrade().ok_or(ConfigurationError::Closed)?;
        let state = shared.lock().map_err(failure)?;
        Ok(state.pool.clone())
    }
    fn set_miner_gas_price(&self, price: ae_types::Unsigned) -> Result<u64, ConfigurationError> {
        if price.as_bytes().len() > ae_storage::pool::MAX_MINER_GAS_PRICE_BYTES
            || price < 1_000_000.into()
        {
            return Err(ConfigurationError::Invalid);
        }
        let patch =
            Configuration::from_value(json!({"mining":{"min_miner_gas_price":integer(&price)}}))
                .map_err(|_| ConfigurationError::Invalid)?;
        self.update(patch, true, None, || true)
            .map(|accepted| accepted.revision)
            .map_err(failure)
    }
}
