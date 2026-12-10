use crate::configuration::{
    Configuration, dry_run, http,
    resolution::{Context, Error, Snapshot},
};
use ae_execution::dry_run::Profile;
use ae_types::Unsigned;
use std::sync::Arc;

// Construct once for a runtime generation. User configuration expansion occurs
// once; application settings are resolved lazily from this immutable context.
pub struct Settings {
    snapshot: Snapshot,
    word_bytes: usize,
}
impl Settings {
    pub fn capture(
        configuration: &Configuration,
        context: Arc<Context>,
        word_bytes: usize,
    ) -> Result<Self, Error> {
        Self::from_snapshot(configuration.capture(context)?, word_bytes)
    }
    pub fn from_snapshot(snapshot: Snapshot, word_bytes: usize) -> Result<Self, Error> {
        if !matches!(word_bytes, 4 | 8) {
            return Err(Error::Field("dry_run_heap_budget"));
        }
        Ok(Self {
            snapshot,
            word_bytes,
        })
    }
    pub fn gas_limit(&self) -> Result<serde_json::Value, Error> {
        http::external_dry_run_gas_limit(&self.snapshot.resolved())
    }
    pub(crate) fn selected_gas_limit(&self) -> Result<http::input::Selected, Error> {
        http::input::Input::select(&self.snapshot.resolved(), http::input::Field::GasLimit)
            .selected()
    }
    pub fn internal_debug_endpoints(&self) -> Result<bool, Error> {
        http::internal_debug_endpoints(&self.snapshot.resolved())
    }
    pub(crate) fn peer_analytics_enabled(&self) -> Result<bool, Error> {
        use crate::configuration::resolution::Strategy;
        self.snapshot
            .resolved()
            .find(
                &["sync", "peer_analytics"],
                &[
                    Strategy::User,
                    Strategy::SchemaDefault,
                    Strategy::Value(&serde_json::Value::Bool(false)),
                ],
            )?
            .and_then(|value| value.as_bool())
            .ok_or(Error::Field("peer_analytics"))
    }
    pub fn http_startup(&self) -> Result<http::startup::Startup, Error> {
        http::startup::Startup::resolve(&self.snapshot.resolved())
    }
    pub fn channel_startup(&self) -> Result<http::startup::channel::Startup, Error> {
        http::startup::channel::Startup::resolve(&self.snapshot.resolved())
    }
    pub(crate) fn channel_services(
        &self,
        diagnostics: Option<std::sync::Arc<dyn ae_channels::diagnostics::Output>>,
    ) -> Result<crate::channels::application::Owner, crate::channels::application::Error> {
        crate::channels::application::Owner::prepare(&self.snapshot.resolved(), diagnostics)
    }
    pub(crate) fn development_emitter(
        &self,
    ) -> Result<Option<crate::configuration::dev_mode::Settings>, Error> {
        crate::configuration::dev_mode::Settings::resolve(&self.snapshot.resolved())
    }
    pub(crate) fn monitoring(
        &self,
    ) -> Result<Option<crate::configuration::monitor::Settings>, Error> {
        crate::configuration::monitor::Settings::resolve(&self.snapshot.resolved())
    }
    pub fn timeout(&self, profile: Profile) -> Result<ae_sync::dry_run::Timeout, Error> {
        dry_run::timeout(&self.snapshot.resolved(), profile, None)?.runtime()
    }
    pub fn heap(&self) -> Result<Option<usize>, Error> {
        dry_run::selected_heap_bytes(&self.snapshot.resolved(), self.word_bytes)
    }
    pub fn metering(&self) -> Result<bool, Error> {
        http::input::Input::select(&self.snapshot.resolved(), http::input::Field::Metering)
            .boolean("store_read_gas_metering")
    }
    pub fn reporting_floor(&self) -> Result<Option<Unsigned>, Error> {
        http::reporting_floor(&self.snapshot.resolved())
    }
}
