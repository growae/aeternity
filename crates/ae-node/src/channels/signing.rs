// Current-header signature-presence lookup for disconnected channel clients.
use super::watch;
use crate::runtime;
use ae_channels::signing;
use ae_execution::channels::state::Signed;
use ae_types::{AccountPublicKey, work::Control};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

#[derive(Debug)]
pub enum Error {
    Timeout,
    Genesis,
    Protocol,
    Node(watch::Error),
    Signature(signing::Error),
}
struct Cancel(Control);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
impl runtime::Handle {
    pub async fn channel_signature_present(
        &self,
        genesis: [u8; 32],
        account: AccountPublicKey,
        signed: Arc<Signed>,
        deadline: Instant,
    ) -> Result<bool, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        signing::transaction_weight(&signed).map_err(Error::Signature)?;
        let parent = self.clone().without_http();
        let bound = parent.information.channel_watches.clone();
        let execution = parent.information.channel_authentication.clone();
        if genesis != bound.identity.genesis.0 {
            return Err(Error::Genesis);
        }
        let importer = parent
            .importer()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let expected = Arc::downgrade(&importer);
        watch::live(&parent, &expected).map_err(Error::Node)?;
        let database = bound
            .database
            .upgrade()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let work = timeout_at(deadline, importer.service_work_wait(8 << 20))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let cancel = Cancel(Control::new(move || Instant::now() >= deadline));
        let control = cancel.0.clone();
        let pending = work
            .submit(move || {
                control.check().map_err(|_| Error::Timeout)?;
                let view = database
                    .view()
                    .map_err(|e| Error::Node(watch::Error::Storage(e)))?;
                let header = view
                    .require_header(
                        view.status()
                            .tip
                            .ok_or(Error::Node(watch::Error::Unavailable))?,
                    )
                    .map_err(|e| Error::Node(watch::Error::Repository(e)))?;
                let protocol = ae_protocol::Protocol::try_from(header.common().version)
                    .map_err(|_| Error::Protocol)?;
                execution
                    .execution
                    .with_config(|config| {
                        signing::has_my_signature(
                            account,
                            &signed,
                            config.network,
                            protocol,
                            Some(&control),
                        )
                    })
                    .map_err(Error::Signature)
            })
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let result = timeout_at(deadline, pending.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        watch::live(&parent, &expected).map_err(Error::Node)?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        result
    }
}
