use super::*;
use ae_chain::{
    channel::{pin, preparation},
    repository::point,
};
use ae_execution::channels::state::Signed;
use ae_mempool::pool::Location;
use ae_protocol::Protocol;
use ae_types::Hash256;

pub(in crate::channels) struct Check {
    pub channel: [u8; 32],
    pub signed: Arc<Signed>,
    pub state: Arc<State>,
    pub block: Hash256,
    pub bounds: pin::Bounds,
}
enum Query {
    Protocol,
    Check(Check),
    Location(Hash256),
}
enum Answer {
    Protocol(Protocol),
    Checked,
    Location(Location),
}
impl runtime::Handle {
    async fn mutual_query(
        &self,
        genesis: [u8; 32],
        query: Query,
        deadline: Instant,
    ) -> Result<Answer, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if let Query::Check(check) = &query {
            signing::transaction_weight(&check.signed).map_err(|_| Error::Capacity)?;
            if [&check.bounds.not_newer_than, &check.bounds.not_older_than]
                .iter()
                .any(|n| n.as_bytes().len() > 4096)
            {
                return Err(Error::Capacity);
            }
        }
        let parent = self.clone().without_http();
        let bound = parent.information.channel_watches.clone();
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
        let work = timeout_at(deadline, importer.service_work_wait(32 << 20))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let job = work
            .submit(move || {
                if deadline <= Instant::now() {
                    return Err(Error::Timeout);
                }
                let raw = database.view().map_err(Error::Storage)?;
                if raw.identity() != &bound.identity {
                    return Err(Error::Node(watch::Error::Unavailable));
                }
                let limits = inputs::Limits::default().reads;
                let view = point::view(&raw, limits)
                    .map_err(|e| Error::Node(watch::Error::Repository(e)))?;
                if let Query::Location(hash) = query {
                    let location = ae_storage::pool::Stored::load(view)
                        .map_err(Error::Storage)?
                        .client_location(hash)
                        .map_err(Error::Storage)?;
                    return Ok(Answer::Location(location));
                }
                let reader = preparation::Reader::new(&view, limits).map_err(Error::Read)?;
                let current = reader.current().map_err(Error::Read)?;
                match query {
                    Query::Protocol => {
                        // aesc_fsm:was_fork_activated/1 delays a closing shutdown
                        // by four generations. Use the canonical key in this same
                        // snapshot, even if the tip is a microblock. Genesis is 0.
                        const FORK_MINIMUM_DEPTH: u64 = 4;
                        let height = current.height.saturating_sub(FORK_MINIMUM_DEPTH);
                        let hash = view
                            .canonical_key(height)
                            .map_err(Error::Storage)?
                            .ok_or(Error::Read(preparation::Error::MissingHeight(height)))?;
                        let header = view.require_header(hash).map_err(Error::Storage)?;
                        if !matches!(header, ae_codec::headers::Header::Key(_))
                            || header.common().height != height
                        {
                            return Err(Error::Storage(ae_chain::repository::Error::Corrupt(
                                "canonical key",
                            )));
                        }
                        let protocol = Protocol::try_from(header.common().version)
                            .map_err(|_| Error::Read(preparation::Error::Protocol))?;
                        Ok(Answer::Protocol(protocol))
                    }
                    Query::Check(check) => {
                        pin::check(&view, current.height, &check.block.0, &check.bounds)
                            .map_err(Error::Pin)?;
                        core::expected(&check.signed, check.channel).map_err(Error::Validation)?;
                        // Close-mutual's original state check has no update round/hash
                        // validation, but still loads the selected chain state.
                        reader
                            .at(if check.block == Hash256::ZERO {
                                current.hash
                            } else {
                                check.block
                            })
                            .map_err(Error::Read)?;
                        check.state.latest_signed().map_err(|_| {
                            Error::Validation(ae_channels::updates::Error::MissingState)
                        })?;
                        Ok(Answer::Checked)
                    }
                    Query::Location(_) => unreachable!(),
                }
            })
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let answer = timeout_at(deadline, job.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        watch::live(&parent, &expected).map_err(Error::Node)?;
        answer
    }
    pub(in crate::channels) async fn mutual_protocol(
        &self,
        genesis: [u8; 32],
        deadline: Instant,
    ) -> Result<Protocol, Error> {
        let Answer::Protocol(p) = self
            .mutual_query(genesis, Query::Protocol, deadline)
            .await?
        else {
            unreachable!()
        };
        Ok(p)
    }
    pub(in crate::channels) async fn check_channel_mutual_close(
        &self,
        genesis: [u8; 32],
        check: Check,
        deadline: Instant,
    ) -> Result<(), Error> {
        let Answer::Checked = self
            .mutual_query(genesis, Query::Check(check), deadline)
            .await?
        else {
            unreachable!()
        };
        Ok(())
    }
    pub(in crate::channels) async fn mutual_transaction_location(
        &self,
        genesis: [u8; 32],
        hash: Hash256,
        deadline: Instant,
    ) -> Result<Location, Error> {
        let Answer::Location(location) = self
            .mutual_query(genesis, Query::Location(hash), deadline)
            .await?
        else {
            unreachable!()
        };
        Ok(location)
    }
}
