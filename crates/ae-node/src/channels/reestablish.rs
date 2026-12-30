// aesc_fsm reestablishment validation on one bounded current-chain snapshot.
use super::{authentication, execution, watch};
use crate::runtime;
use ae_chain::{
    channel::{self, authentication as auth},
    repository::{self as repo, Read, View, point},
};
use ae_channels::{
    funding::exchange::Decode,
    opening::{Depth, Preference},
    reestablish as core,
};
use ae_execution::channels::state::{Signed, State};
use ae_types::{Hash256, work::Control};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};
#[derive(Debug)]
pub enum Error {
    Configuration,
    Capacity,
    Timeout,
    Genesis,
    Native(&'static str),
    MissingChannel,
    StateException(&'static str),
    NativeException,
    Decode(ae_tx::Error),
    Node(watch::Error),
    Storage(repo::Error),
    Channel(channel::Error),
    Authentication(auth::Error),
    State(ae_execution::channels::state::Error),
}
#[derive(Clone)]
pub enum Mode {
    Incoming,
    Acknowledgement {
        expected_channel: [u8; 32],
        minimum_depth: Preference,
    },
}
#[derive(Clone)]
pub struct Input {
    pub mode: Mode,
    pub chain: [u8; 32],
    pub channel: [u8; 32],
    pub transaction: Arc<[u8]>,
    pub state: Arc<State>,
}
pub struct Validated {
    pub top: Hash256,
    pub revision: u64,
    pub channel: channel::Channel,
    pub minimum_depth: Option<Depth>,
}
struct Snapshot<'a, S> {
    view: &'a View<S>,
    identity: &'a repo::Identity,
    execution: &'a authentication::Bound,
    limits: execution::Limits,
    control: &'a Control,
}
impl<S: Read> core::Context for Snapshot<'_, S> {
    type Error = Error;
    type Channel = channel::Channel;
    fn genesis(&mut self) -> Result<[u8; 32], Error> {
        Ok(self.identity.genesis.0)
    }
    fn channel(&mut self, id: [u8; 32]) -> Result<Option<Self::Channel>, Error> {
        self.control.check().map_err(|_| Error::Timeout)?;
        let reader = channel::Reader::new(
            self.view,
            channel::Limits {
                reads: self.limits.environment.reads,
                ..Default::default()
            },
        )
        .map_err(Error::Channel)?;
        match reader.query(id) {
            Ok(channel) => Ok(Some(channel)),
            Err(channel::Error::NotPresent) => Ok(None),
            Err(e) => Err(Error::Channel(e)),
        }
    }
    fn authenticate(
        &mut self,
        id: [u8; 32],
        channel: &Self::Channel,
        signed: &Signed,
    ) -> Result<bool, Error> {
        let verifier = auth::Verifier {
            identity: self.identity,
            execution: &self.execution.execution,
            block_gas_limit: &self.execution.gas_limit,
            limits: self.limits.environment,
            control: Some(self.control),
        };
        match verifier.verify_client(
            self.view,
            signed,
            id,
            auth::ClientSigners::Both(channel.peers()),
            false,
        ) {
            Ok(_) => Ok(true),
            Err(auth::Error::Rejected(_)) => Ok(false),
            Err(auth::Error::NativeException) => Err(Error::NativeException),
            Err(e) => Err(Error::Authentication(e)),
        }
    }
    fn location(&mut self, hash: Hash256) -> Result<core::Location, Error> {
        use ae_mempool::pool::Location;
        let view = point::view(self.view, self.limits.environment.reads)
            .map_err(|e| Error::Node(watch::Error::Repository(e)))?;
        let location = ae_storage::pool::Stored::load(view)
            .map_err(Error::Storage)?
            .location(hash)
            .map_err(Error::Storage)?;
        Ok(match location {
            Location::Block(block) => {
                if !self
                    .view
                    .is_canonical(block)
                    .map_err(|e| Error::Node(watch::Error::Repository(e)))?
                {
                    return Err(Error::Node(watch::Error::Repository(repo::Error::Corrupt(
                        "reestablish transaction location",
                    ))));
                }
                core::Location::Confirmed
            }
            Location::Pool => core::Location::Pool,
            Location::Unknown | Location::Deleted => core::Location::Missing,
        })
    }
}
fn failure(error: core::Error<Error>) -> Error {
    match error {
        core::Error::Native(s) => Error::Native(s),
        core::Error::Decode(e) => Error::Decode(e),
        core::Error::MissingChannel => Error::MissingChannel,
        core::Error::StateException(reason) => Error::StateException(reason),
        core::Error::NativeException => Error::NativeException,
        core::Error::Backend(e) => e,
    }
}
struct Cancel(Control);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
impl runtime::Handle {
    // This validates a peer message. Cache ownership, historical replay,
    // reporting and transport reattachment remain responsibilities of its owner.
    pub async fn check_channel_reestablish(
        &self,
        genesis: [u8; 32],
        input: Input,
        limits: execution::Limits,
        deadline: Instant,
    ) -> Result<Validated, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        let weight = execution::weight(limits).map_err(|_| Error::Configuration)?;
        if input.transaction.len() > limits.transaction.rlp.max_input_bytes
            || matches!(&input.mode,Mode::Acknowledgement{minimum_depth,..} if minimum_depth.value.as_ref().is_some_and(|n|n.as_bytes().len()>4096))
        {
            return Err(Error::Capacity);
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
        let execution = parent.information.channel_authentication.clone();
        let work = timeout_at(deadline, importer.service_work_wait(weight))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let cancel = Cancel(Control::new(move || Instant::now() >= deadline));
        let control = cancel.0.clone();
        let job = work
            .submit(move || {
                control.check().map_err(|_| Error::Timeout)?;
                input.state.serialize(limits.state).map_err(Error::State)?;
                let raw = database.view().map_err(Error::Storage)?;
                if raw.identity() != &bound.identity {
                    return Err(Error::Node(watch::Error::Unavailable));
                }
                let view = point::view(&raw, limits.environment.reads)
                    .map_err(|e| Error::Node(watch::Error::Repository(e)))?;
                let top = view
                    .status()
                    .tip
                    .ok_or(Error::Node(watch::Error::Unavailable))?;
                let revision = view.status().revision;
                let mut snapshot = Snapshot {
                    view: &view,
                    identity: &bound.identity,
                    execution: &execution,
                    limits,
                    control: &control,
                };
                let message = core::Message {
                    chain: &input.chain,
                    channel: &input.channel,
                    transaction: &input.transaction,
                };
                let decode = Decode {
                    transaction: limits.transaction,
                    state: ae_state::transport::Config {
                        limits: limits.state,
                        ..Default::default()
                    },
                    updates: 0,
                };
                let checked = match input.mode {
                    Mode::Incoming => core::incoming(&mut snapshot, message, &input.state, decode),
                    Mode::Acknowledgement {
                        expected_channel,
                        minimum_depth,
                    } => core::acknowledgement(
                        &mut snapshot,
                        message,
                        expected_channel,
                        &input.state,
                        &minimum_depth,
                        decode,
                    ),
                }
                .map_err(failure)?;
                control.check().map_err(|_| Error::Timeout)?;
                Ok(Validated {
                    top,
                    revision,
                    channel: checked.channel,
                    minimum_depth: checked.minimum_depth,
                })
            })
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let result = timeout_at(deadline, job.wait())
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
