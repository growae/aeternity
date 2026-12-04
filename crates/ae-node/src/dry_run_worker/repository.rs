// State selection runs in the disposable child. The parent exposes only
// bounded point reads from the already captured immutable repository.
use super::{ReadError, codec, metadata};
use ae_chain::repository as repo;
use ae_sync::dry_run::process::wire;
use ae_trie::NodeReader;
use ae_types::Hash256;
use codec::{Decoder, Encoder, Error, Wire};
use std::{
    io,
    sync::{Arc, Mutex},
};

trait Read: Send + Sync {
    fn get(&self, key: &[u8], maximum: usize) -> Result<Option<Vec<u8>>, repo::Error>;
}
impl<S: repo::Read + Send + Sync> Read for S {
    fn get(&self, key: &[u8], maximum: usize) -> Result<Option<Vec<u8>>, repo::Error> {
        self.get_bounded(key, maximum)
    }
}

#[derive(Clone)]
pub struct Selection {
    pub(super) descriptor: Arc<Descriptor>,
    source: Arc<dyn Read>,
}
impl Selection {
    pub fn capture<S: repo::Read + Send + Sync + 'static>(
        snapshot: &repo::execution::Snapshot<S>,
        network: Arc<ae_protocol::NetworkProfile>,
        hash: Hash256,
    ) -> Self {
        Self {
            descriptor: Arc::new(Descriptor {
                hash,
                in_micro: false,
                identity: snapshot.repository().identity().encode(),
                network,
                read: snapshot.repository().config().clone(),
                execution: snapshot.config().clone(),
                node_decode: snapshot.repository().source().decode_limits(),
            }),
            source: Arc::new(snapshot.repository().source().clone()),
        }
    }
    pub fn capture_in_micro<S: repo::Read + Send + Sync + 'static>(
        snapshot: &repo::execution::Snapshot<S>,
        network: Arc<ae_protocol::NetworkProfile>,
        hash: Hash256,
    ) -> Self {
        let mut selection = Self::capture(snapshot, network, hash);
        Arc::make_mut(&mut selection.descriptor).in_micro = true;
        selection
    }
    pub fn hash(&self) -> Hash256 {
        self.descriptor.hash
    }
    pub(super) fn read(&self, key: &[u8], maximum: usize) -> Result<Vec<u8>, ReadError> {
        if !allowed(key) {
            return Err(ReadError::Query);
        }
        match self
            .source
            .get(key, maximum)
            .map_err(ReadError::Repository)?
        {
            None => Ok(vec![0]),
            Some(mut bytes) => {
                // Backends must enforce the bound before copying. Also check
                // their response before adding the protocol presence byte.
                if bytes.len() > maximum {
                    return Err(ReadError::Capacity);
                }
                bytes
                    .try_reserve_exact(1)
                    .map_err(|_| ReadError::Capacity)?;
                bytes.insert(0, 1);
                Ok(bytes)
            }
        }
    }
}
fn allowed(key: &[u8]) -> bool {
    matches!(key, repo::IDENTITY | repo::STATUS | repo::GC_STATE)
        || matches!(key, [repo::NODES | repo::BLOCKS | repo::RECORDS | repo::TRANSACTIONS, rest @ ..] if rest.len() == 32)
        || matches!(key, [repo::KEYS, rest @ ..] if rest.len() == 8)
}

#[derive(Clone)]
pub(super) struct Descriptor {
    hash: Hash256,
    in_micro: bool,
    identity: Vec<u8>,
    network: Arc<ae_protocol::NetworkProfile>,
    read: repo::ReadConfig,
    execution: repo::execution::Config,
    node_decode: ae_codec::rlp::DecodeLimits,
}
codec::structure!(Descriptor {
    hash,
    in_micro,
    identity,
    network,
    read,
    execution,
    node_decode
});
codec::structure!(repo::ReadConfig {
    mode,
    max_block_bytes,
    max_transactions,
    body,
    transaction,
    state_limits,
    existing_name_status_atoms,
    max_transaction_record_bytes,
    hyperchain_metadata
});
codec::structure!(repo::execution::Config {
    overlays,
    maximum_history_headers,
    configured_block_gas_limit,
    aevm
});
codec::enumeration!(ae_codec::headers::HeaderMode{ProofOfWork=0,Hyperchain=1});

struct Reader<R, W> {
    session: Arc<Mutex<wire::Session<R, W>>>,
    limits: ae_codec::rlp::DecodeLimits,
}
impl<R, W> Clone for Reader<R, W> {
    fn clone(&self) -> Self {
        Self {
            session: self.session.clone(),
            limits: self.limits,
        }
    }
}
impl<R: io::Read, W: io::Write> repo::Read for Reader<R, W> {
    fn source_id(&self) -> u64 {
        0
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        self.get_bounded(key, wire::MAX_FRAME - 1)
    }
    fn get_bounded(&self, key: &[u8], maximum: usize) -> Result<Option<Vec<u8>>, repo::Error> {
        if !allowed(key) {
            return Err(repo::Error::Corrupt("dry-run repository query"));
        }
        let mut query = Vec::with_capacity(9 + key.len());
        query.push(132);
        query.extend_from_slice(&(maximum as u64).to_be_bytes());
        query.extend_from_slice(key);
        let mut bytes = self
            .session
            .lock()
            .map_err(|_| repo::Error::Backend("dry-run repository poisoned".into()))?
            .read(&query)
            .map_err(|_| repo::Error::Backend("dry-run repository transport".into()))?;
        match bytes.first() {
            Some(0) if bytes.len() == 1 => Ok(None),
            Some(1) if bytes.len() - 1 <= maximum => {
                bytes.remove(0);
                Ok(Some(bytes))
            }
            _ => Err(repo::Error::Corrupt("dry-run repository response")),
        }
    }
    fn prefix(&self, _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        Err(repo::Error::Corrupt("dry-run repository scan"))
    }
    fn range(&self, _: &[u8], _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        Err(repo::Error::Corrupt("dry-run repository scan"))
    }
    fn visit_range(
        &self,
        _: &[u8],
        _: &[u8],
        _: usize,
        _: &mut repo::Visitor<'_>,
    ) -> Result<(), repo::Error> {
        Err(repo::Error::Corrupt("dry-run repository scan"))
    }
}
impl<R: io::Read, W: io::Write> NodeReader for Reader<R, W> {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        use repo::Read;
        let bytes = self
            .get_bounded(&repo::key(repo::NODES, hash.0), self.limits.max_input_bytes)
            .map_err(|_| ae_trie::Error::Backend("dry-run repository node".into()))?;
        if bytes
            .as_ref()
            .is_some_and(|b| ae_crypto::blake2b_256(b) != *hash)
        {
            return Err(ae_trie::Error::HashMismatch(*hash));
        }
        Ok(bytes)
    }
    fn decode_limits(&self) -> ae_codec::rlp::DecodeLimits {
        self.limits
    }
}

pub(super) fn select<R: io::Read, W: io::Write>(
    descriptor: &Descriptor,
    session: Arc<Mutex<wire::Session<R, W>>>,
    execution: &mut metadata::Execution,
) -> Result<super::job::State, ae_chain::dry_run::Error<ae_hyperchain::chain::LookupError>> {
    use ae_chain::dry_run::{Error, Selector};
    let backend = |e| Error::Source(ae_hyperchain::chain::LookupError::Backend(Arc::new(e)));
    let identity = repo::Identity::decode(&descriptor.identity).map_err(backend)?;
    let view = repo::View::load_with_config(
        Reader {
            session,
            limits: descriptor.node_decode,
        },
        descriptor.read.clone(),
    )
    .map_err(backend)?;
    let snapshot = repo::execution::snapshot(
        view,
        &identity,
        &descriptor.network,
        descriptor.execution.clone(),
    )
    .map_err(backend)?;
    let selector = if descriptor.in_micro {
        Selector::InMicro(descriptor.hash)
    } else {
        Selector::Hash(descriptor.hash)
    };
    let selected = snapshot.dry_run_view(&selector)?;
    if let Some(fate) = &mut execution.fate {
        fate.environment = selected.environment.clone();
        fate.history = selected.history.clone();
        fate.auth_tx = None;
    }
    execution.aevm = selected.aevm.clone();
    Ok(super::job::State::Selected {
        roots: Box::new(repo::Roots::of(&selected.trees)),
        context: selected.context.clone(),
    })
}
