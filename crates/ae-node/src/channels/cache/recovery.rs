use super::*;

#[derive(Clone)]
pub struct Recovery {
    state: Arc<Mutex<Option<Retained>>>,
    running: Arc<Semaphore>,
}
struct Retained {
    cache: Stored,
    deletes: Vec<[u8; 32]>,
}
impl std::fmt::Debug for Recovery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ChannelCacheRecovery(REDACTED)")
    }
}
impl PartialEq for Recovery {
    fn eq(&self, rhs: &Self) -> bool {
        Arc::ptr_eq(&self.state, &rhs.state)
    }
}
impl Eq for Recovery {}
impl Recovery {
    pub async fn retry(&self) -> Result<(), Error> {
        let permit = self
            .running
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Capacity)?;
        let owned = self.state.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut stored = owned.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(retained) = stored.as_mut() {
                while let Some(channel) = retained.deletes.last().copied() {
                    retained.cache.delete_channel(channel)?;
                    retained.deletes.pop();
                }
                retained.cache.flush()?;
            }
            *stored = None;
            Ok(())
        })
        .await
        .map_err(|_| Error::Closed)?
    }
}
#[derive(Clone, Debug)]
pub struct Failure {
    pub cause: Arc<Error>,
    pub recovery: Option<Recovery>,
}
// Runtime errors compare failure identity; recovery ownership is never copied.
impl PartialEq for Failure {
    fn eq(&self, rhs: &Self) -> bool {
        Arc::ptr_eq(&self.cause, &rhs.cause) && self.recovery == rhs.recovery
    }
}
impl Eq for Failure {}
impl Failure {
    pub(super) fn without_recovery(cause: Error) -> Self {
        Self {
            cause: Arc::new(cause),
            recovery: None,
        }
    }
    pub(super) fn retaining(
        cause: impl Into<Arc<Error>>,
        cache: Stored,
        deletes: Vec<[u8; 32]>,
    ) -> Self {
        Self {
            cause: cause.into(),
            recovery: Some(Recovery {
                state: Arc::new(Mutex::new(Some(Retained { cache, deletes }))),
                running: Arc::new(Semaphore::new(1)),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ae_types::{AccountPublicKey, Hash256};
    fn database() -> Arc<ae_storage::Database> {
        Arc::new(
            ae_storage::Database::open_in_memory(
                repository::Identity::new(
                    &ae_protocol::NetworkProfile::mainnet(),
                    Hash256::ZERO,
                    Hash256::ZERO,
                ),
                Default::default(),
                Default::default(),
            )
            .unwrap(),
        )
    }
    fn state() -> Arc<State> {
        Arc::new(
            State::new(&ae_execution::channels::state::Initial {
                initiator: AccountPublicKey([1; 32]),
                responder: AccountPublicKey([2; 32]),
                initiator_amount: 100.into(),
                responder_amount: 50.into(),
                push_amount: 7.into(),
            })
            .unwrap(),
        )
    }
    #[tokio::test]
    async fn retry_retains_failed_writes_and_deletes_confirmed_closes_before_flush() {
        let db = database();
        let writer = Writer::start(
            db.clone(),
            ae_storage::channel_cache::Limits {
                bytes: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let id = Id {
            channel: [8; 32],
            account: AccountPublicKey([1; 32]),
        };
        let token = Token::from_bytes([7; 32]);
        let initial = state();
        let mut cache = Stored::new(writer, Default::default());
        cache
            .insert(id, initial.clone(), Options::new(), token.clone())
            .unwrap();
        let error = cache.flush().unwrap_err();
        let failure = Failure::retaining(Error::from(error), cache, vec![]);
        let recovery = failure.recovery.unwrap();
        assert!(recovery.retry().await.is_err());
        assert!(matches!(
            Writer::start(db.clone(), Default::default()),
            Err(ae_storage::channel_cache::Failure::AlreadyRunning)
        ));
        {
            let mut owned = recovery.state.lock().unwrap();
            let retained = owned.as_mut().unwrap();
            assert!(retained.cache.authenticate(id, &token));
            assert!(Arc::ptr_eq(
                &retained.cache.fetch(id).unwrap().state,
                &initial
            ));
            retained.deletes.push(id.channel);
        }
        let guard = recovery.running.clone().try_acquire_owned().unwrap();
        assert!(matches!(recovery.retry().await, Err(Error::Capacity)));
        drop(guard);
        recovery.retry().await.unwrap();
        recovery.retry().await.unwrap();
        assert!(recovery.state.lock().unwrap().is_none());
        let writer = Writer::start(db, Default::default()).unwrap();
        use ae_channels::cache::Store;
        assert!(writer.load(id, Default::default()).unwrap().is_none());
    }
    #[tokio::test]
    async fn explicit_retry_persists_exact_state_and_releases_writer_ownership() {
        let db = database();
        let writer = Writer::start(db.clone(), Default::default()).unwrap();
        let id = Id {
            channel: [8; 32],
            account: AccountPublicKey([1; 32]),
        };
        let token = Token::from_bytes([7; 32]);
        let initial = state();
        let mut cache = Stored::new(writer, Default::default());
        cache
            .insert(id, initial.clone(), Options::new(), token.clone())
            .unwrap();
        let failure = Failure::retaining(Error::Closed, cache, vec![]);
        failure.recovery.as_ref().unwrap().retry().await.unwrap();
        let writer = Writer::start(db, Default::default()).unwrap();
        let mut restored = Stored::new(writer, Default::default());
        assert_eq!(
            restored
                .reestablish(id, token)
                .unwrap()
                .state
                .serialize(Default::default())
                .unwrap(),
            initial.serialize(Default::default()).unwrap()
        );
    }
}
