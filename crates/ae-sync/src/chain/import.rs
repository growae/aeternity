use super::*;

fn validation_error<S: std::fmt::Debug>(height: u64, error: ledger::InsertError<S>) -> Error {
    use ae_execution::{
        contracts,
        transactions::{self, batch},
    };
    if let ledger::InsertError::Micro(micro) = &error
        && let ae_chain::execution::Error::Transactions(batch) = micro.as_ref()
        && let batch::Failure::Transaction(tx) = &batch.failure
        && let transactions::Error::Contract(contract) = tx.as_ref()
        && let contracts::Error::FateResourceLimit(report) = contract.as_ref()
    {
        return Error::FateResourceLimit {
            height,
            transaction_index: batch.index,
            report: report.clone(),
        };
    }
    Error::Validation {
        operational: error.is_operational(),
        reason: format!("{error:?}"),
    }
}

#[derive(Default)]
struct Insertion {
    parent: Option<Hash256>,
    sealed_key: bool,
}
struct Poison<'a>(&'a Mutex<Option<Error>>);
impl Drop for Poison<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get_or_insert(Error::WorkerPanicked);
        }
    }
}
impl<O: MapOrder> Context<O> {
    pub(super) fn apply_created_key(
        &self,
        header: ae_codec::headers::KeyHeader,
        now_ms: u64,
        cancel: blocking::Cancellation,
        parent: Option<Hash256>,
    ) -> Result<Report, Failure> {
        let _poison = Poison(&self.recovery);
        let result = (|| {
            self.check(&cancel, None)?;
            if parent.is_some_and(|p| header.common.previous_hash != p.0) {
                return Err(Error::Stale);
            }
            self.insert_expected(
                &Block::Key(header),
                now_ms,
                &cancel,
                None,
                ledger::Origin::Created,
                Insertion {
                    parent,
                    sealed_key: true,
                },
            )
        })();
        Self::block_report(result)
    }
    pub(super) fn apply_created_block_at(
        &self,
        bytes: Vec<u8>,
        now_ms: u64,
        cancel: blocking::Cancellation,
        parent: Hash256,
    ) -> Result<Report, Failure> {
        let _poison = Poison(&self.recovery);
        let result = (|| {
            self.check(&cancel, None)?;
            let view = self.db.view()?;
            let block = Block::decode(&bytes, view.config().block()).map_err(Error::Block)?;
            if block.header().common().previous_hash != parent.0 {
                return Err(Error::Stale);
            }
            self.insert_expected(
                &block,
                now_ms,
                &cancel,
                None,
                ledger::Origin::Created,
                Insertion {
                    parent: Some(parent),
                    sealed_key: false,
                },
            )
        })();
        Self::block_report(result)
    }
    pub(super) fn apply_policy(
        &self,
        event: ae_chain::resilience::Event,
        config: ae_chain::resilience::Config,
        cancel: blocking::Cancellation,
    ) -> Result<ae_chain::resilience::Snapshot, Error> {
        let _poison = Poison(&self.recovery);
        self.check(&cancel, None)?;
        let update = || self.db.update_resilience(event, config);
        #[cfg(test)]
        let update = || match &self.policy_hook {
            Some(hook) => hook(&self.db, event, config),
            None => update(),
        };
        update().map_err(|error| {
            if matches!(error, repository::Error::Backend(_)) {
                let error = Error::PolicyUncertain { error };
                self.recovery
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get_or_insert_with(|| error.clone());
                error
            } else {
                Error::Storage(error)
            }
        })
    }

    pub(super) fn apply_block(
        &self,
        bytes: Vec<u8>,
        now_ms: u64,
        cancel: blocking::Cancellation,
        origin: ledger::Origin,
    ) -> Result<Report, Failure> {
        let _poison = Poison(&self.recovery);
        let result = (|| {
            self.check(&cancel, None)?;
            let view = self.db.view()?;
            let block = Block::decode(&bytes, view.config().block()).map_err(Error::Block)?;
            self.insert(&block, now_ms, &cancel, None, origin)
        })();
        Self::block_report(result)
    }
    pub(super) fn apply_received_block_with_origin(
        &self,
        block: Block,
        now_ms: u64,
        cancel: blocking::Cancellation,
        client: Option<&net::Client>,
        origin: ledger::Origin,
    ) -> Result<Report, Failure> {
        let _poison = Poison(&self.recovery);
        Self::block_report(self.insert(&block, now_ms, &cancel, client, origin))
    }
    pub(super) fn validate_external(
        &self,
        block: &Block,
        now_ms: u64,
        cancel: &blocking::Cancellation,
        client: Option<&net::Client>,
    ) -> Result<(), Error> {
        self.check(cancel, client)?;
        let view = self.db.view()?;
        let network = view.protocol_profile(
            self.strategy.network(),
            block.header().common().height,
            self.config.ledger.history,
        )?;
        let previous = view
            .block(Hash256(block.header().common().previous_hash))?
            .map(|b| b.header());
        self.whitelist(block)?;
        self.strategy.validate(
            block,
            strategy::Admission::Block(previous.as_ref()),
            &network,
            now_ms,
        )
    }
    fn block_report(result: Result<Accepted, Error>) -> Result<Report, Failure> {
        result
            .map(|accepted| Report {
                accepted: vec![accepted],
            })
            .map_err(|error| Failure {
                progress: Some(Report::default()),
                error,
            })
    }
    pub(super) fn check(
        &self,
        cancel: &blocking::Cancellation,
        client: Option<&net::Client>,
    ) -> Result<(), Error> {
        if self.db.events().info().failure.is_some()
            || self.db.policy_recovery_required()
            || self
                .recovery
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_some()
        {
            return Err(Error::RecoveryRequired);
        }
        if self.policy_scope.is_closed() || !self.db.policy_ready() {
            return Err(Error::Closed);
        }
        if self.stopped.load(Ordering::Acquire) || cancel.cancelled() {
            return Err(Error::Cancelled);
        }
        if client.is_some_and(net::Client::is_closed) {
            return Err(Error::Stale);
        }
        Ok(())
    }
    pub(super) fn decode(
        &self,
        input: &Input,
        requested: Hash256,
        direction: Direction,
        now_ms: u64,
        cancel: &blocking::Cancellation,
    ) -> Result<generation::Generation, Error> {
        self.check(cancel, None)?;
        let owned;
        let message = match input {
            Input::Packet(bytes) => {
                owned = Message::decode_packet(bytes, self.config.messages)?;
                &owned
            }
            Input::Live(live) => {
                self.check(cancel, Some(&live.client))?;
                // A driver may have different limits from this importer.
                // Recheck the retained envelope inside our work budget.
                live.received
                    .message()
                    .encode_packet(self.config.messages)?;
                live.received.message()
            }
        };
        let body = if message.kind() == Kind::Response {
            match message.details() {
                Details::Response {
                    kind: Kind::Generation,
                    message: Some(Ok(body)),
                } => body.as_ref(),
                Details::Response {
                    kind: Kind::Generation,
                    message: None,
                } => {
                    let Some(Value::Binary(reason)) = message.fields().get("reason") else {
                        return Err(Error::Generation(generation::Error::Message));
                    };
                    return Err(Error::Refused(reason.clone()));
                }
                Details::Response {
                    message: Some(Err(error)),
                    ..
                } => return Err(Error::Message(error.clone())),
                _ => return Err(Error::Generation(generation::Error::Message)),
            }
        } else {
            message
        };
        let view = self.db.view()?;
        let generation = generation::Generation::decode(
            body,
            direction,
            view.config().block(),
            self.config.blocks,
        )
        .map_err(Error::Generation)?;
        let height = generation.key().header().common().height;
        if height > 0 {
            let network =
                view.protocol_profile(self.strategy.network(), height, self.config.ledger.history)?;
            self.whitelist(generation.key())?;
            self.strategy.validate(
                generation.key(),
                strategy::Admission::GenerationKey,
                &network,
                now_ms,
            )?;
        }
        generation
            .check(requested, view.config().mode)
            .map_err(Error::Generation)?;
        Ok(generation)
    }
    pub(super) fn apply(
        &self,
        input: Input,
        requested: Hash256,
        direction: Direction,
        now_ms: u64,
        cancel: blocking::Cancellation,
        deadline: &deadline::Deadline,
    ) -> Result<Report, Failure> {
        let _poison = Poison(&self.recovery);
        let mut progress = Report::default();
        let generation = self
            .decode(&input, requested, direction, now_ms, &cancel)
            .map_err(|error| Failure {
                progress: Some(progress.clone()),
                error,
            })?;
        let client = match &input {
            Input::Live(live) => Some(&live.client),
            _ => None,
        };
        for block in generation.blocks() {
            match self.insert(block, now_ms, &cancel, client, ledger::Origin::Sync) {
                Ok(accepted) => {
                    progress.accepted.push(accepted);
                    deadline.acknowledged();
                }
                Err(error) => {
                    return Err(Failure {
                        progress: Some(progress),
                        error,
                    });
                }
            }
        }
        // Keep a live Received's transport byte credit until all insertions
        // finish. The blocking pool retains its work/reply credits separately.
        drop(input);
        Ok(progress)
    }
    fn insert(
        &self,
        block: &Block,
        now_ms: u64,
        cancel: &blocking::Cancellation,
        client: Option<&net::Client>,
        origin: ledger::Origin,
    ) -> Result<Accepted, Error> {
        self.insert_expected(block, now_ms, cancel, client, origin, Insertion::default())
    }
    fn insert_expected(
        &self,
        block: &Block,
        now_ms: u64,
        cancel: &blocking::Cancellation,
        client: Option<&net::Client>,
        origin: ledger::Origin,
        expected: Insertion,
    ) -> Result<Accepted, Error> {
        let hash = block.hash().map_err(|_| Error::Hash)?;
        let mut observation = None;
        let result = (|| {
            for attempt in 0..=self.config.conflicts {
                self.check(cancel, client)?;
                let view = self.db.view()?;
                let height = block.header().common().height;
                if matches!(origin, ledger::Origin::Created) {
                    self.consensus_gate(view.identity().algorithm_at(height))?;
                }
                if expected.parent.is_some() && view.status().tip != expected.parent {
                    return Err(Error::Stale);
                }
                let network = view.protocol_profile(
                    self.strategy.network(),
                    height,
                    self.config.ledger.history,
                )?;
                let previous = view.header(Hash256(block.header().common().previous_hash))?;
                // add_synced_block validates before the conductor's duplicate
                // check. In particular, a known header is not permission to
                // accept a malformed replacement micro body.
                self.whitelist(block)?;
                self.strategy.validate(
                    block,
                    strategy::Admission::Block(previous.as_ref()),
                    &network,
                    now_ms,
                )?;
                if !matches!(origin, ledger::Origin::Created) {
                    self.consensus_gate(view.identity().algorithm_at(height))?;
                }
                if view.block(hash)?.is_some() {
                    view.require_record(hash)?;
                    let stored = view
                        .header_record(hash)?
                        .ok_or(repository::Error::Corrupt("known header"))?;
                    let header = block.header();
                    if stored.header != header
                        || matches!(&header, ae_codec::headers::Header::Key(key)
                            if stored.seal_present.unwrap_or_else(|| key.seal.iter().any(|n| *n != 0))
                                != (expected.sealed_key || key.seal.iter().any(|n| *n != 0)))
                    {
                        return Err(Error::SameKeyDifferentContent);
                    }
                    return Ok(Accepted {
                        hash,
                        outcome: Outcome::Present,
                        micro_transactions: match block {
                            Block::Micro(b) => Some(b.transactions.len() as u64),
                            Block::Key(_) => None,
                        },
                    });
                }
                // Conductor validation and the ordinary known-block shortcut
                // precede native internal_insert. Keep one span across retries.
                let observation = observation.get_or_insert_with(|| {
                    ae_chain::instrumentation::Insertion::new(
                        self.db.instrumentation(),
                        match block {
                            Block::Key(_) => ae_chain::publication::Kind::Key,
                            Block::Micro(_) => ae_chain::publication::Kind::Micro,
                        },
                    )
                });
                let committed = match &self.strategy {
                    strategy::Strategy::Pow(pow) => {
                        let mut rules = pow.rules.clone();
                        rules.admission.now_ms = now_ms;
                        let mut update = pow
                            .execution
                            .with_config(|execution| {
                                let mut limits = self.config.ledger;
                                limits.policy.origin = origin;
                                ledger::prepare_observed_with_height(
                                    &view,
                                    block,
                                    execution,
                                    &rules,
                                    limits,
                                    Some(observation),
                                    self.config.gossip_height.as_ref(),
                                )
                            })
                            .map_err(|e| match e {
                                ledger::InsertError::Repository(error) => Error::Storage(error),
                                ledger::InsertError::Policy { height, top } => {
                                    Error::Policy { height, top }
                                }
                                ledger::InsertError::GossipHeight(error) => {
                                    Error::GossipHeight(error)
                                }
                                ledger::InsertError::WrongConsensus => Error::WrongConsensus,
                                other => validation_error(height, other),
                            })?;
                        if expected.sealed_key {
                            let Block::Key(header) = block else {
                                return Err(Error::WrongConsensus);
                            };
                            update = update.with_created_key_seal(header, view.config())?;
                        }
                        self.check(cancel, client)?;
                        self.commit(update, &mut || self.check(cancel, client))
                    }
                    strategy::Strategy::Hyperchain(hc) => hc.engine.insert(
                        block,
                        now_ms,
                        hyperchain::Admission {
                            origin,
                            parent: expected.parent,
                        },
                        &self.policy_scope,
                        &mut || self.check(cancel, client),
                        observation,
                    ),
                };
                match committed {
                    Ok(committed) => {
                        return Ok(Accepted {
                            hash,
                            outcome: Outcome::Committed {
                                revision: committed.change().revision,
                            },
                            micro_transactions: match block {
                                Block::Micro(b) => Some(b.transactions.len() as u64),
                                Block::Key(_) => None,
                            },
                        });
                    }
                    Err(Error::Storage(repository::Error::Conflict))
                        if attempt < self.config.conflicts =>
                    {
                        continue;
                    }
                    Err(Error::Storage(error @ repository::Error::Backend(_))) => {
                        // Never retry an uncertain publication, or let later jobs
                        // use this owner. Reopen/reconcile the database first.
                        let error = Error::CommitUncertain { hash, error };
                        self.recovery
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .get_or_insert_with(|| error.clone());
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                }
            }
            unreachable!("last conflict is returned")
        })();
        if let Some(observation) = observation {
            match &result {
                Ok(accepted) => {
                    observation.finish(matches!(accepted.outcome, Outcome::Committed { .. }))
                }
                Err(
                    Error::Validation {
                        operational: false, ..
                    }
                    | Error::Policy { .. }
                    | Error::Storage(repository::Error::AlreadyPresent),
                ) => observation.finish(false),
                Err(Error::Storage(repository::Error::Missing(_)))
                    if observation.missing_context() =>
                {
                    observation.finish(false);
                    // aec_conductor reports the orphan itself, not its missing ancestor.
                    if !matches!(origin, ledger::Origin::Created)
                        && let Some(log) = &self.config.orphan_log
                    {
                        let _ =
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| log(hash)));
                    }
                }
                // Runtime/resource stops and uncertain writes are not native
                // returned consensus errors. Unfinished observations drop.
                Err(_) => (),
            }
        }
        result
    }
    fn whitelist(&self, block: &Block) -> Result<(), Error> {
        if let Block::Key(key) = block
            && let Some(expected) = self.strategy.checkpoints().get(&key.common.height)
            && block.hash().map_err(|_| Error::Hash)? != *expected
        {
            return Err(Error::BlockedByWhitelist);
        }
        Ok(())
    }
    fn consensus_gate(&self, incoming: ae_protocol::ConsensusAlgorithm) -> Result<(), Error> {
        let route = self
            .intake
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(route) = route {
            route.check_consensus(incoming)?;
        }
        Ok(())
    }
    fn commit(
        &self,
        update: repository::Update,
        check: &mut dyn FnMut() -> Result<(), Error>,
    ) -> Result<ae_storage::Committed, Error> {
        #[cfg(test)]
        if let Some(hook) = &self.commit_hook {
            return hook(&self.db, update).map_err(Error::Storage);
        }
        self.db
            .commit_guarded(update, &self.policy_scope, check)
            .map_err(|e| match e {
                ae_storage::policy::CommitError::Repository(e) => e.into(),
                ae_storage::policy::CommitError::Guard(e) => e,
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ae_execution::{
        contracts,
        transactions::{self, batch},
    };
    use ae_vm_fate::machine::resources::{Checkpoint, Phase};

    #[test]
    fn micro_import_retains_fate_work_failure_but_keeps_rejections_distinct() {
        let mut limits = contracts::fate::resources::transaction_limits();
        limits.max_nodes = 8_000_000;
        limits.max_bytes = 192 * 1024 * 1024;
        let mut checkpoint = Checkpoint::new([45; 32], limits);
        checkpoint.phase = Phase::Instruction;
        checkpoint.allowance.nodes = 371;
        checkpoint.allowance.bytes = 34_650_510;
        let report = contracts::fate::ResourceFailure {
            allowance_at_run_start: limits.into(),
            maximum_advances: 1_000_000,
            attempted_advances: 5_729,
            checkpoint,
            charged_before_checkpoint: Some((7_999_629, 166_676_082)),
        };
        let wrap = |failure| -> ledger::InsertError {
            ledger::InsertError::Micro(Box::new(ae_chain::execution::Error::Transactions(
                batch::Error { index: 4, failure },
            )))
        };
        let failure = wrap(batch::Failure::Transaction(Box::new(
            transactions::Error::Contract(Box::new(contracts::Error::FateResourceLimit(Box::new(
                report,
            )))),
        )));
        assert!(failure.is_operational());
        assert_eq!(
            validation_error(245_484, failure),
            Error::FateResourceLimit {
                height: 245_484,
                transaction_index: 4,
                report: Box::new(report)
            }
        );
        let rejected = wrap(batch::Failure::GasLimitExceeded);
        assert_eq!(
            validation_error(245_484, rejected),
            Error::Validation {
                operational: false,
                reason: "Micro(Transactions(Error { index: 4, failure: GasLimitExceeded }))".into()
            }
        );
    }
}
