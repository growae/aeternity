use super::*;

type Step = Result<Option<Result<control::Applied, Error>>, Error>;

impl<O: MapOrder + Clone + Send + Sync + 'static> Service<O> {
    pub(super) fn controls(&mut self, wall: u64, now: Instant) -> Result<bool, Error> {
        if lock(&self.shared.state).shutdown {
            return Err(Error::Closed);
        }
        if self.active_control.is_none() {
            // Claim the request before observing its chain boundary. A
            // concurrent desired update may replace a queued tail, but cannot
            // change the active request whose committed prefix we consume.
            self.active_control =
                lock(&self.shared.state)
                    .operations
                    .pop_front()
                    .map(|operation| control::Active {
                        operation,
                        stop: None,
                    });
        }
        if (self.micro_pending()
            || self.local_pending()
            || lock(&self.shared.state).stratum.is_some())
            && self
                .active_control
                .as_ref()
                .is_some_and(|a| !matches!(a.operation.kind, control::Kind::Desired { .. }))
        {
            return Ok(false);
        }
        let after = self.admission_after();
        if let Some(active) = &mut self.active_control {
            active.operation.after = active.operation.after.max(after);
            if let control::Kind::Import(request) = &active.operation.kind
                && let Some(result) = request.poll()
            {
                let report = match &result {
                    Ok(report) => Some(report),
                    Err(failure) => failure.progress.as_ref(),
                };
                for accepted in report.into_iter().flat_map(|r| &r.accepted) {
                    if let chain::Outcome::Committed { revision } = accepted.outcome {
                        active.operation.after = active.operation.after.max(revision);
                        self.intake_after = self.intake_after.max(revision);
                    }
                }
                if matches!(
                    &result,
                    Err(chain::Failure { progress: None, .. }
                        | chain::Failure {
                            error: chain::Error::CommitUncertain { .. },
                            ..
                        })
                ) {
                    active.operation.after = active
                        .operation
                        .after
                        .max(self.importer.database().events().info().status.revision);
                    self.intake_after = self.intake_after.max(active.operation.after);
                }
            }
        }
        if let Some(after) = self.active_control.as_ref().map(|a| a.operation.after)
            && !self.events(now, Some(after))?
        {
            // Later events wait until acknowledgement and reset. The active
            // request remains owned even if its prefix needs multiple steps.
            return Ok(false);
        }
        if let Some(mut active) = self.active_control.take() {
            let result = catch_unwind(AssertUnwindSafe(|| {
                self.apply_control(&mut active, wall, now)
            }));
            // Restore ownership before propagating failure or unwinding into
            // retirement. Accepted generator requests and replies stay owned.
            self.active_control = Some(active);
            let result = match result {
                Ok(result) => result,
                Err(panic) => std::panic::resume_unwind(panic),
            };
            if let Some(result) = result? {
                let active = self.active_control.take().expect("active control");
                self.status.applied_revision = active.operation.revision;
                lock(&self.shared.state).status.controls_pending -= 1;
                self.sync(true);
                match active.operation.kind {
                    control::Kind::Explicit(request) => {
                        self.control_results.push_back(request.complete(result))
                    }
                    control::Kind::Import(request) => request.complete(),
                    control::Kind::Consensus(request) => request.complete(consensus::Snapshot {
                        algorithm: self.status.active_consensus,
                        observed_revision: self.cursor.revision(),
                    }),
                    _ => (),
                }
            }
        }
        Ok(lock(&self.shared.state).status.controls_pending == 0)
    }

    fn applied(&self, stop_mining: bool) -> control::Applied {
        let keys = self.keys.info();
        control::Applied {
            enabled: self.status.enabled,
            options: self.status.options,
            leader: policy::leader(
                self.leadership_allowed && keys.running && keys.accepting,
                self.selected.miner,
                keys.keys.signing,
            ),
            observed_revision: self.cursor.revision(),
            stop_mining,
        }
    }

    fn reset_control(
        &mut self,
        desired: control::Desired,
        resume: bool,
        after: u64,
    ) -> Result<(), Error> {
        self.status.activated = true;
        self.status.enabled = desired.enabled;
        self.status.options = desired.options;
        self.status.resume_current = desired.resume_current;
        self.config.strictly_follow_top = desired.options.strict();
        self.control_after = after;
        self.leadership_allowed = resume;
        self.epoch = self.epoch.checked_add(1).ok_or(Error::Sequence)?;
        self.ready = None;
        self.sleep = None;
        let keys = self.keys.info().keys;
        self.generation_wanted = resume
            && (keys.signing == self.selected.miner || keys.candidate == self.selected.miner);
        if let Some(mining) = &mut self.mining {
            if desired.enabled {
                mining.enable();
            } else {
                mining.invalidate().map_err(Error::Mining)?;
            }
        }
        // Committed key events before a control still own their promotion.
        // Resetting leadership cannot discard that key-authority obligation.
        if resume {
            self.promote = Some(self.selected.miner);
        }
        Ok(())
    }

    fn control_mining(&mut self, wall: u64, now: Instant, fence: &mut State) -> Result<(), Error> {
        // Committed promotion owns the next candidate identity. Defer fresh
        // preparation until it has completed, including while stopped.
        if self.promote.is_some() || matches!(self.pending, Some(Pending::Promote { .. })) {
            return Ok(());
        }
        let keys = self.keys.info();
        if !keys.running || !keys.accepting {
            return Err(Error::Keys(keys::Error::Stopped));
        }
        let admit = fence.stratum.is_none()
            && !self.micro_pending()
            && self.cursor.revision() >= self.admission_after();
        if let Some(mining) = &mut self.mining {
            mining
                .act(
                    &self.importer,
                    mining::Context {
                        admit,
                        top: self.selected.top,
                        miner: keys.keys.candidate,
                        enabled: self.status.enabled,
                        strict: self.status.options.strict(),
                        wall,
                        now,
                    },
                )
                .map_err(Error::Mining)?;
            fence.status.local_key_active =
                mining.admission_unobserved() || self.cursor.revision() < self.local_after;
        }
        Ok(())
    }

    fn apply_control(&mut self, active: &mut control::Active, wall: u64, now: Instant) -> Step {
        let shared = self.shared.clone();
        let mut fence = lock(&shared.state);
        if fence.shutdown {
            return Err(Error::Closed);
        }
        // Keep the independent shutdown fence through each bounded dispatch.
        // A blocked clock or queued request must not launch work after close.
        let command = match &mut active.operation.kind {
            control::Kind::Desired { desired, resume } => {
                self.reset_control(*desired, *resume, active.operation.after)?;
                return Ok(Some(Ok(self.applied(false))));
            }
            control::Kind::Explicit(request) => request.accepted.command,
            control::Kind::Consensus(_) => return Ok(Some(Ok(self.applied(false)))),
            control::Kind::Import(request) => {
                if !request.started() {
                    request.dispatch();
                    // Observe the actual committed/uncertain prefix on the
                    // next step before acknowledging this original intake.
                    return Ok(None);
                }
                return Ok(request.poll().map(|_| Ok(self.applied(false))));
            }
            control::Kind::Register(request) => {
                // The consumed event prefix has updated selected already;
                // the public status snapshot is synchronized after this call.
                request.apply(&mut fence, self.selected.top, self.selected.key);
                return Ok(Some(Ok(self.applied(false))));
            }
            control::Kind::Stratum(request) => {
                if request.observation.poll().is_none() {
                    if !request.claimed {
                        // A later preparation can reuse exactly the same bytes.
                        // It cannot restore authority to a reply queued before
                        // an earlier Stop has finished retiring that lifetime.
                        if request.candidate_revision == fence.status.candidate_revision
                            && fence
                                .stratum_candidates
                                .contains(&request.observation.solution().work_hash())
                        {
                            fence.stratum_candidates.clear();
                            request.claimed = true;
                        } else {
                            request.observation.reject(chain::Error::Stale);
                        }
                    }
                    if request.claimed {
                        match request.observation.dispatch(
                            &request.admitter,
                            request.now,
                            self.status.options.strict(),
                        ) {
                            Ok(()) => (),
                            Err(chain::Error::Busy) => return Ok(None),
                            Err(error) => request.observation.reject(error),
                        }
                    }
                }
                fence.stratum = Some(request.observation.clone());
                fence.status.stratum_active = true;
                return Ok(Some(Ok(self.applied(false))));
            }
        };
        match command {
            control::Command::Start(_) if self.status.enabled => {
                // Native already-running start ignores all replacement options
                // and precedes the beneficiary check; it leaves leadership.
                Ok(Some(Ok(self.applied(false))))
            }
            control::Command::Start(_) if !self.shared.start_allowed => {
                Ok(Some(Err(Error::BeneficiaryNotConfigured)))
            }
            control::Command::Start(options) => {
                let generation_wanted = self.generation_wanted;
                self.reset_control(
                    control::Desired {
                        enabled: true,
                        options,
                        resume_current: self.shared.resume_current,
                    },
                    false,
                    active.operation.after,
                )?;
                // Starting key production clears native signing leadership,
                // but does not issue a stop to an existing micro generator.
                self.generation_wanted = generation_wanted;
                // Dispatch preparation/search before acknowledging the start.
                // A later queued stop still cancels and retains this exact job.
                self.control_mining(wall, now, &mut fence)?;
                Ok(Some(Ok(self.applied(false))))
            }
            control::Command::Stop => {
                self.poll_generator()?;
                if self.generator_pending.is_some() {
                    return Ok(None);
                }
                if active.stop.is_none() {
                    active.stop = match self.generator.stop() {
                        Ok(ticket) => Some(ticket),
                        Err(generator::RequestError::Busy) => return Ok(None),
                        Err(error) => return Err(Error::Generator(error)),
                    };
                }
                let Some(result) = active.stop.as_ref().expect("stop ticket").try_result() else {
                    return Ok(None);
                };
                result.map_err(Error::Generator)?;
                active.stop = None;
                // Native Stop clears external candidates even when already
                // stopped. Accounting and any accepted admission keep their
                // owners; fresh work observes a distinct candidate lifetime.
                self.status.candidate_revision = self
                    .status
                    .candidate_revision
                    .checked_add(1)
                    .ok_or(Error::Sequence)?;
                fence.status.candidate_revision = self.status.candidate_revision;
                fence.stratum_candidates.clear();
                self.reset_control(
                    control::Desired {
                        enabled: false,
                        options: self.status.options,
                        resume_current: false,
                    },
                    false,
                    active.operation.after,
                )?;
                self.control_mining(wall, now, &mut fence)?;
                Ok(Some(Ok(self.applied(true))))
            }
        }
    }
}
