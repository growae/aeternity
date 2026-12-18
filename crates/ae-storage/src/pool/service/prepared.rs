use super::*;
impl Service {
    pub(in crate::pool) fn prepare_received(
        db: &Database,
        network: &NetworkProfile,
        fallback: &Config,
        tx: Arc<Signed>,
    ) -> Result<policy::PreparedPush, Failure> {
        use ae_chain::instrumentation::Counter;
        // Resolve operational policy before opening the snapshot. All state
        // belongs to this finite caller-side step, never to the queued token.
        let config = db.pool_policy(&fallback.policy)?;
        let pool = policy::Pool::new(config, fallback.limits, 0);
        let stored = db.pool_view()?;
        let location = stored.client_location(tx.hash())?;
        let (hash, header) = tip(&stored)?;
        let trees = stored.chain.trees(hash, fallback.overlay)?;
        let prepared = pool.prepare_push_observed(
            tx,
            policy::PushOptions {
                event: policy::Event::Received,
                location,
                gossip_cached: false,
            },
            &policy::Admission {
                trees: &trees,
                network,
                protocol: Protocol::try_from(header.common().version).map_err(Error::Protocol)?,
                consensus: fallback.consensus,
                height: header.common().height,
                record: stored.chain.config().transaction_record(),
            },
            |event| {
                db.instrumentation().counter(
                    match event {
                        policy::AdmissionEvent::Submit => Counter::PoolPush,
                        policy::AdmissionEvent::Ignore => Counter::PoolPushIgnore,
                        policy::AdmissionEvent::Reject => Counter::PoolPushError,
                    },
                    1,
                )
            },
        )?;
        Ok(prepared.expect("a non-cached received check produces an admission"))
    }
    pub(in crate::pool) fn submit_prepared(
        &mut self,
        prepared: policy::PreparedPush,
    ) -> Result<Submission, Failure> {
        // Exactly the existing bounded definite-conflict retry policy. Rebase
        // current bookkeeping and GC height, never caller checks or ConfigTTL.
        for attempt in 0..=4 {
            let db = self.db.clone();
            let serialized = if attempt == 4 {
                let config = self.planning_config()?;
                Some((db.pool_writer()?, config))
            } else {
                None
            };
            let result = self.submit_prepared_once(&prepared, serialized);
            match result {
                Err(Failure::Repository(Error::Conflict)) if attempt < 4 => (),
                other => return other,
            }
        }
        unreachable!("last prepared admission attempt returns its result")
    }
    fn submit_prepared_once(
        &mut self,
        prepared: &policy::PreparedPush,
        serialized: Option<(PoolWriter<'_>, Config)>,
    ) -> Result<Submission, Failure> {
        let db = self.db.clone();
        let stored = match &serialized {
            Some((writer, _)) => writer.view()?,
            None => db.pool_view()?,
        };
        let mut plan = match &serialized {
            Some((_, config)) => self.plan_inner(&stored, config)?,
            None => self.plan(&stored)?,
        };
        let tx = prepared.transaction();
        let outcome = plan.live.pool.accept_prepared(prepared)?;
        // Preserve authenticated chain records if a block arrived after caller
        // admission, just as the existing forced/server path does. The local
        // callback still produces the accepted event, including duplicate keys.
        stored.retain(tx, &mut plan.writes)?;
        if !matches!(stored.client_location(tx.hash())?, Location::Block(_)) {
            plan.live.members.insert(tx.hash());
        }
        #[cfg(test)]
        if let Some(before) = &mut self.before_submit_commit {
            before();
        }
        self.finish_with_writer(&stored, plan, serialized.map(|(writer, _)| writer), || {
            Ok(())
        })?;
        Ok(Submission {
            outcome,
            chain: self.live.chain,
            revision: self.live.revision,
        })
    }
}
