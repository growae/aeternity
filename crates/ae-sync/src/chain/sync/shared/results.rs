use super::*;
impl<O> Book<O> {
    fn release(g: &mut Group<O>, lease: &Lease) {
        g.members
            .get_mut(&lease.peer)
            .expect("checked member")
            .lease = None;
    }
    pub fn agreed(
        &mut self,
        lease: &Lease,
        agreed: Point,
        anchor: Point,
        selected: Point,
    ) -> Result<(), Error> {
        let g = self.check(lease)?;
        if !matches!(g.members[&lease.peer].lease, Some((_, Kind::Agree))) {
            return Err(Error::Stale);
        }
        g.model.apply(ResultInput::Agreed(agreed))?;
        g.agreed.get_or_insert(agreed);
        g.cursor.get_or_insert(anchor);
        g.selected = Some(selected);
        Self::release(g, lease);
        Ok(())
    }
    pub fn successors(
        &mut self,
        lease: &Lease,
        points: Vec<Point>,
        limits: coordination::Limits,
    ) -> Result<(), Error> {
        let g = self.check(lease)?;
        let Some((_, Kind::Fill { from })) = g.members[&lease.peer].lease else {
            return Err(Error::Stale);
        };
        if points.is_empty() {
            let member = g.members.get_mut(&lease.peer).expect("member");
            member.tail = Tail::Exhausted(from);
            member.sync_height = None;
            let mut state = g.model.state().clone();
            state.next_pool = NextPool::None;
            g.model = Scheduler::restore(state, limits)?;
        } else {
            g.model.apply(ResultInput::Hashes {
                first_height: points[0].height,
                items: points.into_iter().map(Item::missing).collect(),
            })?;
        }
        Self::release(g, lease);
        Ok(())
    }
    pub fn received(
        &mut self,
        lease: &Lease,
        point: Point,
        payload: Payload<O>,
    ) -> Result<(), Error> {
        let g = self.check(lease)?;
        if !matches!(g.members[&lease.peer].lease,Some((_,Kind::Get(expected)))if expected==point) {
            return Err(Error::Stale);
        }
        if !g
            .model
            .state()
            .pool
            .iter()
            .any(|i| i.point == point && i.got.is_none())
        {
            return Err(Error::Stale);
        }
        g.model.apply(ResultInput::Generation {
            point,
            ready: Ready {
                peer: lease.peer,
                ticket: lease.sequence,
            },
        })?;
        g.payloads.insert(lease.sequence, payload);
        Self::release(g, lease);
        Ok(())
    }
    pub fn posted(&mut self, lease: &Lease, point: Point, selected: Point) -> Result<(), Error> {
        let g = self.check(lease)?;
        let Some((_, Kind::Post { posted })) = g.members[&lease.peer].lease else {
            return Err(Error::Stale);
        };
        let item = g.model.state().adding.get(posted).ok_or(Error::Stale)?;
        if item.point.hash != point.hash {
            return Err(Error::Stale);
        }
        if g.cursor.is_some_and(|p| point.height <= p.height) {
            return Err(Error::NoProgress);
        }
        g.cursor = Some(point);
        g.selected = Some(selected);
        g.members.get_mut(&lease.peer).expect("member").lease =
            Some((lease.sequence, Kind::Post { posted: posted + 1 }));
        Ok(())
    }
    pub fn post_complete(
        &mut self,
        lease: &Lease,
        samples: &[statistics::Sample],
        now_ms: i128,
    ) -> Result<PoolCheck, Error> {
        let g = self.check(lease)?;
        let Some((_, Kind::Post { posted })) = g.members[&lease.peer].lease else {
            return Err(Error::Stale);
        };
        if posted != g.model.state().adding.len() {
            return Err(Error::Stale);
        }
        // Native post_blocks reports the last scheduled item height, even
        // for local generations. This gate is not a canonical progress claim.
        let height = g.model.state().adding.last().map(|item| item.point.height);
        let check = height.map_or_else(PoolCheck::default, |h| PoolCheck::set_height(g, h));
        g.model.apply(ResultInput::Posted)?;
        if g.statistics_failure.is_none()
            && let Err(error) = g.statistics.post(samples, now_ms)
        {
            // Diagnostic arithmetic must never turn a durable accepted
            // batch into a synchronization/admission failure.
            g.statistics_failure = Some(error);
        }
        Self::release(g, lease);
        Ok(check)
    }
    pub fn post_failed(
        &mut self,
        lease: &Lease,
        item: Item,
        error: Error,
        remaining: Vec<(Item, Payload<O>)>,
    ) -> Result<(Vec<net::Client>, PoolCheck), Error> {
        let g = self.check(lease)?;
        let Some((_, Kind::Post { posted })) = g.members[&lease.peer].lease else {
            return Err(Error::Stale);
        };
        if g.model.state().adding.get(posted) != Some(&item) {
            return Err(Error::Stale);
        }
        let supplier = item.got.ok_or(Error::Stale)?.peer;
        let rejected = matches!(&error,Error::Import(f)if matches!(f.error,chain::Error::Policy{..}|chain::Error::BlockedByWhitelist));
        let retry = matches!(&error,Error::Import(f)if f.progress.is_some() && matches!(f.error,chain::Error::Validation{operational:false,..}|chain::Error::Generation(_)|chain::Error::Stale));
        if rejected || retry {
            let check = if rejected {
                PoolCheck::default()
            } else {
                PoolCheck::set_height(g, item.point.height)
            };
            let effects = g.model.apply(ResultInput::PostError {
                peer: supplier,
                height: item.point.height,
                rejected,
            })?;
            for (item, data) in remaining {
                g.payloads
                    .insert(item.got.ok_or(Error::Stale)?.ticket, data);
            }
            if let Some(m) = g.members.get_mut(&supplier) {
                m.failed = Some(error.clone());
            }
            let suspects: Vec<_> = effects
                .into_iter()
                .filter_map(|effect| match effect {
                    coordination::Effect::Suspect(peer) => {
                        g.members.get(&peer).map(|m| m.client.clone())
                    }
                    _ => None,
                })
                .collect();
            if rejected {
                g.failed = Some(error);
            }
            Self::release(g, lease);
            // Native mark_workers_as_suspect emits each completion before
            // check_is_syncing emits the resulting task-state transition.
            // The state is already updated under this book's mutex, so a
            // required consumer observes the post-callback progress.
            for client in &suspects {
                self.done(
                    client.peer(),
                    client.generation().clone(),
                    lifecycle::DoneReason::Suspect,
                );
            }
            self.lifecycle_changed();
            Ok((suspects, check))
        } else {
            g.failed = Some(error);
            for m in g.members.values() {
                if m.lease.is_some() {
                    m.client.shutdown();
                }
            }
            Self::release(g, lease);
            Ok((vec![], PoolCheck::default()))
        }
    }
    pub fn forwarded(&mut self, lease: &Lease, selected: Point) -> Result<(), Error> {
        let g = self.check(lease)?;
        if !matches!(g.members[&lease.peer].lease, Some((_, Kind::Forward))) {
            return Err(Error::Stale);
        }
        g.selected = Some(selected);
        // A peer advertising a higher target can join while this fetch is
        // in flight. Only the worker that fetched its own tail is done.
        let member = g.members.get_mut(&lease.peer).expect("member");
        member.tail = Tail::Finished;
        member.sync_height = None;
        Self::release(g, lease);
        Ok(())
    }
}
