use super::*;

impl Database {
    // Called under the exclusive repair writer. Read at most eight current
    // target descriptors, their pending indices and the one bounded cursor,
    // plus the cursor owner/first pending descriptor for consistency.
    // Retired/cancelled rows are cleanup-only captures, never reactivated.
    #[cfg(test)]
    pub(crate) fn repair_gc(
        &self,
        prior: &State,
        target: Hash256,
        before: &repo::Roots,
        after: &repo::Roots,
        contents: &repo::Writes,
        byte_limit: usize,
    ) -> Result<(State, repo::Writes), Error> {
        self.repair_gc_with_proof(
            prior,
            target,
            before,
            after,
            contents,
            super::super::repair_proof::Context {
                source: &self.db.snapshot(),
                byte_limit,
                limits: Default::default(),
            },
        )
    }
    pub(crate) fn repair_gc_with_proof(
        &self,
        prior: &State,
        target: Hash256,
        before: &repo::Roots,
        after: &repo::Roots,
        contents: &repo::Writes,
        proof: super::super::repair_proof::Context<'_, '_>,
    ) -> Result<(State, repo::Writes), Error> {
        let byte_limit = proof.byte_limit;
        State::decode(&prior.encode())?;
        let raw_cursor = bounded(
            &self.db,
            repo::GC_SCAN_CURSOR,
            byte_limit.min(1 + KEY_BYTES + 32 + MAX_CURSOR),
        )?;
        let cursor = raw_cursor
            .as_deref()
            .map(|raw| cursor_record(raw, prior.epoch))
            .transpose()?;
        if cursor.is_some()
            && (prior.phase == Phase::Cancelled
                || prior.scans.as_ref().is_none_or(|s| s.pending == 0))
        {
            return Err(Error::Corrupt("GC orphaned scan cursor"));
        }
        // Also validates a cursor belonging to a different target, or the
        // first pending descriptor when no traversal cursor exists.
        if prior.phase != Phase::Cancelled {
            load_work(&self.db, prior)?;
        }
        let mut requires_proof = false;
        if prior.active() && prior.pending != 0 {
            let retained = after.array();
            for (old, new) in before.array().into_iter().zip(retained) {
                let Some(old) =
                    old.filter(|root| Some(*root) != new && !retained.contains(&Some(*root)))
                else {
                    continue;
                };
                let mark =
                    super::super::marker(bounded(&self.db, &repo::key(repo::GC_MARKS, old.0), 1)?)?;
                if mark.is_some() {
                    // Preserve all queued ancestry. Acceptance requires a full
                    // bounded postimage frontier proof, never deletion authority.
                    requires_proof = true;
                }
                let queued = bounded(&self.db, &repo::key(repo::GC_PENDING, old.0), 0)?.is_some();
                if !matches!((mark, queued), (None | Some(1), false) | (Some(0), true)) {
                    return Err(Error::Corrupt("GC repair obsolete root queue"));
                }
            }
        }
        let mut next = prior.clone();
        let mut writes = repo::Writes::new();
        if prior.phase != Phase::Cancelled
            && let Some(scans) = &mut next.scans
        {
            for (tree, (old, new)) in before.array().into_iter().zip(after.array()).enumerate() {
                if !scans.selection.contains(tree) {
                    continue;
                }
                let key = scope_key(prior.epoch, target, tree);
                let pending = pending_key(&key);
                let raw = bounded(&self.db, &key, 34)?;
                let index = bounded(&self.db, &pending, 0)?;
                let Some(raw) = raw else {
                    if index.is_some() {
                        return Err(Error::Corrupt("GC orphaned target scope index"));
                    }
                    // An absent sibling/disabled-period descriptor is not
                    // new work accepted by a repair operation.
                    continue;
                };
                let scope = Scope::decode(&raw)?;
                if match scope.disposition {
                    Disposition::Done => index.is_some(),
                    _ => index.as_deref() != Some(&[]),
                } {
                    return Err(Error::Corrupt("GC repair pending binding"));
                }
                let owns_cursor = cursor.as_ref().is_some_and(|(owner, _, _)| owner == &key);
                if scope.disposition == Disposition::Renewal && !owns_cursor {
                    return Err(Error::Corrupt("GC repair renewal cursor"));
                }
                if scope.root != old && scope.root != new {
                    return Err(Error::Corrupt("GC repair unrelated root"));
                }
                if scope.root == new {
                    continue;
                }
                if scans.pending == 0 && scans.completed_wave == scans.wave {
                    scans.wave = scans.wave.checked_add(1).ok_or(Error::ResourceLimit)?;
                }
                if scope.disposition == Disposition::Done {
                    add(&mut scans.pending, 1)?;
                }
                let replacement = Scope {
                    root: new,
                    disposition: Disposition::Pending,
                }
                .encode();
                checked_sub(&mut scans.bytes, raw.len())?;
                add(&mut scans.bytes, replacement.len())?;
                writes.insert(key, Some(replacement));
                writes.insert(pending, Some(vec![]));
                if owns_cursor {
                    // Never erase a different scope's traversal. The old
                    // exact-root prefix cannot certify this replacement.
                    writes.insert(repo::GC_SCAN_CURSOR.to_vec(), None);
                }
            }
        }
        // Active physical collection must see repaired content before it can
        // resume sweeping, even when the record cursor passed this target.
        super::super::protect_writes(&self.db, &mut next, &mut writes, contents)?;
        if next != *prior || !writes.is_empty() {
            let raw = next.encode();
            State::decode(&raw)?;
            writes.insert(repo::GC_STATE.to_vec(), Some(raw));
        }
        contents
            .iter()
            .chain(writes.iter())
            .try_fold(0usize, |used, (key, value)| {
                used.checked_add(key.len())
                    .and_then(|n| n.checked_add(value.as_ref().map_or(0, Vec::len)))
                    .filter(|n| *n <= byte_limit)
                    .ok_or(Error::ResourceLimit)
            })?;
        if requires_proof {
            proof.verify(prior, &next, contents, &writes)?;
        }
        Ok((next, writes))
    }
}
