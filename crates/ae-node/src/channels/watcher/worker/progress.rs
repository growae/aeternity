use super::*;

#[derive(Default)]
pub(super) struct Progress {
    pub command: Option<(Command, u64)>,
    pub publication: Option<Publication>,
    pub reset: bool,
}
pub(super) struct Publication {
    pub payload: Arc<Payload>,
    pub cursor: events::Cursor,
    pub closed: bool,
    pub effect: usize,
    pub top: Option<scheduling::Pass>,
    resolved: bool,
}
impl Worker {
    pub(super) async fn step(&mut self, progress: &mut Progress) -> Result<bool, Error> {
        if progress.publication.is_none() {
            let mut batch = self.source.after(&self.cursor, 1).map_err(Error::Source)?;
            let Some(payload) = batch.records.pop() else {
                return if batch.closed {
                    Err(Error::Unavailable)
                } else {
                    Ok(false)
                };
            };
            progress.publication = Some(Publication {
                payload,
                cursor: batch.cursor,
                closed: batch.closed,
                effect: 0,
                top: None,
                resolved: false,
            });
        }
        let publication = progress.publication.as_mut().expect("retained publication");
        if !publication.resolved {
            match self.publication(publication).await {
                Ok(()) => publication.resolved = true,
                Err(Error::Request(
                    error @ ae_chain::channel::closing::Error::InvalidUnlockStatus(_),
                )) => {
                    let channel = publication
                        .top
                        .as_ref()
                        .expect("failed request pass")
                        .channel();
                    self.interrupted(
                        publication.payload.change().revision,
                        channel,
                        error.clone(),
                    )?;
                    // Native case_clause has consumed this callback. The failed
                    // request stays in the table with its due row removed; all
                    // later requests/deadlines remain owned for a future top.
                    // An explicit client interruption distinguishes this from
                    // successful completion of all effects in the publication.
                    publication.resolved = true;
                    if !self.parent.information.channel_services.restart_worker() {
                        return Err(Error::Request(error));
                    }
                    self.reset_volatile();
                }
                Err(error) => return Err(error),
            }
        }
        #[cfg(test)]
        self.probe(tests::Point::BeforeCommit).await;
        self.position = Status {
            revision: publication.payload.change().revision,
            tip: Some(publication.payload.change().new_tip),
        };
        self.cursor = publication.cursor.clone();
        let closed = publication.closed;
        progress.publication = None;
        if closed {
            Err(Error::Unavailable)
        } else {
            Ok(true)
        }
    }
    fn interrupted(
        &self,
        revision: u64,
        channel: [u8; 32],
        error: ae_chain::channel::closing::Error,
    ) -> Result<(), Error> {
        for slot in self
            .clients
            .values()
            .filter(|s| !s.subscriptions.is_empty())
        {
            let previous = slot.interruptions.borrow().clone();
            let failures = previous
                .as_ref()
                .map_or(Some(1), |p| p.failures.checked_add(1))
                .ok_or(Error::Capacity)?;
            slot.interruptions.send_replace(Some(Arc::new(Interruption {
                first_revision: previous.as_ref().map_or(revision, |p| p.first_revision),
                last_revision: revision,
                failures,
                channel,
                error: error.clone(),
            })));
        }
        Ok(())
    }
}
