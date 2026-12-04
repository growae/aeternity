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
            });
        }
        let publication = progress.publication.as_mut().expect("retained publication");
        self.publication(publication).await?;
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
}
