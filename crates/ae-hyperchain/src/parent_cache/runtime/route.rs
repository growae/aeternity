use super::*;

// Only the owner publishes generations. Callers capture a fixed client before
// starting an operation; changing this route cannot redirect accepted calls.
#[derive(Clone, Default)]
pub struct Route(Arc<Mutex<Option<Client>>>);
impl Route {
    pub fn new(client: Client) -> Self {
        Self(Arc::new(Mutex::new(Some(client))))
    }
    pub fn current(&self) -> Option<Client> {
        self.0.lock().expect("parent cache route").clone()
    }
    pub fn replace(&self, client: Option<Client>) {
        *self.0.lock().expect("parent cache route") = client;
    }
}
impl connector::Sink for Route {
    fn post(&mut self, block: &ParentBlock) -> Result<(), connector::SinkError> {
        // Native casts to an absent cache are discarded. An already accepted
        // fetch may post to the currently registered cache when it completes.
        match self.current() {
            Some(client) => PostSink(client).post(block),
            None => Ok(()),
        }
    }
    fn post_top(
        &mut self,
        previous: Option<&ParentBlock>,
        block: &ParentBlock,
    ) -> Result<(), connector::SinkError> {
        let Some(client) = self.current() else {
            return Ok(());
        };
        // A sparse height cache cannot prove ancestry across a skipped
        // poll. Revalidate on demand unless the new tip is the same key or
        // a direct extension. Query replies never take this path.
        let reset_branch = previous.is_some_and(|old| {
            if block.height == old.height {
                block.hash != old.hash
            } else {
                block.height != old.height.add(&1.into())
                    || block.previous_hash.as_ref() != Some(&old.hash)
            }
        });
        PostSink(client).deliver(block, reset_branch)
    }
}
