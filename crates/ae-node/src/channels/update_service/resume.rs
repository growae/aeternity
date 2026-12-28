use super::*;

// A rejected consuming call still returns the exact live owner to its caller.
pub struct Failure {
    pub error: Error,
    pub handoff: Handoff,
}
impl std::fmt::Debug for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelResumeFailure")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}
enum Cause {
    Event,
    Operational(round::Error),
    Other(Reason),
}
impl Cause {
    fn split(reason: Reason) -> (Self, Option<funding::Event>) {
        match reason {
            Reason::Event(event) => (Self::Event, Some(event)),
            Reason::Operational { error, event } => (Self::Operational(error), event),
            reason => (Self::Other(reason), None),
        }
    }
    fn restore(self, event: Option<funding::Event>) -> Reason {
        match self {
            Self::Event => Reason::Event(event.expect("retained handoff event")),
            Self::Operational(error) => Reason::Operational { error, event },
            Self::Other(reason) => {
                debug_assert!(event.is_none());
                reason
            }
        }
    }
}
impl runtime::Handle {
    pub fn resume_channel_updates(
        &self,
        handoff: Handoff,
        config: Config,
    ) -> Result<Running, Box<Failure>> {
        let mut owner = Some(handoff);
        self.resume_channel_updates_retained(&mut owner, config)
            .map_err(|error| {
                Box::new(Failure {
                    error,
                    handoff: owner.expect("rejected handoff remains owned"),
                })
            })
    }
    pub fn resume_channel_updates_retained(
        &self,
        owner: &mut Option<Handoff>,
        config: Config,
    ) -> Result<Running, Error> {
        self.resume_channel_updates_with_delivery(owner, config, InbandDelivery::Standalone)
    }
    pub(in crate::channels) fn resume_channel_updates_with_delivery(
        &self,
        owner: &mut Option<Handoff>,
        mut config: Config,
        inband_delivery: InbandDelivery,
    ) -> Result<Running, Error> {
        let handoff = owner.as_ref().ok_or(Error::Configuration)?;
        config.updates = handoff.session.configuration();
        let Handoff {
            mut session,
            reason,
        } = owner.take().expect("checked handoff");
        let (cause, mut event) = Cause::split(reason);
        let had_event = event.is_some();
        if let Err(error) = session.prepend_event(&mut event) {
            *owner = Some(Handoff {
                session,
                reason: cause.restore(event),
            });
            return Err(Error::Round(Box::new(error)));
        }
        let mut session = Some(session);
        match self.start_update_session_retained(&mut session, config, inband_delivery) {
            Ok(running) => Ok(running),
            Err(error) => {
                let mut session = session.expect("start failure preserves session");
                // Start admission neither runs callbacks nor changes the inbox
                // before taking ownership. Undo only our inserted front event.
                let event = had_event.then(|| session.take_prepended_event());
                *owner = Some(Handoff {
                    session,
                    reason: cause.restore(event),
                });
                Err(error)
            }
        }
    }
}
