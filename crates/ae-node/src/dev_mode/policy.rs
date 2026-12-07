use super::{Error, Settings};
use ae_chain::publication::Kind;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Default)]
struct Timer {
    armed: Option<Instant>,
    delivered: u64,
}
impl Timer {
    fn deliver(&mut self, now: Instant) -> Result<(), Error> {
        if self.armed.is_some_and(|at| at <= now) {
            self.armed = None;
            self.delivered = self.delivered.checked_add(1).ok_or(Error::Capacity)?;
        }
        Ok(())
    }
    fn restart(&mut self, seconds: u64, now: Instant) -> Result<(), Error> {
        // Erlang cancellation cannot erase an already delivered mailbox tick.
        self.deliver(now)?;
        if seconds != 0 {
            self.armed = Some(
                now.checked_add(Duration::from_secs(seconds))
                    .ok_or(Error::Capacity)?,
            );
        }
        // The native zero clause keeps an existing timer reference unchanged.
        Ok(())
    }
}
pub(super) struct Policy {
    pub settings: Settings,
    key: Timer,
    micro: Timer,
    key_first: bool,
}
impl Policy {
    pub fn new(settings: Settings) -> Self {
        Self {
            settings,
            key: Timer::default(),
            micro: Timer::default(),
            key_first: true,
        }
    }
    pub fn deliver(&mut self, now: Instant) -> Result<(), Error> {
        self.key.deliver(now)?;
        self.micro.deliver(now)
    }
    pub fn top(&mut self, kind: Kind, now: Instant) -> Result<(), Error> {
        match kind {
            Kind::Key => self.key.restart(self.settings.keyblock_interval, now),
            Kind::Micro => self.micro.restart(self.settings.microblock_interval, now),
        }
    }
    pub fn interval(&mut self, kind: Kind, seconds: u64, now: Instant) -> Result<(), Error> {
        let mut candidate = self.settings;
        match kind {
            Kind::Key => candidate.keyblock_interval = seconds,
            Kind::Micro => candidate.microblock_interval = seconds,
        }
        candidate.validate(now).map_err(Error::Configuration)?;
        self.settings = candidate;
        self.top(kind, now)
    }
    pub fn auto(&mut self, enabled: bool) -> bool {
        let inspect = enabled && !self.settings.auto_emit_microblocks;
        self.settings.auto_emit_microblocks = enabled;
        inspect
    }
    pub fn tick(&mut self) -> Option<Kind> {
        let kinds = if self.key_first {
            [Kind::Key, Kind::Micro]
        } else {
            [Kind::Micro, Kind::Key]
        };
        for kind in kinds {
            let timer = match kind {
                Kind::Key => &mut self.key,
                Kind::Micro => &mut self.micro,
            };
            if timer.delivered != 0 {
                timer.delivered -= 1;
                self.key_first = kind != Kind::Key;
                return Some(kind);
            }
        }
        None
    }
    pub fn deadlines(&self) -> (Option<Instant>, Option<Instant>) {
        (self.key.armed, self.micro.armed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_matching_top_changes_arm_independent_timers() {
        let now = Instant::now();
        let mut p = Policy::new(Settings {
            keyblock_interval: 3,
            microblock_interval: 7,
            auto_emit_microblocks: false,
        });
        p.deliver(now + Duration::from_secs(100)).unwrap();
        assert_eq!(p.tick(), None);
        p.top(Kind::Key, now).unwrap();
        p.top(Kind::Micro, now + Duration::from_secs(1)).unwrap();
        assert_eq!(
            p.deadlines(),
            (
                Some(now + Duration::from_secs(3)),
                Some(now + Duration::from_secs(8))
            )
        );
        p.deliver(now + Duration::from_secs(3)).unwrap();
        assert_eq!(p.tick(), Some(Kind::Key));
        assert_eq!(p.tick(), None);
        assert_eq!(p.deadlines().0, None);
        p.top(Kind::Key, now + Duration::from_secs(4)).unwrap();
        assert_eq!(p.deadlines().0, Some(now + Duration::from_secs(7)));
    }
    #[test]
    fn zero_keeps_an_armed_tick_and_cancellation_keeps_a_delivered_tick() {
        let now = Instant::now();
        let mut p = Policy::new(Settings::default());
        p.interval(Kind::Key, 3, now).unwrap();
        p.interval(Kind::Key, 0, now + Duration::from_secs(1))
            .unwrap();
        p.deliver(now + Duration::from_secs(3)).unwrap();
        assert_eq!(p.tick(), Some(Kind::Key));
        p.top(Kind::Key, now + Duration::from_secs(3)).unwrap();
        assert_eq!(p.deadlines().0, None);
        p.interval(Kind::Micro, 2, now).unwrap();
        p.interval(Kind::Micro, 10, now + Duration::from_secs(2))
            .unwrap();
        assert_eq!(p.tick(), Some(Kind::Micro));
        assert_eq!(p.deadlines().1, Some(now + Duration::from_secs(12)));
    }
    #[test]
    fn only_false_to_true_requests_an_existing_pool_peek() {
        let mut p = Policy::new(Settings {
            auto_emit_microblocks: true,
            ..Default::default()
        });
        assert!(!p.auto(true));
        assert!(!p.auto(false));
        assert!(p.auto(true));
        assert!(!p.auto(true));
    }
}
