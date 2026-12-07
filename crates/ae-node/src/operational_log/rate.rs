// Lager a119ed7 src/lager_util.erl:515: HWM is a message rate, not queue size.
// Rust uses explicit calendar-second buckets; OTP mailbox flushing and timer
// ordering are intentionally not reproduced by this owned operational stream.
#[derive(Default)]
pub(super) struct Rate {
    second: Option<u64>,
    count: u64,
    dropped: u64,
}
impl Rate {
    pub fn expire(&mut self, second: u64, force: bool) -> u64 {
        if force || self.second != Some(second) {
            self.second = Some(second);
            self.count = 0;
            std::mem::take(&mut self.dropped)
        } else {
            0
        }
    }
    pub fn admit(&mut self, limit: Option<u64>) -> bool {
        let Some(limit) = limit else {
            return true;
        };
        if self.count < limit {
            self.count += 1;
            true
        } else {
            self.dropped = self.dropped.saturating_add(1);
            false
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rate_is_per_second_and_reports_exact_drops_at_rollover_or_close() {
        let mut rate = Rate::default();
        assert_eq!(rate.expire(100, false), 0);
        for _ in 0..50 {
            assert!(rate.admit(Some(50)));
        }
        for _ in 0..3 {
            assert!(!rate.admit(Some(50)));
        }
        assert_eq!(rate.expire(100, false), 0);
        assert_eq!(rate.expire(101, false), 3);
        assert!(rate.admit(Some(50)));
        // Live threshold changes keep the current bucket rather than granting
        // an accidental new burst. Console admission does not use this state.
        for _ in 1..51 {
            rate.admit(Some(50));
        }
        assert_eq!(rate.expire(101, true), 1);
        assert_eq!(rate.expire(101, true), 0);
        assert!(rate.admit(None));
    }
}
