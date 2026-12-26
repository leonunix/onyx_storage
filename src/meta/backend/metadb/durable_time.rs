use std::collections::VecDeque;
use std::time::Instant;

/// Up to when metadb is known to be durable: everything that had been applied by then
/// survives a crash.
#[derive(Default)]
pub(super) struct DurableTime {
    /// When a group was still open, for each that was not durable yet. Ascending.
    open: VecDeque<(Instant, u64)>,
    durable: Option<Instant>,
}

impl DurableTime {
    /// `now` has to be read before the two groups are.
    pub(super) fn update(&mut self, now: Instant, open: u64, durable: u64) -> Option<Instant> {
        match self.open.back_mut() {
            Some((_, group)) if *group > open => {} // An update that was overtaken.
            Some((at, group)) if *group == open => *at = now.max(*at),
            _ => self.open.push_back((now, open)),
        }
        while self.open.front().is_some_and(|(_, group)| *group <= durable) {
            self.durable = self.open.pop_front().map(|(at, _)| at).max(self.durable);
        }
        self.durable
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_moment_is_durable_with_the_group_that_was_open_then() {
        let start = Instant::now();
        let at = |s| start + Duration::from_secs(s);
        let mut time = DurableTime::default();
        assert_eq!(time.update(at(1), 5, 4), None);
        assert_eq!(time.update(at(2), 5, 4), None);
        // Group 5 is closed and on its way.
        assert_eq!(time.update(at(3), 6, 4), None);
        assert_eq!(time.update(at(4), 6, 5), Some(at(2)));
        assert_eq!(time.update(at(5), 7, 5), Some(at(2)));
        // Two at once, and nobody looked while 8 was open.
        assert_eq!(time.update(at(9), 9, 8), Some(at(5)));
        assert_eq!(time.update(at(10), 10, 9), Some(at(9)));
        assert!(time.open.len() <= 1);
        // Another thread that read the groups earlier.
        assert_eq!(time.update(at(8), 9, 8), Some(at(9)));
        assert_eq!(time.update(at(11), 10, 10), Some(at(11)));
    }
}
