//! The engine's log output: standard output, `RUST_LOG` as the filter.
//!
//! Two things a log must not do to a storage engine: fill the disk it is on,
//! and stop the engine when it did. Both happened in a test run once. An
//! allocation that could not succeed was logged at every retry, 49 GB in half an
//! hour. With the disk full, `tracing-subscriber` reported each failed write
//! with `eprintln!`, which panics when standard error is on the same disk, and
//! every flusher thread that had something to log ended.

use std::fmt;
use std::time::Instant;

use dashmap::DashMap;
use tracing::callsite::Identifier;
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::fmt::format::{Format, Writer};
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::EnvFilter;

/// Messages one place in the code may log at once, and per second after that.
const BURST: f64 = 100.0;
const PER_SECOND: f64 = 10.0;

/// Install the process-wide log output.
pub fn init(filter: EnvFilter) {
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        // A message that cannot be written is lost, see above.
        .log_internal_errors(false)
        .event_format(RateLimited::new(Format::default()))
        .init();
}

/// Leaves out what one place in the code logs too often, and says how much that
/// was in front of its next message. DEBUG and TRACE are only on when somebody
/// asked for them and stay complete.
struct RateLimited<F> {
    inner: F,
    places: DashMap<Identifier, Budget>,
}

struct Budget {
    messages: f64,
    at: Instant,
    left_out: u64,
}

impl<F> RateLimited<F> {
    fn new(inner: F) -> Self {
        Self {
            inner,
            places: DashMap::new(),
        }
    }

    /// Whether `place` may log at `now`, and then how many of its messages were
    /// left out since the last one.
    fn admit(&self, place: Identifier, now: Instant) -> Option<u64> {
        let mut budget = self.places.entry(place).or_insert_with(|| Budget {
            messages: BURST,
            at: now,
            left_out: 0,
        });
        let since = now.saturating_duration_since(budget.at).as_secs_f64();
        budget.messages = (budget.messages + since * PER_SECOND).min(BURST);
        budget.at = budget.at.max(now);
        if budget.messages < 1.0 {
            budget.left_out += 1;
            return None;
        }
        budget.messages -= 1.0;
        Some(std::mem::take(&mut budget.left_out))
    }
}

impl<S, N, F> FormatEvent<S, N> for RateLimited<F>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
    F: FormatEvent<S, N>,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let meta = event.metadata();
        if *meta.level() <= Level::INFO {
            match self.admit(meta.callsite(), Instant::now()) {
                None => return Ok(()),
                Some(0) => {}
                Some(n) => writeln!(writer, "[{n} more messages like the next one left out]")?,
            }
        }
        self.inner.format_event(ctx, writer, event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// Collects the output, or fails every write.
    #[derive(Clone)]
    struct Output(Option<Arc<Mutex<Vec<u8>>>>);

    impl Write for Output {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            match &self.0 {
                Some(all) => all.lock().unwrap().extend_from_slice(data),
                None => return Err(io::Error::from_raw_os_error(libc::ENOSPC)),
            }
            Ok(data.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn log_to(output: Output, log: impl FnOnce()) {
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::new("debug"))
            .with_ansi(false)
            .log_internal_errors(false)
            .event_format(RateLimited::new(Format::default()))
            .with_writer(move || output.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, log);
    }

    #[test]
    fn a_flood_from_one_place_is_cut_and_the_others_stay_complete() {
        let all = Arc::new(Mutex::new(Vec::new()));
        log_to(Output(Some(all.clone())), || {
            for i in 0..5000 {
                tracing::error!(i, "no space");
                tracing::debug!(i, "asked for");
            }
            tracing::error!("something else");
        });
        let all = String::from_utf8(all.lock().unwrap().clone()).unwrap();
        let count = |what: &str| all.lines().filter(|line| line.contains(what)).count();
        // A slow machine may take seconds for the loop.
        assert!((100..500).contains(&count("no space")), "{}", count("no space"));
        assert_eq!(count("asked for"), 5000);
        assert_eq!(count("something else"), 1);
    }

    #[test]
    fn what_was_left_out_is_counted_and_the_budget_comes_back() {
        fn place() -> Identifier {
            static PLACE: tracing::callsite::DefaultCallsite =
                tracing::callsite::DefaultCallsite::new(&META);
            static META: tracing::Metadata<'static> = tracing::metadata! {
                name: "test",
                target: "test",
                level: Level::ERROR,
                fields: &[],
                callsite: &PLACE,
                kind: tracing::metadata::Kind::EVENT,
            };
            META.callsite()
        }
        let limit = RateLimited::new(());
        let start = Instant::now();
        let admitted = (0..1000).filter(|_| limit.admit(place(), start).is_some());
        assert_eq!(admitted.count(), 100);
        let later = |ms| start + Duration::from_millis(ms);
        assert_eq!(limit.admit(place(), later(80)), None);
        assert_eq!(limit.admit(place(), later(120)), Some(901));
        assert_eq!(limit.admit(place(), later(220)), Some(0));
        // A clock that seems to go back gives nothing away.
        assert_eq!(limit.admit(place(), later(0)), None);
        // After a quiet minute there is room for a burst again, but no more.
        let burst = (0..1000).filter(|_| limit.admit(place(), later(60_220)).is_some());
        assert_eq!(burst.count(), 100);
    }

    #[test]
    fn output_that_cannot_be_written_is_lost_and_nothing_else() {
        log_to(Output(None), || {
            for _ in 0..10 {
                tracing::error!("on a full disk");
            }
        });
    }
}
