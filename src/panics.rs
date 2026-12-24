//! Threads that panicked, for `status`.
//!
//! A panic ends its thread and nothing else, so an engine can go on answering
//! while part of it is gone.

use std::panic::PanicHookInfo;
use std::sync::Mutex;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Panics {
    count: u64,
    first: String,
}

static PANICS: Mutex<Panics> = Mutex::new(Panics {
    count: 0,
    first: String::new(),
});

/// Keep count of the panics of this process, on top of what is printed anyway.
pub fn install_hook() {
    let print = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        record(&PANICS, info);
        print(info);
    }));
}

/// How many threads panicked, and where the first one did. `None` = none.
pub fn summary() -> Option<String> {
    summary_of(&PANICS)
}

/// Runs its function if the thread that holds it panics. Create it first in the
/// thread, so that everything the thread held is released by then.
pub struct OnPanic<F: Fn(String)>(pub F);

impl<F: Fn(String)> Drop for OnPanic<F> {
    fn drop(&mut self) {
        let thread = std::thread::current();
        if std::thread::panicking() {
            (self.0)(format!("thread {} panicked", thread.name().unwrap_or("unnamed")));
        }
    }
}

fn record(panics: &Mutex<Panics>, info: &PanicHookInfo<'_>) {
    let thread = std::thread::current();
    let message = info.payload_as_str().unwrap_or("no message");
    let place = info.location().map_or(String::new(), |at| format!(" at {at}"));
    let mut panics = panics.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    panics.count += 1;
    if panics.count == 1 {
        let name = thread.name().unwrap_or("unnamed");
        panics.first = format!("{name}{place}: {message}");
    }
}

fn summary_of(panics: &Mutex<Panics>) -> Option<String> {
    let panics = panics.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    (panics.count > 0).then(|| format!("{} (first: {})", panics.count, panics.first))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_panic_is_described_and_all_are_counted() {
        static SEEN: Mutex<Panics> = Mutex::new(Panics {
            count: 0,
            first: String::new(),
        });
        assert_eq!(summary_of(&SEEN), None);
        // The hook is one per process: pass on what other tests panic with.
        let before = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let thread = std::thread::current();
            match thread.name() {
                Some("doomed-1" | "doomed-2") => record(&SEEN, info),
                _ => before(info),
            }
        }));
        for (name, message) in [("doomed-1", "out of luck"), ("doomed-2", "me too")] {
            let thread = std::thread::Builder::new().name(name.into());
            let ended = thread.spawn(move || panic!("{message}")).unwrap().join();
            assert!(ended.is_err());
        }
        let summary = summary_of(&SEEN).unwrap();
        assert!(summary.starts_with("2 (first: doomed-1 at src/panics.rs:"), "{summary}");
        assert!(summary.ends_with(": out of luck)"), "{summary}");
    }
}
