//! A teams page in the phone webview can get stuck: it still answers devtools, but its
//! timers never fire and its fetches never end. Teams can not renew its tokens then and
//! a image upload in the page hangs. Measured on the phone (page hidden, screen on or
//! off); a reload of the page brings it back. So a page that misses the timer probe
//! twice in a row gets a reload.

use std::collections::HashMap;
use std::time::{Duration, Instant};

/// How often every teams page gets the probe.
pub(crate) const PROBE_EVERY: Duration = Duration::from_secs(60);
/// A probe answered later than this counts as missed. A hidden page that works answered
/// in about 10 s, timers in it run throttled. Must stay under the 30 s call timeout of
/// the shim, else that one ends first and it looks like a error in stead of a miss.
pub(crate) const PROBE_WAIT: Duration = Duration::from_secs(20);
/// Misses in a row before the reload: one slow answer is no stuck page yet.
const MISSES_FOR_RELOAD: u8 = 2;
/// After a reload the page gets this long before the next probe, teams loads first.
const AFTER_RELOAD: Duration = Duration::from_secs(3 * 60);

/// A timer of 0 ms: in a stuck page it never fires, in a working one it does.
pub(crate) const PROBE: &str = "new Promise((done) => setTimeout(() => done(1), 0))";

#[derive(Debug, Default)]
struct PageState {
    misses: u8,
    quiet_until: Option<Instant>,
}

/// The probe results per page target.
#[derive(Debug, Default)]
pub(crate) struct Stuck {
    pages: HashMap<String, PageState>,
}

impl Stuck {
    /// Whether `target` gets a probe now: not shortly after its reload.
    pub(crate) fn due(&self, target: &str, now: Instant) -> bool {
        self.pages
            .get(target)
            .and_then(|page| page.quiet_until)
            .is_none_or(|until| now >= until)
    }

    /// The probe answered: the page works.
    pub(crate) fn answered(&mut self, target: &str) {
        self.pages.remove(target);
    }

    /// The probe was missed; true when the page should be reloaded now.
    pub(crate) fn missed(&mut self, target: &str, now: Instant) -> bool {
        let page = self.pages.entry(target.to_owned()).or_default();
        page.misses = page.misses.saturating_add(1);
        if page.misses < MISSES_FOR_RELOAD {
            return false;
        }
        page.misses = 0;
        page.quiet_until = Some(now + AFTER_RELOAD);
        true
    }

    /// Pages that are gone are forgotten, the map does not grow.
    pub(crate) fn keep_only(&mut self, targets: &[String]) {
        self.pages.retain(|target, _| targets.contains(target));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_is_reloaded_only_after_two_misses_in_a_row() {
        let now = Instant::now();
        let mut stuck = Stuck::default();
        assert!(!stuck.missed("a", now));
        assert!(stuck.missed("a", now));
        // one miss after an answer is no reload
        let mut stuck = Stuck::default();
        assert!(!stuck.missed("a", now));
        stuck.answered("a");
        assert!(!stuck.missed("a", now));
    }

    #[test]
    fn a_reloaded_page_gets_time_before_the_next_probe() {
        let now = Instant::now();
        let mut stuck = Stuck::default();
        assert!(stuck.due("a", now));
        stuck.missed("a", now);
        assert!(stuck.missed("a", now));
        assert!(!stuck.due("a", now + Duration::from_secs(60)));
        assert!(stuck.due("a", now + AFTER_RELOAD));
        // other pages are not held back
        assert!(stuck.due("b", now));
    }

    #[test]
    fn gone_pages_are_forgotten() {
        let now = Instant::now();
        let mut stuck = Stuck::default();
        stuck.missed("a", now);
        stuck.missed("b", now);
        stuck.keep_only(&["b".to_owned()]);
        // a starts over, b keeps its miss
        assert!(!stuck.missed("a", now));
        assert!(stuck.missed("b", now));
    }
}
