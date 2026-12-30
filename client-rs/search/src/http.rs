//! Giving a search up, and how far one is.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;

pub use bdx_cdn::reads;

pub type Stop = Arc<AtomicBool>;
thread_local! { static STOP: std::cell::RefCell<Option<Stop>> = const { std::cell::RefCell::new(None) }; }

/// Runs `f`, a search that may be given up: once the flag is set, it fails.
pub fn stoppable<R>(s: Option<Stop>, f: impl FnOnce() -> R) -> R {
    let was = STOP.with(|x| x.replace(s));
    let r = f();
    STOP.with(|x| x.replace(was));
    r
}

pub(crate) fn current() -> Option<Stop> { STOP.with(|x| x.borrow().clone()) }
pub(crate) fn stopped() -> bool { current().is_some_and(|s| s.load(Relaxed)) }
