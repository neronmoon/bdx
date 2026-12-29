//! What the user allows, and may change while the node works.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Bytes a second that go out to others. Small answers go at once and are paid for by the large ones after them.
pub struct Meter {
    /// 0: as much as it can.
    pub rate: AtomicU64,
    /// Neighbours at home are counted too; only for tests.
    pub all: AtomicBool,
    /// When everything sent so far is paid for.
    free: Mutex<Instant>,
}

/// Whoever would wait longer is sent to another node.
const LONGEST: Duration = Duration::from_secs(8);

impl Meter {
    pub fn new(rate: u64) -> Meter { Meter { rate: AtomicU64::new(rate), all: Default::default(), free: Mutex::new(Instant::now()) } }

    pub fn sent(&self, bytes: usize) {
        let r = self.rate.load(Relaxed);
        if r == 0 { return; }
        let mut f = self.free.lock().unwrap();
        *f = (*f).max(Instant::now()) + Duration::from_secs_f64(bytes as f64 / r as f64);
    }

    /// How long a large answer waits, None: too long.
    pub fn wait(&self) -> Option<Duration> {
        if self.rate.load(Relaxed) == 0 { return Some(Duration::ZERO); }
        Some(self.free.lock().unwrap().saturating_duration_since(Instant::now())).filter(|w| *w <= LONGEST)
    }

    /// The largest answer: a few seconds of the rate, so that others get their turn.
    pub fn most(&self) -> usize { match self.rate.load(Relaxed) { 0 => 8 << 20, r => (r as usize * 4).clamp(64 << 10, 8 << 20) } }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pays_later() {
        let m = Meter::new(100_000);
        assert_eq!((m.wait(), m.most()), (Some(Duration::ZERO), 400_000));
        m.sent(400_000);
        let w = m.wait().unwrap().as_secs_f64();
        assert!((3.5..=4.0).contains(&w), "{w}");
        m.sent(600_000);
        assert_eq!(m.wait(), None);
        m.rate.store(0, Relaxed);
        assert_eq!((m.wait(), m.most()), (Some(Duration::ZERO), 8 << 20));
    }
}
