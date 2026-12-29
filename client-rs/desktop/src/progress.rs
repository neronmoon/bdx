//! How far a search is. It reads the index in waves and how many it needs is not known ahead, so every wave fills a
//! part of what is left of the bar: it never goes back and is full only when the results are there.

use std::time::{Duration, Instant};

/// Time between two frames of the bar.
pub const FRAME: Duration = Duration::from_millis(30);
/// The full bar stays this long, or a fast search would only blink.
const STAY: Duration = Duration::from_millis(250);
/// Part of the rest that one wave fills.
const WAVE: f32 = 0.6;

pub struct Progress { pub shown: f32, goal: f32, from: f32, asked: usize, read: usize, end: Option<Instant>, start: (usize, usize), now: (usize, usize), t0: Instant }

impl Progress {
    /// `asked`, `read`: the counters before the search.
    pub fn new((asked, read): (usize, usize)) -> Progress { Progress { shown: 0.03, goal: 0.08, from: 0.08, asked, read, end: None, start: (asked, read), now: (asked, read), t0: Instant::now() } }

    /// Index requests of this search: answered, sent.
    pub fn requests(&self) -> (usize, usize) {
        let all = self.now.0 - self.start.0;
        // some of an earlier search may have been under way at the start
        (all.saturating_sub(self.now.0.saturating_sub(self.now.1)), all)
    }

    /// "34 of 52 requests, 1.2 s"
    pub fn says(&self) -> String {
        let (done, all) = self.requests();
        if all == 0 { "searching".into() } else { format!("{done} of {all} requests, {:.1} s", self.t0.elapsed().as_secs_f64()) }
    }

    /// The next frame; false when the bar is to go.
    pub fn step(&mut self, (asked, read): (usize, usize), busy: bool) -> bool {
        self.now = (asked, read);
        if busy {
            self.end = None;
            if asked > self.asked {
                let part = read.saturating_sub(self.read) as f32 / (asked - self.asked) as f32;
                self.goal = self.goal.max(self.from + (1.0 - self.from) * WAVE * part.min(1.0));
                if read >= asked { (self.from, self.asked, self.read) = (self.goal, asked, read); }
            }
            self.shown += (self.goal - self.shown) * 0.35;
            return true;
        }
        self.shown = 1.0;
        self.end.get_or_insert_with(Instant::now).elapsed() < STAY
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bar_only_grows() {
        let mut p = Progress::new((100, 100));
        let mut last = p.shown;
        // two waves; the second is asked for in two steps
        for r in [(100, 100), (140, 100), (140, 120), (140, 140), (150, 140), (170, 145), (170, 170), (170, 170)] {
            for _ in 0..5 { assert!(p.step(r, true)); assert_eq!(p.requests(), (r.1 - 100, r.0 - 100)); assert!(p.shown >= last && p.shown < 1.0); last = p.shown; }
        }
        assert!(p.shown > 0.7, "{}", p.shown);
        assert!(p.step((170, 170), false));
        assert_eq!(p.shown, 1.0);
        std::thread::sleep(STAY);
        assert!(!p.step((170, 170), false));
    }
}
