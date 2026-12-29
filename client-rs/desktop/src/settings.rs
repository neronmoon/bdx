//! What the user can choose. Every setting is a line in DEFS: a number the user writes, or one of a few answers. The page, the
//! file and the defaults follow from it.

use serde_json::{Map, Value};

pub struct Def {
    pub key: &'static str,
    /// The heading it stands under; settings of one group go one after another.
    pub group: &'static str,
    pub title: &'static str,
    pub about: &'static str,
    pub ask: Ask,
    /// The value until the user chooses.
    pub first: u64,
}

pub enum Ask {
    /// Label and value. The label is what the file keeps.
    Pick(&'static [(&'static str, u64)]),
    /// A number in a unit, not below `least`. With `zero` it can also be 0, or nothing, and this is what that means.
    Num { unit: Unit, least: u64, most: u64, zero: Option<&'static str> },
}

#[derive(Clone, Copy, PartialEq)]
pub enum Unit { Bytes, PerSecond, Time, Pixels, Count }

/// Where the slider of a time stops, in seconds.
pub const STOPS: [u64; 17] = [10, 20, 30, 45, 60, 90, 120, 180, 300, 420, 600, 900, 1200, 1800, 2400, 3000, 3600];

const ON: Ask = Ask::Pick(&[("On", 1), ("Off", 0)]);
const KB: u64 = 1 << 10;
const MB: u64 = 1 << 20;
const TB: u64 = 1 << 40;
const TIME: Ask = Ask::Num { unit: Unit::Time, least: 10, most: 24 * 3600, zero: None };
const fn size(least: u64) -> Ask { Ask::Num { unit: Unit::Bytes, least, most: 100 * TB, zero: None } }
const fn speed(zero: &'static str) -> Ask { Ask::Num { unit: Unit::PerSecond, least: 32 * KB, most: TB, zero: Some(zero) } }

pub const DEFS: &[Def] = &[
    Def { key: "theme", group: "Appearance", title: "Theme", about: "", ask: Ask::Pick(&[("System", 0), ("Light", 1), ("Dark", 2)]), first: 0 },
    Def { key: "rows", group: "Appearance", title: "Row height", about: "From 20 to 80 px.", ask: Ask::Num { unit: Unit::Pixels, least: 20, most: 80, zero: None }, first: 30 },
    Def { key: "typing", group: "Search", title: "Search while typing", about: "When off, a search starts with Enter.", ask: ON, first: 1 },
    // values are places in kind::KINDS
    Def { key: "kind", group: "Search", title: "File type to start with", about: "", ask: Ask::Pick(&[("All", 0), ("Video", 1), ("Audio", 2), ("Books", 3), ("Images", 4), ("Apps", 5), ("Archives", 6), ("Other", 7)]), first: 0 },
    Def { key: "recent", group: "Search", title: "Remember recent searches", about: "Turning it off clears the list.", ask: ON, first: 1 },
    Def { key: "at-once", group: "Downloads", title: "Downloads at once", about: "The others wait for their turn.", ask: Ask::Num { unit: Unit::Count, least: 1, most: 1000, zero: Some("No limit") }, first: 0 },
    Def { key: "down", group: "Downloads", title: "Download speed limit", about: "All torrents together, playing included.", ask: speed("No limit"), first: 0 },
    Def { key: "up", group: "Downloads", title: "Upload speed limit", about: "Only while something downloads. Peers give less to those who send nothing.", ask: speed("No upload"), first: MB },
    Def { key: "disk", group: "Downloads", title: "Keep free on the disk", about: "Downloads pause when less is left. At least 100 MB.", ask: size(100 * MB), first: 500 * MB },
    Def { key: "notify", group: "Downloads", title: "Notify when a download ends", about: "", ask: ON, first: 0 },
    Def { key: "whole", group: "Streaming", title: "Download while playing", about: "The buffer moves with the player: what is outside it is deleted.", ask: Ask::Pick(&[("Only the buffer", 0), ("The whole file", 1)]), first: 0 },
    Def { key: "ahead", group: "Streaming", title: "Keep ahead", about: "Downloaded in advance.", ask: TIME, first: 180 },
    Def { key: "behind", group: "Streaming", title: "Keep behind", about: "For going back.", ask: TIME, first: 60 },
    Def { key: "subs", group: "Subtitles", title: "Look for subtitles", about: "In the torrents of a film and of its other versions, when it is played or downloaded.", ask: Ask::Pick(&[("Off", 0), ("On", 1), ("On, and show them", 2)]), first: 1 },
    // values are places in subs::CHOICE, from 1
    Def { key: "sub-lang", group: "Subtitles", title: "Language", about: "Auto: Russian for files with Russian names, English for others.", ask: Ask::Pick(&[("Auto", 0), ("Russian", 1), ("English", 2), ("Ukrainian", 3), ("German", 4), ("French", 5), ("Spanish", 6)]), first: 0 },
];

const SIZES: [(&str, u64); 5] = [("TB", TB), ("GB", 1 << 30), ("MB", MB), ("KB", KB), ("B", 1)];

impl Unit {
    /// The number as it is written in the field: "1.5 GB", "700 MB/s", "30 px", "3".
    fn write(self, v: u64) -> String {
        match self {
            Unit::Count => v.to_string(),
            Unit::Pixels => format!("{v} px"),
            Unit::Time if v < 60 => format!("{v} s"),
            Unit::Time if v % 3600 == 0 => format!("{} h", v / 3600),
            Unit::Time if v % 60 == 0 && v < 3600 => format!("{} min", v / 60),
            Unit::Time => crate::play::clock(v as f64),
            Unit::Bytes | Unit::PerSecond => {
                let (name, of) = SIZES.into_iter().find(|s| v >= s.1).unwrap_or(("B", 1));
                let n = format!("{:.2}", v as f64 / of as f64);
                format!("{} {name}{}", n.trim_end_matches('0').trim_end_matches('.'), if self == Unit::PerSecond { "/s" } else { "" })
            }
        }
    }

    /// What the user wrote. A size without a unit is in megabytes, a time in minutes; the comma and Russian units are fine too.
    fn read(self, text: &str) -> Option<u64> {
        let t = text.trim().to_lowercase().replace(',', ".");
        if self == Unit::Time && t.contains(':') {
            // 1:30, 1:05:00
            return t.split(':').try_fold(0u64, |sum, x| Some(sum.checked_mul(60)? + x.parse::<u64>().ok()?));
        }
        let cut = t.find(|c: char| !c.is_ascii_digit() && c != '.').unwrap_or(t.len());
        let n: f64 = t[..cut].parse().ok()?;
        let unit = t[cut..].trim();
        let of = match self {
            Unit::Count if unit.is_empty() => 1,
            Unit::Pixels if matches!(unit, "" | "px") => 1,
            Unit::Time => match unit { "s" | "sec" | "с" | "сек" => 1, "" | "m" | "min" | "м" | "мин" => 60, "h" | "ч" => 3600, _ => return None },
            Unit::Bytes | Unit::PerSecond => {
                let unit = if self == Unit::PerSecond { unit.trim_end_matches("/s").trim_end_matches("/с").trim() } else { unit };
                match unit { "b" | "б" => 1, "k" | "kb" | "к" | "кб" => KB, "" | "m" | "mb" | "м" | "мб" => MB, "g" | "gb" | "г" | "гб" => 1 << 30, "t" | "tb" | "т" | "тб" => TB, _ => return None }
            }
            _ => return None,
        };
        Some((n * of as f64).round() as u64)
    }

    /// What stands after the number in the field, and how much one of it is. `read` takes a bare number the same way.
    pub fn name(self) -> (&'static str, u64) {
        match self { Unit::Bytes => ("MB", MB), Unit::PerSecond => ("MB/s", MB), Unit::Time => ("min", 60), Unit::Pixels => ("px", 1), Unit::Count => ("", 1) }
    }

    /// Can this stand in the field while it is being written: digits, and one point or comma where parts make sense.
    pub fn typing(self, text: &str) -> bool {
        let parts = !matches!(self, Unit::Pixels | Unit::Count);
        text.len() <= 9 && text.chars().all(|c| c.is_ascii_digit() || parts && matches!(c, '.' | ',')) && text.chars().filter(|c| !c.is_ascii_digit()).count() <= 1
    }
}

impl Def {
    /// The value as text, what the file keeps. Empty for the zero that has a meaning.
    pub fn text(&self, v: u64) -> String {
        match &self.ask {
            Ask::Pick(o) => o.iter().find(|o| o.1 == v).map_or("", |o| o.0).into(),
            Ask::Num { zero: Some(_), .. } if v == 0 => String::new(),
            Ask::Num { unit, .. } => unit.write(v),
        }
    }

    /// The bare number in the field, its unit stands beside it. Empty for the zero that has a meaning.
    pub fn number(&self, v: u64) -> String {
        match &self.ask {
            Ask::Num { zero: Some(_), .. } if v == 0 => String::new(),
            Ask::Num { unit, .. } => {
                let n = format!("{:.2}", v as f64 / unit.name().1 as f64);
                n.trim_end_matches('0').trim_end_matches('.').to_string()
            }
            Ask::Pick(_) => self.text(v),
        }
    }

    /// The value of a text; numbers out of bounds become the nearest that is allowed.
    pub fn value(&self, text: &str) -> Option<u64> {
        match &self.ask {
            Ask::Pick(o) => o.iter().find(|o| o.0 == text).map(|o| o.1),
            Ask::Num { zero: Some(z), .. } if text.trim().is_empty() || text.trim().eq_ignore_ascii_case(z) => Some(0),
            Ask::Num { unit, least, most, zero } => {
                let v = unit.read(text)?;
                if v == 0 && zero.is_some() { return Some(0); }
                // what is shown is what counts, so round the way it is shown
                unit.read(&unit.write(v.clamp(*least, *most)))
            }
        }
    }
}

#[derive(Clone, PartialEq, Debug)]
pub struct Settings { at: Vec<u64> }

impl Default for Settings { fn default() -> Settings { Settings { at: DEFS.iter().map(|d| d.first).collect() } } }

impl Settings {
    /// Unknown names and answers, say of another version, are passed over.
    pub fn load(v: &Value) -> Settings {
        let mut s = Settings::default();
        for (at, d) in s.at.iter_mut().zip(DEFS) { if let Some(x) = v[d.key].as_str().and_then(|t| d.value(t)) { *at = x; } }
        s
    }

    /// Only what differs from the defaults.
    pub fn save(&self) -> Value {
        Value::Object(self.at.iter().zip(DEFS).filter(|(v, d)| **v != d.first).map(|(v, d)| (d.key.to_string(), d.text(*v).into())).collect::<Map<_, _>>())
    }

    /// The value of the n-th setting.
    pub fn at(&self, n: usize) -> u64 { self.at[n] }
    pub fn set(&mut self, n: usize, v: u64) { self.at[n] = v; }

    pub fn get(&self, key: &str) -> u64 { self.at[DEFS.iter().position(|d| d.key == key).expect("a setting from DEFS")] }
    pub fn on(&self, key: &str) -> bool { self.get(key) != 0 }

    /// What mpv is started with. With a window the file is on the disk around the place mpv reads at, so mpv itself reads
    /// little in advance: that place stays close to what is on the screen.
    pub fn player(&self) -> Vec<String> {
        if self.on("whole") { return vec![]; }
        vec![format!("--demuxer-max-bytes={}", MPV_AHEAD), "--demuxer-max-back-bytes=16777216".into()]
    }

    /// How many bytes of a played file are kept behind and ahead of the place mpv reads at; None: all of it. `len`: seconds it
    /// plays, once the player knows. Until then a film is taken for two hours long, and a song is small enough to come whole.
    pub fn window(&self, size: u64, len: Option<f64>, video: bool) -> Option<(u64, u64)> {
        if self.on("whole") { return None; }
        let bytes = |key: &str| match len.filter(|l| *l > 1.0) {
            None if !video => size,
            l => (size as f64 / l.unwrap_or(7200.0) * self.get(key) as f64) as u64,
        };
        Some((bytes("behind") + MPV_AHEAD, bytes("ahead").max(MPV_AHEAD)))
    }
}

/// What mpv holds in advance, with a window.
const MPV_AHEAD: u64 = 32 * MB;

#[cfg(test)]
mod tests {
    use super::*;
    fn n(k: &str) -> usize { DEFS.iter().position(|d| d.key == k).unwrap() }

    #[test]
    fn choices_survive_a_restart() {
        let mut s = Settings::default();
        assert_eq!(s.save(), serde_json::json!({}));
        // an hour of 3600 MB: a megabyte a second
        assert_eq!(s.window(3600 * MB, Some(3600.0), true), Some((92 * MB, 180 * MB)));
        assert_eq!(s.window(7200 * MB, None, true), Some((92 * MB, 180 * MB)));
        assert_eq!(s.window(9 * MB, None, false), Some((41 * MB, 32 * MB)));
        s.set(n("whole"), 1);
        s.set(n("down"), 7 * MB);
        s.set(n("up"), 0);
        assert_eq!(Settings::load(&s.save()), s);
        assert_eq!((s.get("down"), s.window(MB, None, true), s.player().len()), (7 * MB, None, 0));
        assert_eq!(Settings::load(&serde_json::json!({"down": "fast", "gone": "On", "theme": "Pink"})), Settings::default());
        let Ask::Pick(kinds) = &DEFS[n("kind")].ask else { panic!() };
        assert!(kinds.iter().all(|o| crate::kind::KINDS[o.1 as usize].1 == o.0.to_lowercase()));
        assert_eq!(kinds.len(), crate::kind::KINDS.len());
    }

    #[test]
    fn numbers_are_read_as_people_write_them() {
        let v = |k: &str, t: &str| DEFS[n(k)].value(t);
        for (t, want) in [("700", 700 * MB), ("700 MB", 700 * MB), ("1.5gb", 1536 * MB), ("1,5 ГБ", 1536 * MB), (" 2 g ", 2048 * MB), ("5 MB", 100 * MB)] { assert_eq!(v("disk", t), Some(want), "{t}"); }
        for t in ["", "a lot", "5 miles", "-3 MB", "1.2.3"] { assert_eq!(v("disk", t), None, "{t}"); }
        for (t, want) in [("5", 300), ("90 s", 90), ("1:30", 90), ("2 мин", 120), ("1.5 h", 5400), ("1:05:00", 3900), ("1 s", 10)] { assert_eq!(v("ahead", t), Some(want), "{t}"); }
        assert_eq!((v("ahead", "500 MB"), v("ahead", "1:x")), (None, None));
        for t in STOPS { assert_eq!(v("ahead", &DEFS[n("ahead")].text(t)), Some(t)); }
        for t in STOPS { assert_eq!(v("ahead", &DEFS[n("ahead")].number(t)), Some(t)); }
        for (k, x, t) in [("disk", 500 * MB, "500"), ("ahead", 90, "1.5"), ("down", 512 * KB, "0.5"), ("down", 0, ""), ("rows", 30, "30")] { assert_eq!(DEFS[n(k)].number(x), t); }
        for (u, t, ok) in [(Unit::PerSecond, "1.5", true), (Unit::PerSecond, "1,", true), (Unit::PerSecond, "1.2.3", false), (Unit::PerSecond, "sdasdas", false), (Unit::Bytes, "-3", false), (Unit::Count, "4", true), (Unit::Count, "4.5", false)] { assert_eq!(u.typing(t), ok, "{t}"); }
        for (t, want) in [("12", 12 * MB), ("500 KB/s", 500 * KB), ("3 мб/с", 3 * MB), ("", 0), ("0", 0), ("no limit", 0)] { assert_eq!(v("down", t), Some(want), "{t}"); }
        assert_eq!((v("rows", "28 px"), v("rows", "500"), v("at-once", "4"), v("at-once", "4 MB")), (Some(28), Some(80), Some(4), None));
        for (k, x, t) in [("disk", 1536 * MB, "1.5 GB"), ("ahead", 90, "1:30"), ("ahead", 300, "5 min"), ("down", 500 * KB, "500 KB/s"), ("down", 0, ""), ("rows", 30, "30 px")] { assert_eq!(DEFS[n(k)].text(x), t); }
    }
}
