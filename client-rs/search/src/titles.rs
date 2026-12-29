//! Films and series under their titles in several languages (from Wikidata, CC0).
//!
//! The file is an FST: a title's words joined by spaces -> offset of its group in the text after it; a group is a line of
//! titles separated by tabs. The last 8 bytes are the length of the FST.

use crate::common::{words, words_of};
use crate::plan::is_optional;
use anyhow::{anyhow, Result};

pub struct Titles { fst: fst::Map<Vec<u8>>, text: String }

/// Said about a file, not a part of its title: 2013, 1080p, s01, bluray.
pub(crate) fn extra(w: &str) -> bool {
    let year = w.len() == 4 && w.parse::<u32>().is_ok_and(|y| (1900..2100).contains(&y));
    let season = w.starts_with('s') && w.len() >= 3 && w[1..].starts_with(|c: char| c.is_ascii_digit());
    year || season || is_optional(w) || matches!(w, "2160p" | "1080p" | "720p" | "480p" | "4k" | "bluray" | "bdrip" | "brrip" | "webrip" | "web" | "dl" | "remux" | "hdr" | "mkv" | "mp4" | "avi" | "rus" | "eng")
}

/// Titles stand in the file from the best known down; beyond this many most are chance words and names of bands.
const KNOWN: usize = 8000;

impl Titles {
    /// The title, with the number of its part, when the query is a well-known film or series, maybe with its year or quality.
    pub fn known(&self, q: &str) -> Option<Vec<String>> {
        let ws = words_of(q, 1);
        (1..=ws.len()).rev().take_while(|&cut| ws[cut..].iter().all(|w| extra(w) || crate::plan::part_no(w).is_some())).find(|&cut| {
            let me: Vec<&str> = ws[..cut].iter().filter(|w| w.chars().count() > 1).map(|w| w.as_str()).collect();
            self.fst.get(me.join(" ")).is_some_and(|o| self.text.as_bytes().get(..o as usize).is_some_and(|b| b.iter().filter(|c| **c == b'\n').count() < KNOWN))
        }).map(|cut| ws.iter().enumerate().filter(|(i, w)| *i < cut || !extra(w)).map(|x| x.1.clone()).collect())
    }

    pub fn open(p: &std::path::Path) -> Result<Titles> {
        let mut b = std::fs::read(p)?;
        let bad = || anyhow!("titles: damaged file");
        let n = b.len().checked_sub(8).ok_or_else(bad)?;
        let l = u64::from_le_bytes(b[n..].try_into().unwrap()) as usize;
        if l > n { return Err(bad()); }
        let text = String::from_utf8(b[l..n].to_vec()).map_err(|_| bad())?;
        b.truncate(l);
        Ok(Titles { fst: fst::Map::new(b).map_err(|e| anyhow!("titles: {e}"))?, text })
    }

    /// The query with the film's other titles in place of the one it has; only when the title is all it says.
    pub fn other(&self, q: &str) -> Vec<String> {
        let ws = words(q);
        // a title may itself have a year or "film" in it: the longest that fits
        for cut in (0..=ws.len()).rev() {
            let (a, b) = ws.split_at(cut);
            if cut == 0 || !b.iter().all(|w| extra(w)) { break; }
            let me = a.join(" ");
            let Some(o) = self.fst.get(&me) else { continue };
            let line = self.text.get(o as usize..).and_then(|t| t.lines().next()).unwrap_or("");
            return line.split('\t').filter(|t| words(t).join(" ") != me).take(4).map(|t| [t].into_iter().chain(b.iter().map(|w| w.as_str())).collect::<Vec<_>>().join(" ")).collect();
        }
        vec![]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn other_titles() {
        let text = "Frozen\tХолодное сердце\n1984\tNineteen Eighty-Four\n";
        let mut m = std::collections::BTreeMap::new();
        let mut o = 0;
        for l in text.lines() { for t in l.split('\t') { m.insert(words(t).join(" "), o); } o += l.len() as u64 + 1; }
        let mut b = fst::MapBuilder::memory();
        for (k, v) in m { b.insert(k, v).unwrap(); }
        let mut f = b.into_inner().unwrap();
        let n = f.len() as u64;
        f.extend_from_slice(text.as_bytes());
        f.extend_from_slice(&n.to_le_bytes());
        let p = std::env::temp_dir().join(format!("bdx-titles-{}", std::process::id()));
        std::fs::write(&p, f).unwrap();
        let t = Titles::open(&p).unwrap();
        let _ = std::fs::remove_file(&p);
        assert_eq!(t.other("холодное сердце"), ["Frozen"]);
        assert_eq!(t.other("Холодное сердце 2013 1080p"), ["Frozen 2013 1080p"]);
        assert_eq!(t.other("1984"), ["Nineteen Eighty-Four"]);
        assert_eq!(t.known("Frozen 2 2019 1080p").unwrap(), ["frozen", "2"]);
        assert!(t.known("холодное сердце").is_some() && t.known("frozen peas").is_none() && t.known("2013").is_none());
        assert!(t.other("холодное сердце мультфильм").is_empty() && t.other("2013").is_empty());
    }
}
