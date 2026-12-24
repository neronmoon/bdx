//! Copies of a file across the whole index (same size: the index's size table) and the peers the index knows
//! for them (peers that had the torrent when the crawler fetched its metadata). Fetched in the background right
//! after a search for the warmed versions, so a play finds them ready: more swarms for the stream group, and
//! peers to dial before the DHT answers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

/// Copies wanted per file (the stream group dials them as alternatives).
pub const MAX: usize = 32;
/// Smallest file looked up by size.
const MIN: u64 = 50 << 20;

fn cache() -> &'static Mutex<HashMap<u64, Option<Vec<bdx_search::files::Copy>>>> {
    static C: OnceLock<Mutex<HashMap<u64, Option<Vec<bdx_search::files::Copy>>>>> = OnceLock::new();
    C.get_or_init(Default::default)
}

/// Starts fetching the copies of a file size (once per size); torrents already open get their peers.
pub fn prefetch(idx: Option<Arc<bdx_search::Index>>, bt: Arc<bt::Session>, size: u64) {
    let Some(idx) = idx else { return };
    // same size is a strong hint only for big files: among millions of files, many few-MB sizes are shared by
    // unrelated files (smaller copies come from search results, merged across segments)
    if size < MIN { return; }
    {
        let mut c = cache().lock().unwrap();
        if c.contains_key(&size) { return; }
        c.insert(size, None);
    }
    std::thread::spawn(move || {
        let got = idx.same_size(size, MAX * 2).unwrap_or_default();
        for c in &got {
            if c.peers.is_empty() { continue; }
            if let Some(t) = bt::unhex(&c.ih).and_then(|h| bt.get(&h)) { t.add_peers(c.peers.iter().copied()); }
        }
        cache().lock().unwrap().insert(size, Some(got));
    });
}

/// Copies of a size fetched so far (empty while the fetch runs).
pub fn get(size: u64) -> Vec<bdx_search::files::Copy> {
    cache().lock().unwrap().get(&size).cloned().flatten().unwrap_or_default()
}
