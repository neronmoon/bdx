//! bdx: search every file in public torrents, then play it, download it or take its magnet link.
//!
//!   bdx [query]                 terminal UI
//!   bdx -p query                print results (also when the output is not a terminal)
//!   bdx --get N query           download result N into the downloads folder and exit
//! Options: --type all|video|audio|books|images|apps|archives|other   --sort best|size|peers   -k N   --json
//! Typos are corrected, and an unfinished last word is completed ('*' at the end asks for that at once).
//! Words in quotes are searched exactly, next to each other; bdx "two words" in a shell is such a query too.

mod fetch;
mod kind;
mod line;
mod ui;

use bdx_search::{Hit, Index};
use fetch::{Net, State};
use kind::{Kind, KINDS};
use std::io::IsTerminal;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;

pub fn human(n: u64) -> String {
    let mut x = n as f64;
    for u in ["B", "KB", "MB", "GB"] {
        if x < 1024.0 { return if u == "B" || x >= 100.0 { format!("{x:.0} {u}") } else { format!("{x:.1} {u}") }; }
        x /= 1024.0;
    }
    format!("{x:.1} TB")
}

/// Names come from strangers: no control characters may reach the terminal.
pub fn clean(s: &str) -> String { s.chars().map(|c| if c.is_control() || ('\u{202a}'..='\u{202e}').contains(&c) || ('\u{2066}'..='\u{2069}').contains(&c) { ' ' } else { c }).collect() }

#[derive(Clone, Copy, PartialEq)]
pub enum Sort { Best, Size, Peers }
pub const SORTS: [(Sort, &str); 3] = [(Sort::Best, "best"), (Sort::Size, "size"), (Sort::Peers, "peers")];

/// Results fetched per search, and per search again when a type filter leaves too few of them.
const K: usize = 200;
const K_DEEP: usize = 2000;

/// Hits of one type in the chosen order.
pub fn select(hits: &[Hit], kind: Kind, sort: Sort) -> Vec<Hit> {
    let mut v: Vec<Hit> = hits.iter().filter(|h| kind == Kind::All || Kind::of(&h.name) == kind).cloned().collect();
    match sort {
        Sort::Best => {}
        Sort::Size => v.sort_by_key(|h| std::cmp::Reverse(h.size)),
        Sort::Peers => v.sort_by_key(|h| std::cmp::Reverse(h.peers)),
    }
    v
}

/// Searches; goes deeper when the filter leaves fewer than `want` results of a full page. Returns the hits, the time in
/// ms and what to tell about how the query was taken.
pub fn find(idx: &Index, q: &str, kind: Kind, want: usize) -> anyhow::Result<(Vec<Hit>, f64, Option<String>)> {
    let (h, st) = idx.search(q, K.max(want))?;
    if kind != Kind::All && h.len() >= K.max(want) && h.iter().filter(|x| Kind::of(&x.name) == kind).count() < want.min(50) {
        let (d, s2) = idx.search(q, K_DEEP)?;
        return Ok((d, st.ms + s2.ms, s2.note()));
    }
    Ok((h, st.ms, st.note()))
}

struct Args { query: String, print: bool, json: bool, get: Option<usize>, kind: Kind, sort: Sort, k: usize }

fn args() -> Result<Args, String> {
    let mut a = Args { query: String::new(), print: !std::io::stdout().is_terminal(), json: false, get: None, kind: Kind::All, sort: Sort::Best, k: 20 };
    let mut words = vec![];
    let mut it = std::env::args().skip(1);
    while let Some(x) = it.next() {
        let mut val = |n: &str| it.next().ok_or(format!("{n} needs a value"));
        match x.as_str() {
            "-h" | "--help" => {
                println!("bdx: search every file in public torrents\n\n  bdx [query]          terminal UI\n  bdx -p query         print results\n  bdx --get N query    download result N and exit\n\n\
                          Options:\n  --type {}\n  --sort best|size|peers\n  -k N                 results to print (default 20)\n  --json               print JSON\n\n\
                          Words in quotes are searched exactly, next to each other: bdx \"harry potter\"\n\
                          Without quotes typos are corrected. * at the end searches the last word as a prefix.\nBDX_INDEX: another index; BDX_FEEDS: several signed ones; BDX_DOWNLOADS: where files go.",
                         KINDS.map(|k| k.1).join("|"));
                std::process::exit(0);
            }
            "-p" | "--print" => a.print = true,
            "--json" => { a.json = true; a.print = true; }
            "--get" => a.get = Some(val("--get")?.parse().map_err(|_| "--get needs a result number")?),
            "-k" => a.k = val("-k")?.parse().map_err(|_| "-k needs a number")?,
            "--type" => { let v = val("--type")?; a.kind = Kind::parse(&v).ok_or(format!("unknown type {v}"))?; }
            "--sort" => { let v = val("--sort")?; a.sort = SORTS.iter().find(|s| s.1 == v).ok_or(format!("unknown order {v}"))?.0; }
            o if o.starts_with("--") => return Err(format!("unknown option {o} (see --help)")),
            // the shell takes the quotes away: an argument of several words was a quoted one
            _ if x.trim().contains(char::is_whitespace) && !x.contains(bdx_search::common::is_quote) => words.push(format!("\"{x}\"")),
            _ => words.push(x),
        }
    }
    a.query = words.join(" ");
    Ok(a)
}

pub fn index_base() -> String { std::env::var("BDX_INDEX").unwrap_or_else(|_| bdx_search::BASE.into()) }

pub fn start_net(rt: &tokio::runtime::Runtime) -> std::io::Result<Arc<Net>> {
    let cache = std::path::PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| ".".into())).join(".cache/bdx/files");
    fetch::clean_cache(&cache);
    let bt = rt.block_on(bt::Session::start(cache.clone(), 6883))?;
    let port = rt.block_on(bt::http::serve(bt.clone(), 0))?;
    bt::torrent::set_ahead(32 << 20);
    Ok(Arc::new(Net { rt: rt.handle().clone(), bt, port, cache }))
}

fn main() {
    let r = args().map_err(|e| anyhow::anyhow!(e)).and_then(|a| {
        if a.query.is_empty() && (a.print || a.get.is_some()) { anyhow::bail!("nothing to search for (see --help)"); }
        if a.print || a.get.is_some() { cli(a) } else { ui::run(a.query, a.kind, a.sort) }
    });
    if let Err(e) = r { eprintln!("bdx: {e}"); std::process::exit(1); }
}

fn cli(a: Args) -> anyhow::Result<()> {
    let idx = Arc::new(Index::open(&index_base())?);
    let n = a.get.unwrap_or(a.k).max(a.k);
    let (all, ms, note) = find(&idx, &a.query, a.kind, n)?;
    let hits = select(&all, a.kind, a.sort);
    if let Some(n) = a.get {
        let h = n.checked_sub(1).and_then(|i| hits.get(i)).ok_or_else(|| anyhow::anyhow!("no result {n}, only {}", hits.len()))?.clone();
        let rt = tokio::runtime::Runtime::new()?;
        let net = start_net(&rt)?;
        eprintln!("{} ({}) from {}", clean(&h.name), human(h.size), clean(&h.torrent));
        let ih = h.torrents[0].0.clone();
        let d = fetch::download(net.clone(), Some(idx), h, fetch::downloads_dir());
        while d.active() {
            std::thread::sleep(Duration::from_secs(1));
            let have = d.have.load(Relaxed);
            eprint!("\r{:5.1}%  {}  {}/s  {} peers   ", have as f64 * 100.0 / d.hit.size.max(1) as f64, human(have), human(d.rate.load(Relaxed)), d.peers.load(Relaxed));
        }
        eprintln!();
        let s = d.state.lock().unwrap().clone();
        rt.shutdown_timeout(Duration::from_millis(300));
        return match s {
            State::Done(p) => { let _ = std::fs::remove_dir_all(net.cache.join(ih)); println!("{}", p.display()); Ok(()) }
            State::Failed(e) => anyhow::bail!("{e}"),
            _ => unreachable!(),
        };
    }
    if a.json {
        let v: Vec<serde_json::Value> = hits.iter().take(a.k).map(|h| serde_json::json!({"name": h.name, "size": h.size, "peers": h.peers, "torrent": h.torrent,
            "torrents": h.torrents, "magnet": bdx_search::magnet(h)})).collect();
        println!("{}", serde_json::to_string_pretty(&v)?);
        return Ok(());
    }
    if hits.is_empty() && a.query.contains(bdx_search::common::is_quote) { eprintln!("nothing matches these exact words; without quotes the search also corrects typos"); }
    let m = idx.manifest();
    println!("{} files in {} torrents; {} results in {ms:.0} ms{}", m["ndocs"], m["ntorrents"], hits.len().min(a.k), note.map_or(String::new(), |n| format!("; {n}")));
    for (i, h) in hits.iter().take(a.k).enumerate() {
        println!("{:3}. {}  [{}]  peers ~{}  torrents {}\n     {}\n     {}", i + 1, clean(&h.name), human(h.size), h.peers, h.torrents.len(), clean(&h.torrent), bdx_search::magnet(h).unwrap_or_default());
    }
    Ok(())
}
