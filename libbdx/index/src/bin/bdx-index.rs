//! Tools for the index files.
use anyhow::{bail, Result};
use bdx_index::search::{sector, Disk, Files, Query, Search, F};
use bdx_index::{build, codec, dump, text};
use std::path::{Path, PathBuf};
use std::time::Instant;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};

const USAGE: &str = "bdx-index split OUTDIR PARTS LIST       cuts dumps (names or addresses in the file LIST) into parts by infohash
bdx-index train OUT DUMP...            makes the dictionary for deflate
bdx-index build OUTDIR DUMP...         builds a segment
bdx-index circle KEY OUT [URL] DIR...  circle.bin of these indexes, signed with the key in the file KEY (32 bytes, or hex); prints their paths.
                                       With the address of the copy also a torrent of each, next to OUT
bdx-index add KEY OLD OUT URL DIR [-PATH]...  OLD (a circle.bin) with one more index and without those at PATH; its torrent goes next to OUT
bdx-index records OUTDIR DUMP...       writes the records by area, for new nodes; a dump must have whole areas; OUTDIR may go to circle too
bdx-index find DIR QUERY...            searches it
bdx-index queries N DUMP...            N queries made of the names in the dumps
bdx-index time DIR QUERIES LIMIT       times them, each with nothing in the system's cache
bdx-index answers DIR QUERIES          the answers, a line of JSON for each query
bdx-index check DIR QUERIES DUMP...    compares the answers with a full scan of the dumps";

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    match a.first().map(|s| s.as_str()) {
        Some("split") if a.len() == 4 => split(&a[1], a[2].parse()?, &a[3]),
        Some("train") if a.len() > 2 => Ok(std::fs::write(&a[1], build::train(&build::load(&paths(&a[2..]))?)?)?),
        Some("build") if a.len() > 2 => make(&a[1], &paths(&a[2..])),
        Some("circle") if a.len() > 3 => { let url = a[3].contains("://").then(|| a[3].as_str()); circle(&a[1], &a[2], url, &paths(&a[3 + url.is_some() as usize..])) }
        Some("add") if a.len() > 5 => add(&a[1], &a[2], &a[3], &a[4], &a[5], &a[6..]),
        Some("records") if a.len() > 2 => {
            let dir = Path::new(&a[1]);
            std::fs::create_dir_all(dir)?;
            // may be done dump by dump, and the files of the areas taken away meanwhile
            let mut heads = std::fs::read(dir.join("heads")).unwrap_or_else(|_| vec![0; 256 * 32]);
            for d in &a[2..] {
                for (area, h) in bdx_index::records::write(&build::load(&paths(std::slice::from_ref(d)))?, dir)? {
                    let at = &mut heads[area as usize * 32..][..32];
                    if at.iter().any(|b| *b != 0) && *at != h { bail!("area {area} is in two dumps"); }
                    at.copy_from_slice(&h);
                }
                std::fs::write(dir.join("heads"), &heads)?;
            }
            Ok(())
        }
        Some("find") if a.len() > 2 => find(&a[1], &a[2..].join(" ")),
        Some("queries") if a.len() > 2 => queries(a[1].parse()?, &paths(&a[2..])),
        Some("time") if a.len() == 4 => time(&a[1], &a[2], a[3].parse()?),
        Some("answers") if a.len() == 3 => answers(&a[1], &a[2]),
        // what second() makes of each query, for comparison with the plugin
        Some("ways") if a.len() == 3 => {
            let (disk, meta) = Disk::open(Path::new(&a[1]))?;
            for q in std::fs::read_to_string(&a[2])?.lines() {
                let d = bdx_index::vary::doubts(q);
                let near = Search::new(&disk, &meta).near(&d.iter().map(|w| w.as_str()).collect::<Vec<_>>())?;
                let s = bdx_index::vary::second(q, &d, &near).map(|x| x.0.terms.into_iter().map(|t| t.any).collect::<Vec<_>>());
                println!("{}", serde_json::to_string(&(q, bdx_index::vary::written(q).terms.into_iter().map(|t| t.any).collect::<Vec<_>>(), s))?);
            }
            Ok(())
        }
        Some("check") if a.len() > 3 => check(&a[1], &a[2], &paths(&a[3..])),
        _ => bail!("{USAGE}"),
    }
}

/// The list has a file name or an address per line; addresses are read with curl.
fn split(dir: &str, n: usize, list: &str) -> Result<()> {
    let names: Vec<String> = std::fs::read_to_string(list)?.lines().map(|l| l.trim().to_string()).filter(|l| !l.is_empty()).collect();
    let s = dump::Split::new(Path::new(dir), n, 9)?;
    let (next, ok, bad, failed) = (AtomicUsize::new(0), AtomicU64::new(0), AtomicU64::new(0), AtomicUsize::new(0));
    std::thread::scope(|t| for w in 0..8 {
        let (s, names, next, ok, bad, failed) = (&s, &names, &next, &ok, &bad, &failed);
        t.spawn(move || loop {
            let i = next.fetch_add(1, Relaxed);
            let Some(name) = names.get(i) else { break };
            let one = || -> Result<(u64, u64)> {
                if !name.starts_with("http") { return s.add(dump::open(Path::new(name))?); }
                // whole file first: a download that breaks must not leave half of its lines in the parts
                let tmp = Path::new(dir).join(format!("tmp{w}.gz"));
                let done = std::process::Command::new("curl").args(["-sf", "--retry", "8", "--retry-all-errors", "-m", "300", "-o"]).arg(&tmp).arg(name).status()?;
                if !done.success() { bail!("curl: {done}"); }
                let r = s.add(dump::open(&tmp)?);
                std::fs::remove_file(&tmp)?;
                r
            };
            match one() { Ok((a, b)) => { ok.fetch_add(a, Relaxed); bad.fetch_add(b, Relaxed); } Err(e) => { failed.fetch_add(1, Relaxed); eprintln!("FAILED {name}: {e:#}"); } }
            if i % 50 == 49 { eprintln!("{} of {}: {} torrents", i + 1, names.len(), ok.load(Relaxed)); }
        });
    });
    s.finish()?;
    println!("torrents {} bad lines {} failed files {}", ok.load(Relaxed), bad.load(Relaxed), failed.load(Relaxed));
    if failed.load(Relaxed) > 0 { bail!("some files were not read"); }
    Ok(())
}

fn paths(a: &[String]) -> Vec<PathBuf> { a.iter().map(PathBuf::from).collect() }

fn make(dir: &str, dumps: &[PathBuf]) -> Result<()> {
    let t = Instant::now();
    let batch: usize = std::env::var("BATCH").ok().map_or(Ok(400_000), |b| b.parse())?;
    // SCRATCH: a file to put the torrents in order in, where memory is short
    let src: Box<dyn build::Source> = if let Ok(s) = std::env::var("SCRATCH") { Box::new(build::Sorted::open(dumps, Path::new(&s), batch)?) } else if dumps.len() > 1 { Box::new(build::Dumps::open(dumps)?) } else { Box::new(build::load(dumps)?) };
    eprintln!("{} torrents read in {:.0?}", src.len(), t.elapsed());
    let r = build::build(&*src, Path::new(dir), batch)?;
    let all: u64 = r.sizes.iter().map(|s| s.1).sum();
    for (n, s) in &r.sizes { println!("{n:10} {:8.1} MB {:5.1}%", *s as f64 / 1e6, *s as f64 * 100.0 / all as f64); }
    println!("all        {:8.1} MB: {} torrents, {} groups, {} files, {} words; {:.0} bytes per torrent, {:.1} per file; {:.0?}", all as f64 / 1e6,
        r.torrents, r.groups, r.files, r.words, all as f64 / r.torrents as f64, all as f64 / r.files as f64, t.elapsed());
    Ok(())
}

fn hex(b: &[u8]) -> String { b.iter().map(|x| format!("{x:02x}")).collect() }

fn find(dir: &str, q: &str) -> Result<()> {
    let (d, m) = Disk::open(Path::new(dir))?;
    let t = Instant::now();
    let mut s = Search::new(&d, &m);
    let q = Query::parse(q);
    let f = s.find(&q, 20)?;
    for h in &f.hits { println!("{} {:6} {}  [{} of {}] {}", hex(&h.ih), h.peers, h.name, h.files.len(), h.total, h.files[0].path); }
    println!("{} hits, more {}, missing {:?}; {} rounds {} reads {} KB {:.1?}", f.hits.len(), f.more, f.missing, f.rounds, f.reads, f.bytes / 1000, t.elapsed());
    for i in f.missing { println!("{:?} -> {:?}", q.terms[i].any, s.hints(&[&q.terms[i].any[0]])?[0].iter().take(5).collect::<Vec<_>>()); }
    Ok(())
}

/// A query as it is asked first.
fn typed(q: &str) -> Query { bdx_index::vary::numbered(q).unwrap_or_else(|| Query::parse(q)) }

/// Every record against the dump, then every query against a scan of all records.
fn check(dir: &str, queries: &str, dumps: &[PathBuf]) -> Result<()> {
    use rayon::prelude::*;
    let (d, m) = Disk::open(Path::new(dir))?;
    let tors = build::load(dumps)?;
    let secs: Vec<u32> = (0..m.sectors).collect();
    let all: Vec<_> = secs.par_iter().map(|s| sector(&d.read(&[(F::Rec, *s as u64 * codec::SECTOR as u64, codec::SECTOR)])?[0])).collect::<Result<Vec<_>>>()?.into_iter().flatten().collect();
    let mut at = 0;
    for (tid, t) in tors.iter().enumerate() {
        let (name, plen, total, files) = t.read();
        let mut got = vec![];
        while at < all.len() && all[at].tid as usize == tid {
            let g = &all[at];
            if g.ih != t.ih || g.name.as_bytes() != name || g.plen != plen || g.size != t.size || g.total as usize != total { bail!("torrent {tid} differs"); }
            got.extend(g.files.iter());
            at += 1;
        }
        if got.len() != files.len() || got.iter().zip(&files).any(|(a, b)| a.path.as_bytes() != b.path || a.size != b.size || a.no != b.no || a.root.as_ref().map(|r| &r[..]) != b.root) { bail!("files of torrent {tid} differ"); }
    }
    if at != all.len() { bail!("extra groups"); }
    println!("records: all {} torrents are as in the dump", tors.len());
    let qs = read_queries(queries)?;
    const LIMIT: usize = 100;
    let (mut times, mut bad, mut some, mut kb, mut rounds) = (vec![], 0, 0, vec![], vec![]);
    // words of every group, made from records only: a scan of all names for each query would take hours
    let has: Vec<Vec<u32>> = all.par_iter().map(|g| {
        let mut v: Vec<u32> = std::iter::once(&g.name).chain(g.files.iter().map(|f| &f.path)).flat_map(|s| text::words(s).into_iter().chain(text::pairs(s))).flat_map(|w| { let k = text::key(&w); [Some(codec::crc(k.as_bytes())), text::season(k).map(|s| codec::crc(s.as_bytes()))] }).flatten().collect();
        v.sort_unstable();
        v.dedup();
        v
    }).collect();
    for q in &qs {
        let query = typed(q);
        let need: Vec<Vec<u32>> = query.terms.iter().filter(|t| !t.any[0].contains(':')).map(|t| t.any.iter().map(|w| codec::crc(w.as_bytes())).collect()).collect();
        let t = Instant::now();
        let f = Search::new(&d, &m).find(&query, LIMIT)?;
        times.push(t.elapsed().as_secs_f64() * 1000.0);
        kb.push(f.bytes as f64 / 1000.0);
        rounds.push(f.rounds as f64);
        let hits: Vec<(u32, Vec<u32>)> = all.par_iter().zip(&has).filter_map(|(g, has)| { if need.iter().any(|t| t.iter().all(|w| has.binary_search(w).is_err())) { return None; } let v = query.matches(g); if v.is_empty() || query.terms.is_empty() { None } else { Some((g.tid, v.iter().map(|i| g.files[*i].no).collect())) } }).collect();
        let mut want: Vec<(u32, Vec<u32>)> = vec![];
        for (tid, f) in hits { match want.last_mut() { Some(w) if w.0 == tid => w.1.extend(f), _ => want.push((tid, f)) } }
        let more = want.len() > LIMIT;
        want.truncate(LIMIT);
        for w in &mut want { w.1.truncate(64); }
        let got: Vec<(u32, Vec<u32>)> = f.hits.iter().map(|h| (h.tid, h.files.iter().map(|f| f.no).collect())).collect();
        some += !want.is_empty() as usize;
        if got != want || f.more != more { bad += 1; if bad < 6 { println!("DIFFERS {q:?}: {} against {}", got.len(), want.len()); } }
    }
    let p = pick;
    println!("queries {} with answers {} different {}; ms p50 {:.2} p95 {:.2} max {:.2}; KB p50 {:.0} p95 {:.0}; rounds p50 {} p95 {}", qs.len(), some, bad,
        p(&mut times, 0.5), p(&mut times, 0.95), p(&mut times, 1.0), p(&mut kb, 0.5), p(&mut kb, 0.95), p(&mut rounds, 0.5), p(&mut rounds, 0.95));
    if bad > 0 { bail!("FAIL"); }
    println!("PASS");
    Ok(())
}

fn pick(v: &mut Vec<f64>, x: f64) -> f64 { v.sort_by(|a, b| a.total_cmp(b)); v[((v.len() - 1) as f64 * x) as usize] }

fn read_queries(path: &str) -> Result<Vec<String>> {
    let text = std::fs::read_to_string(path)?;
    Ok(if path.ends_with(".json") { serde_json::from_str(&text)? } else { text.lines().map(|l| l.to_string()).collect() })
}

/// Words next to each other in names, words far apart, single words, phrases, exclusions, kinds, sizes, and things that are not there.
fn queries(n: usize, dumps: &[PathBuf]) -> Result<()> {
    let tors = build::load(dumps)?;
    let mut seed = 20_261_229u64;
    let mut rnd = |n: usize| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; (seed >> 16) as usize % n.max(1) };
    let mut done = 0;
    while done < n {
        // half of them about popular torrents, as people ask
        let i = if done % 2 == 0 { rnd(tors.len() / 50) } else { rnd(tors.len()) };
        let (name, _, _, files) = tors[i].read();
        let f = &files[rnd(files.len())];
        let (nw, fw) = (text::words(&String::from_utf8_lossy(name)), text::words(&String::from_utf8_lossy(f.path)));
        if nw.len() < 2 || fw.is_empty() { continue; }
        let k = (2 + rnd(3)).min(nw.len());
        let at = rnd(nw.len() - k + 1);
        let q = match done % 10 {
            0..=3 => nw[at..at + k].join(" "),
            4 => format!("{} {}", nw[rnd(nw.len())], fw[rnd(fw.len())]),
            5 => nw[rnd(nw.len())].clone(),
            6 => format!("\"{}\"", nw[at..at + k].join(" ")),
            7 => format!("{} -{}", nw[at..at + k].join(" "), fw[rnd(fw.len())]),
            8 => format!("{} kind:{}", nw[at..at + k].join(" "), ["video", "audio", "book", "app", "image"][rnd(5)]),
            _ if f.size >= build::SAME_MIN => format!("size:{}", f.size),
            _ => format!("{} {}", nw[0], tors[rnd(tors.len())].np * 7919),
        };
        println!("{q}");
        done += 1;
    }
    Ok(())
}

/// Reads of a query one after another, as a disk with one head does them.
struct Cold<'a> { d: &'a Disk, dir: PathBuf }

impl Files for Cold<'_> { fn read(&self, w: &[(F, u64, usize)]) -> Result<Vec<Vec<u8>>> { self.d.read(w) } }

impl Cold<'_> {
    fn forget(&self) -> Result<()> {
        for f in std::fs::read_dir(&self.dir)? {
            let ok = std::process::Command::new("dd").arg(format!("of={}", f?.path().display())).args(["oflag=nocache", "conv=notrunc,fdatasync", "count=0", "status=none"]).status()?;
            if !ok.success() { bail!("dd"); }
        }
        Ok(())
    }
}

fn time(dir: &str, queries: &str, limit: usize) -> Result<()> {
    let (d, m) = Disk::open(Path::new(dir))?;
    let c = Cold { d: &d, dir: dir.into() };
    for cold in [true, false] {
        let (mut ms, mut reads, mut rounds, mut kb, mut slow) = (vec![], vec![], vec![], vec![], vec![]);
        for q in read_queries(queries)? {
            if cold { c.forget()?; }
            let t = Instant::now();
            let f = Search::new(&c, &m).find(&Query::parse(&q), limit)?;
            let e = t.elapsed().as_secs_f64() * 1000.0;
            ms.push(e);
            reads.push(f.reads as f64);
            rounds.push(f.rounds as f64);
            kb.push(f.bytes as f64 / 1000.0);
            slow.push((e, q, f.rounds, f.reads, f.bytes / 1000));
        }
        println!("{} limit {limit}: ms p50 {:.1} p95 {:.1} max {:.1}; reads p50 {} p95 {} max {}; rounds p50 {} p95 {} max {}; KB p50 {:.0} p95 {:.0} max {:.0}", if cold { "cold" } else { "warm" },
            pick(&mut ms, 0.5), pick(&mut ms, 0.95), pick(&mut ms, 1.0), pick(&mut reads, 0.5), pick(&mut reads, 0.95), pick(&mut reads, 1.0),
            pick(&mut rounds, 0.5), pick(&mut rounds, 0.95), pick(&mut rounds, 1.0), pick(&mut kb, 0.5), pick(&mut kb, 0.95), pick(&mut kb, 1.0));
        slow.sort_by(|a, b| b.0.total_cmp(&a.0));
        for s in &slow[..slow.len().min(3)] { println!("    {:.1} ms {:?}: {} rounds {} reads {} KB", s.0, s.1, s.2, s.3, s.4); }
    }
    Ok(())
}

fn answers(dir: &str, queries: &str) -> Result<()> {
    let (d, m) = Disk::open(Path::new(dir))?;
    for q in read_queries(queries)? {
        let f = Search::new(&d, &m).find(&typed(&q), 100)?;
        let hits: Vec<_> = f.hits.iter().map(|h| serde_json::json!([hex(&h.ih), h.name, h.peers, h.size, h.time, h.files.iter().map(|f| (f.no, &f.path, f.size)).collect::<Vec<_>>()])).collect();
        println!("{}", serde_json::json!([q, f.more, f.rounds, f.reads, hits]));
    }
    Ok(())
}

fn signer(file: &str) -> Result<ed25519_dalek::SigningKey> {
    let raw = std::fs::read(file)?;
    let seed: [u8; 32] = match <[u8; 32]>::try_from(&raw[..]) {
        Ok(k) => k,
        Err(_) => { let s = String::from_utf8(raw)?; (0..32).map(|i| Ok(u8::from_str_radix(s.trim().get(i * 2..i * 2 + 2).unwrap_or("?"), 16)?)).collect::<Result<Vec<u8>>>()?.try_into().expect("32 bytes") }
    };
    Ok(ed25519_dalek::SigningKey::from_bytes(&seed))
}

/// The path of an index and, with the address of the copy, its torrent next to OUT.
fn part(d: &Path, out: &str, url: Option<&str>) -> Result<bdx_index::circle::Part> {
    let mut p = bdx_index::circle::part(d)?;
    if let Some(u) = url {
        let (h, t) = bdx_index::torrent::make(d, &p, u)?;
        p.btih = Some(h);
        std::fs::write(Path::new(out).with_file_name(format!("{}.torrent", p.path.rsplit('/').next().unwrap())), t)?;
    }
    println!("{} {}", d.display(), p.path);
    Ok(p)
}

fn now() -> Result<i64> { Ok(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs() as i64) }

fn add(key: &str, old: &str, out: &str, url: &str, dir: &str, less: &[String]) -> Result<()> {
    let key = signer(key)?;
    let c = bdx_index::circle::Circle::read(&std::fs::read(old)?)?;
    if c.key != key.verifying_key().to_bytes() { bail!("{old} is signed by another key"); }
    let less: Vec<&str> = less.iter().map(|l| l.trim_start_matches('-')).collect();
    // it is not there when the last run was cut short after its list had gone out
    for l in less.iter().filter(|l| !c.parts.iter().any(|p| p.path == **l)) { eprintln!("{l} is not in {old}"); }
    let new = part(Path::new(dir), out, Some(url))?;
    let mut parts: Vec<_> = c.parts.into_iter().filter(|p| !less.contains(&p.path.as_str()) && p.path != new.path).collect();
    parts.push(new);
    let gone: Vec<[u8; 20]> = { let mut g: Vec<_> = c.gone.into_iter().collect(); g.sort(); g };
    // readers keep the newer of two lists
    Ok(std::fs::write(out, bdx_index::circle::Circle::sign_without(parts, c.records, &gone, now()?.max(c.time + 1), &key))?)
}

fn circle(key: &str, out: &str, url: Option<&str>, dirs: &[PathBuf]) -> Result<()> {
    let key = signer(key)?;
    let (rec, dirs): (Vec<&PathBuf>, Vec<&PathBuf>) = dirs.iter().partition(|d| d.join("heads").exists());
    let records = match rec.first() { Some(d) => { let h = std::fs::read(d.join("heads"))?; if h.len() != 8192 || h.chunks(32).any(|h| h == [0; 32]) { bail!("areas are missing"); } let r = bdx_index::records::Records::new(h.chunks(32).map(|h| h.try_into().unwrap()).collect()); println!("{} {}", d.display(), r.path); Some(r) } None => None };
    let parts = dirs.iter().map(|d| part(d, out, url)).collect::<Result<Vec<_>>>()?;
    Ok(std::fs::write(out, bdx_index::circle::Circle::sign(parts, records, now()?, &key))?)
}
