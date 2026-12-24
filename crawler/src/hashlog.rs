//! Binary logs of infohashes: fixed-size records, no separators.
//!   ih.bin            24 bytes: infohash, u32 unix time (LE) — every infohash ever seen, once (--out)
//!   <meta>.done.bin   20 bytes: infohash — metadata already published and cut out of the metadata log
//!   live.bin          27 bytes: infohash, u32 unix time, u16 peers, u8 holders (low 7 bits; bit 7 = full lookup)
//! A record cut by a kill can only be the last one: append() cuts it off. Text logs of older versions are converted
//! once at start (convert) and kept as <file>.old.
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};

pub const IH: usize = 24;
pub const DONE: usize = 20;
pub const LIVE: usize = 27;

/// Name of the binary log for a path given with the old .tsv name.
pub fn bin(path: &str) -> String { match path.strip_suffix(".tsv") { Some(p) => format!("{p}.bin"), None => path.to_string() } }
pub fn done_path(meta: &str) -> String { format!("{meta}.done.bin") }
/// Record size by file name.
pub fn rec_of(path: &str) -> usize {
    let p = path.strip_suffix(".prev").unwrap_or(path);
    if p.ends_with(".done.bin") { DONE } else if p.ends_with("live.bin") { LIVE } else { IH }
}

pub fn ih_rec(ih: &[u8; 20], t: u64) -> [u8; IH] {
    let mut r = [0; IH];
    r[..20].copy_from_slice(ih);
    r[20..].copy_from_slice(&(t as u32).to_le_bytes());
    r
}
pub fn live_rec(ih: &[u8; 20], t: u64, peers: usize, full: bool, holders: usize) -> [u8; LIVE] {
    let mut r = [0; LIVE];
    r[..20].copy_from_slice(ih);
    r[20..24].copy_from_slice(&(t as u32).to_le_bytes());
    r[24..26].copy_from_slice(&(peers.min(65535) as u16).to_le_bytes());
    r[26] = holders.min(127) as u8 | (full as u8) << 7;
    r
}

/// Opens a log for appending, a half-written last record cut off.
pub fn append(path: &str, rec: usize) -> std::io::Result<BufWriter<File>> {
    let f = OpenOptions::new().create(true).append(true).open(path)?;
    let len = f.metadata()?.len();
    if len % rec as u64 != 0 { f.set_len(len - len % rec as u64)?; }
    // whole records per write
    Ok(BufWriter::with_capacity(rec * 2048, f))
}

/// Calls f with every record; a missing file has none.
pub fn each(path: &str, rec: usize, mut f: impl FnMut(&[u8])) -> std::io::Result<()> {
    let Ok(h) = File::open(path) else { return Ok(()) };
    let mut r = BufReader::with_capacity(rec * 40_000, h);
    let mut b = vec![0u8; rec];
    loop {
        match r.read_exact(&mut b) {
            Ok(()) => f(&b),
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e),
        }
    }
}

fn unhex(l: &[u8]) -> Option<[u8; 20]> {
    let d = |c: u8| (c as char).to_digit(16).map(|x| x as u8);
    let l = l.get(..40)?;
    let mut o = [0; 20];
    for i in 0..20 { o[i] = d(l[2 * i])? << 4 | d(l[2 * i + 1])?; }
    Some(o)
}

/// One-time conversion of a text log (hex infohash first, then tab-separated source and time) into a binary one.
/// If the binary log exists already, only the rename to .old was missing.
pub fn convert(text: &str, to: &str, rec: usize) -> std::io::Result<()> {
    if !std::path::Path::new(text).exists() { return Ok(()); }
    if !std::path::Path::new(to).exists() {
        let tmp = format!("{to}.tmp");
        let mut w = BufWriter::with_capacity(1 << 20, File::create(&tmp)?);
        let mut r = BufReader::with_capacity(1 << 20, File::open(text)?);
        let mut seen = std::collections::HashSet::new();
        let (mut l, mut n, mut bad) = (vec![], 0u64, 0u64);
        loop {
            l.clear();
            if r.read_until(b'\n', &mut l)? == 0 { break; }
            let Some(ih) = unhex(&l) else { bad += 1; continue };
            if rec == DONE {
                // the text list repeated the lines around each cut
                if !seen.insert(ih) { continue; }
                w.write_all(&ih)?;
            } else {
                let t = l.split(|&c| c == b'\t').nth(2).and_then(|t| std::str::from_utf8(t).ok()?.trim().parse().ok()).unwrap_or(0);
                w.write_all(&ih_rec(&ih, t))?;
            }
            n += 1;
        }
        w.into_inner().map_err(|e| e.into_error())?.sync_all()?;
        std::fs::rename(&tmp, to)?;
        eprintln!("log: {text} -> {to}: {n} records, {bad} bad lines skipped");
    }
    std::fs::rename(text, format!("{text}.old"))
}

/// log-dump FILE: a binary log as tab-separated text.
pub fn dump(path: &str) -> std::io::Result<()> {
    let mut w = BufWriter::new(std::io::stdout().lock());
    let mut err = None;
    each(path, rec_of(path), |r| {
        if err.is_some() { return; }
        let ih: String = r[..20].iter().map(|x| format!("{x:02x}")).collect();
        let t = r.get(20..24).map(|t| u32::from_le_bytes(t.try_into().unwrap()));
        let e = match (t, r.len()) {
            (Some(t), LIVE) => writeln!(w, "{ih}\t{t}\t{}\t{}\t{}", u16::from_le_bytes([r[24], r[25]]), if r[26] >> 7 == 1 { "f" } else { "r" }, r[26] & 127),
            (Some(t), _) => writeln!(w, "{ih}\t{t}"),
            _ => writeln!(w, "{ih}"),
        };
        err = e.err();
    })?;
    err.map_or_else(|| w.flush(), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn converts_text_and_cuts_a_torn_record() {
        let d = std::env::temp_dir().join(format!("bdx-hashlog-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let p = |n: &str| d.join(n).to_string_lossy().into_owned();
        let hx = |i: u8| format!("{:02x}", i).repeat(20);
        std::fs::write(p("ih.tsv"), format!("{}\ts\t1797919748\t\n{}\ta\t1797919749\t1.2.3.4:5\nbroken\n{}", hx(1), hx(0xab), &hx(3)[..30])).unwrap();
        convert(&p("ih.tsv"), &p("ih.bin"), IH).unwrap();
        assert!(!d.join("ih.tsv").exists() && d.join("ih.tsv.old").exists());
        std::fs::write(p("m.done"), format!("{}\n{}\n{}\n", hx(1), hx(2), hx(1))).unwrap();
        convert(&p("m.done"), &p("m.done.bin"), DONE).unwrap();
        assert_eq!(std::fs::metadata(p("m.done.bin")).unwrap().len(), 40);
        // a kill in the middle of a record, then the next run appends
        OpenOptions::new().append(true).open(p("ih.bin")).unwrap().write_all(&[9; 7]).unwrap();
        let mut w = append(&p("ih.bin"), IH).unwrap();
        w.write_all(&ih_rec(&[4; 20], 5)).unwrap();
        w.flush().unwrap();
        let mut got = vec![];
        each(&p("ih.bin"), IH, |r| got.push((r[0], u32::from_le_bytes(r[20..].try_into().unwrap())))).unwrap();
        assert_eq!(got, vec![(1, 1797919748), (0xab, 1797919749), (4, 5)]);
        let l = live_rec(&[1; 20], 7, 70000, true, 300);
        assert_eq!((u16::from_le_bytes([l[24], l[25]]), l[26]), (65535, 255));
        let _ = std::fs::remove_dir_all(&d);
    }
}
