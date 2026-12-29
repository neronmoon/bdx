//! Dumps of torrents, one JSON object per line: {"ih", "name", "files": [[path, size, pieces root?]], "plen", "np", "t"}.
use anyhow::{bail, Context, Result};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::sync::Mutex;

/// Opens a dump, compressed or not, by the ending of its name.
pub fn open(path: &Path) -> Result<Box<dyn BufRead>> {
    let f = File::open(path).with_context(|| path.display().to_string())?;
    let r: Box<dyn Read> = match path.extension().and_then(|e| e.to_str()) {
        Some("gz") => Box::new(flate2::read::MultiGzDecoder::new(BufReader::with_capacity(1 << 20, f))),
        Some("zst") => Box::new(zstd::Decoder::new(f)?),
        _ => Box::new(f),
    };
    Ok(Box::new(BufReader::with_capacity(1 << 20, r)))
}

/// First byte of the infohash of a line, without parsing it.
pub fn first_byte(line: &[u8]) -> Option<u8> {
    let key = b"\"ih\":\"";
    // the key is searched from the end too: names and paths of a torrent may hold anything, but quotes in them are escaped
    let at = line.windows(key.len()).position(|w| w == key)? + key.len();
    u8::from_str_radix(std::str::from_utf8(line.get(at..at + 2)?).ok()?, 16).ok()
}

/// Lines cut into `n` files by the start of the infohash (n: a power of two up to 256).
pub struct Split { n: usize, out: Vec<Mutex<zstd::Encoder<'static, BufWriter<File>>>> }

impl Split {
    pub fn new(dir: &Path, n: usize, level: i32) -> Result<Split> {
        if !n.is_power_of_two() || n > 256 { bail!("parts: a power of two up to 256"); }
        std::fs::create_dir_all(dir)?;
        let out = (0..n).map(|i| {
            let f = File::create(dir.join(format!("{i:03}.jsonl.zst")))?;
            Ok(Mutex::new(zstd::Encoder::new(BufWriter::with_capacity(1 << 20, f), level)?))
        }).collect::<Result<Vec<_>>>()?;
        Ok(Split { n, out })
    }

    /// Returns how many lines were taken and how many had no infohash.
    pub fn add(&self, mut r: impl BufRead) -> Result<(u64, u64)> {
        let (mut ok, mut bad) = (0, 0);
        let mut bufs = vec![vec![]; self.n];
        let mut line = vec![];
        let put = |i: usize, b: &mut Vec<u8>| -> Result<()> { self.out[i].lock().unwrap().write_all(b)?; b.clear(); Ok(()) };
        loop {
            line.clear();
            if r.read_until(b'\n', &mut line)? == 0 { break; }
            if line.last() != Some(&b'\n') { line.push(b'\n'); }
            let Some(b) = first_byte(&line) else { bad += 1; continue };
            let i = b as usize * self.n / 256;
            bufs[i].extend_from_slice(&line);
            ok += 1;
            if bufs[i].len() > 1 << 18 { put(i, &mut bufs[i])?; }
        }
        for (i, b) in bufs.iter_mut().enumerate() { put(i, b)?; }
        Ok((ok, bad))
    }

    pub fn finish(self) -> Result<()> {
        for m in self.out { m.into_inner().unwrap().finish()?.into_inner().map_err(|e| e.into_error())?.sync_all()?; }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_by_infohash() {
        let d = std::env::temp_dir().join(format!("bdx-split-{}", std::process::id()));
        let s = Split::new(&d, 4, 1).unwrap();
        let text = "{\"files\":[[\"a \\\"ih\\\":\\\"ff\",1]],\"ih\":\"00aa\"}\n{\"ih\":\"ff00\"}\nnonsense\n{\"ih\":\"4000\"}";
        assert_eq!(s.add(text.as_bytes()).unwrap(), (3, 1));
        s.finish().unwrap();
        let read = |i: usize| { let mut t = String::new(); open(&d.join(format!("{i:03}.jsonl.zst"))).unwrap().read_to_string(&mut t).unwrap(); t.lines().count() };
        assert_eq!([read(0), read(1), read(2), read(3)], [1, 1, 0, 1]);
        std::fs::remove_dir_all(d).unwrap();
    }
}
