//! Words of names and queries. Lengths and edits count characters, not bytes.
use std::collections::BTreeSet;

/// Python str.isalnum() for one character (the WORD regex `[^\W_]+`).
pub fn is_alnum(c: char) -> bool {
    let cp = c as u32;
    if cp < 0x80 {
        return c.is_ascii_alphanumeric();
    }
    let t = &crate::ucd::ALNUM;
    match t.binary_search_by(|&(lo, hi)| {
        if hi < cp {
            std::cmp::Ordering::Less
        } else if lo > cp {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    }) {
        Ok(_) => true,
        Err(_) => false,
    }
}

/// Lower case without diacritics: names are compared in this form.
pub fn norm(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        if c.is_ascii() { o.push(c.to_ascii_lowercase()); continue; }
        for c in c.to_lowercase() {
            if c == 'ё' { o.push('е'); continue; }
            match crate::ucd::LATIN.binary_search_by_key(&c, |x| x.0) { Ok(i) => o.push_str(crate::ucd::LATIN[i].1), Err(_) => o.push(c) }
        }
    }
    o
}

fn is_cyr_lower(c: char) -> bool {
    ('а'..='я').contains(&c)
}

fn cyr(c: char) -> Option<&'static str> {
    const T: [&str; 32] = [
        "a", "b", "v", "g", "d", "e", "zh", "z", "i", "y", "k", "l", "m", "n", "o", "p", "r", "s", "t", "u", "f",
        "h", "ts", "ch", "sh", "sch", "", "y", "", "e", "yu", "ya",
    ];
    if is_cyr_lower(c) {
        Some(T[(c as u32 - 'а' as u32) as usize])
    } else {
        None
    }
}

/// Latin transliteration of a word with cyrillic letters, if it differs and has 2+ characters.
pub fn translit(w: &str) -> Option<String> {
    if !w.chars().any(is_cyr_lower) {
        return None;
    }
    let mut t = String::new();
    for c in w.chars() {
        match cyr(c) {
            Some(s) => t.push_str(s),
            None => t.push(c),
        }
    }
    if t.chars().count() >= 2 && t != w {
        Some(t)
    } else {
        None
    }
}

fn is_cjk(c: char) -> bool {
    matches!(c as u32, 0x3040..=0x30ff | 0x3400..=0x4dbf | 0x4e00..=0x9fff | 0xac00..=0xd7af | 0xf900..=0xfaff)
}

/// Words of a string; CJK runs (written without spaces) become overlapping character bigrams.
pub fn words(s: &str) -> Vec<String> { words_of(s, 2) }

/// min: 1 keeps single letters and digits, which the index does not have.
pub fn words_of(s: &str, min: usize) -> Vec<String> {
    let n = norm(s);
    let mut out = Vec::new();
    let mut cur: Vec<char> = Vec::new();
    let flush = |w: &mut Vec<char>, out: &mut Vec<String>| {
        if !w.is_empty() {
            split_word(w, min, out);
            w.clear();
        }
    };
    for c in n.chars() {
        if is_alnum(c) {
            cur.push(c);
        } else {
            flush(&mut cur, &mut out);
        }
    }
    flush(&mut cur, &mut out);
    out
}

fn split_word(w: &[char], min: usize, out: &mut Vec<String>) {
    if !w.iter().any(|&c| is_cjk(c)) {
        if w.len() >= min {
            out.push(w.iter().collect());
        }
        return;
    }
    let mut pos = 0;
    let mut i = 0;
    while i < w.len() {
        if !is_cjk(w[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < w.len() && is_cjk(w[i]) {
            i += 1;
        }
        if start - pos >= 2 {
            out.push(w[pos..start].iter().collect());
        }
        let r = &w[start..i];
        if r.len() <= 2 {
            out.push(r.iter().collect());
        } else {
            for j in 0..r.len() - 1 {
                out.push(r[j..j + 2].iter().collect());
            }
        }
        pos = i;
    }
    if w.len() - pos >= 2 {
        out.push(w[pos..].iter().collect());
    }
}

/// Version of the rules that make words: stored with an index, both sides must use the same.
/// 2: also "word_4" for a digit that stands alone after a word.
pub const RULES: u32 = 2;
/// Longer words are cut: these are hashes and names without spaces.
pub const WORD_MAX: usize = 40;

/// A word as it stands in the index.
pub fn key(w: &str) -> &str {
    match w.char_indices().nth(WORD_MAX) { Some((i, _)) => &w[..i], None => w }
}

/// "rocky_4" of "Rocky 4": digits that stand alone are not words, only a word with one is. Folders and files are apart.
pub fn pairs(s: &str) -> Vec<String> {
    let mut out = vec![];
    if !s.bytes().any(|b| b.is_ascii_digit()) { return out; }
    for part in s.split('/') {
        for w in words_of(part, 1).windows(2) {
            if w[1].len() == 1 && w[1].as_bytes()[0].is_ascii_digit() && w[0].chars().nth(1).is_some() { out.push(format!("{}_{}", key(&w[0]), w[1])); }
        }
    }
    out
}

/// s01 of s01e02: a season is found by its number too.
pub fn season(w: &str) -> Option<&str> {
    let b = w.as_bytes();
    (b.len() >= 5 && b[0] == b's' && b[3] == b'e' && [1, 2, 4].iter().all(|&i| b[i].is_ascii_digit())).then(|| &w[..3])
}

/// What a file is by the ending of its name; None for files that say nothing (nfo, sfv).
pub fn kind(path: &str) -> Option<&'static str> {
    let e = path.rsplit_once('.')?.1;
    if e.len() > 5 { return None; }
    Some(match e.to_ascii_lowercase().as_str() {
        "mkv" | "mp4" | "avi" | "ts" | "m2ts" | "wmv" | "mov" | "m4v" | "mpg" | "mpeg" | "vob" | "webm" | "flv" | "rmvb" | "divx" | "ogm" => "video",
        "mp3" | "flac" | "m4a" | "ogg" | "opus" | "wav" | "ape" | "wv" | "aac" | "dsf" | "dff" | "m4b" | "wma" | "alac" | "aiff" | "ac3" | "dts" => "audio",
        "pdf" | "epub" | "fb2" | "djvu" | "mobi" | "azw3" | "azw" | "cbr" | "cbz" | "doc" | "docx" | "rtf" | "chm" => "book",
        "exe" | "msi" | "iso" | "apk" | "dmg" | "pkg" | "deb" | "rpm" | "appx" | "ipa" | "bin" | "nsp" | "xci" | "pkgs" | "jar" => "app",
        "jpg" | "jpeg" | "png" | "gif" | "webp" | "bmp" | "tif" | "tiff" | "psd" | "heic" => "image",
        "srt" | "ass" | "ssa" | "sub" | "idx" | "sup" | "vtt" => "subs",
        "zip" | "rar" | "7z" | "gz" | "tar" | "xz" | "bz2" | "zst" => "archive",
        _ => return None,
    })
}

/// 64-bit BLAKE2b of the UTF-8 bytes, little-endian (bucket hash).
pub fn h64(s: &str) -> u64 {
    use blake2::digest::{Update, VariableOutput};
    let mut h = blake2::Blake2bVar::new(8).expect("blake2b-64");
    h.update(s.as_bytes());
    let mut out = [0u8; 8];
    h.finalize_variable(&mut out).expect("blake2b-64");
    u64::from_le_bytes(out)
}

pub fn deletes(w: &str) -> BTreeSet<String> {
    let c: Vec<char> = w.chars().collect();
    (0..c.len()).map(|i| c[..i].iter().chain(&c[i + 1..]).collect()).collect()
}

/// Allowed edits by word length: 1-2 -> 0, 3-4 -> 1, 5+ -> 2.
pub fn max_typos(n: usize) -> usize {
    if n <= 2 {
        0
    } else if n <= 4 {
        1
    } else {
        2
    }
}

/// The word and every string obtained by deleting up to d characters (symmetric delete keys).
pub fn deletes_upto(w: &str, d: usize) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    out.insert(w.to_string());
    let mut frontier = out.clone();
    for _ in 0..d {
        frontier = frontier.iter().flat_map(|f| deletes(f)).filter(|x| !x.is_empty()).collect();
        out.extend(frontier.iter().cloned());
    }
    out
}

/// Optimal-string-alignment (Damerau) distance, cut off above maxd.
pub fn osa(a: &[char], b: &[char], maxd: usize) -> usize {
    if a.len().abs_diff(b.len()) > maxd {
        return maxd + 1;
    }
    let mut prev2: Vec<usize> = Vec::new();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for i in 1..=a.len() {
        let mut cur = vec![0usize; b.len() + 1];
        cur[0] = i;
        let mut best = i;
        for j in 1..=b.len() {
            let mut v = (prev[j] + 1).min(cur[j - 1] + 1).min(prev[j - 1] + (a[i - 1] != b[j - 1]) as usize);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                v = v.min(prev2[j - 2] + 1);
            }
            cur[j] = v;
            best = best.min(v);
        }
        if best > maxd {
            return maxd + 1;
        }
        prev2 = std::mem::replace(&mut prev, cur);
    }
    prev[b.len()]
}

pub fn osa_str(a: &str, b: &str, maxd: usize) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    osa(&a, &b, maxd)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cuts_words() {
        assert_eq!(words("Amélie STRAßE"), ["amelie", "strasse"]);
        assert_eq!(words("Ёлка_2.S01E02 a [1080p]"), ["елка", "s01e02", "1080p"]);
        assert_eq!(words("進撃の巨人x"), ["進撃", "撃の", "の巨", "巨人"]);
        assert_eq!(pairs("Rocky 4 (1985) DTS 5.1/2 Fast/Брат-2.mkv"), ["rocky_4", "dts_5", "брат_2"]);
        assert_eq!(translit("матрица").as_deref(), Some("matritsa"));
        assert_eq!(osa_str("matrix", "martix", 2), 1);
    }
}
