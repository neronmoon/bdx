//! A release: a card with fields and a list of torrents, signed by its author, who alone can change it. And messages of chats.
use crate::store::Ih;
use anyhow::{bail, ensure, Context, Result};
use bdx_index::bencode::B;
use bdx_index::{banned, text};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use sha1::{Digest, Sha1};
use sha2::Sha256;
use std::collections::BTreeSet;

pub const RELEASE_MAX: usize = 256 << 10;
pub const MESSAGE_MAX: usize = 512;
/// Zero bits that the proof of work of a message begins with.
pub const WORK: u32 = 20;

pub const KINDS: [&str; 9] = ["movie", "series", "music", "book", "audiobook", "course", "game", "app", "other"];

/// Fields that have a meaning of their own: an author cannot take these names.
pub const FIELDS: [&str; 73] = ["kind", "title", "title_orig", "ids", "year", "genre", "country", "adult", "cover", "links", "related", "made_by", "description", "season", "episodes", "episodes_total", "status", "director", "cast",
    "duration", "container", "res", "source", "processing", "vcodec", "hdr", "bitdepth", "fps", "vbitrate", "stereo3d", "cut", "audio", "subs", "artist", "album_type", "label", "catalog", "tracks", "format", "bits", "khz", "kbps", "rip",
    "author", "translator", "publisher", "series", "series_no", "lang", "pages", "quality", "narrator", "school", "lessons", "topic", "level", "materials", "version", "platform", "arch", "developer", "package", "license", "voice_lang", "dlc", "requirements",
    "name", "added", "extra", "size", "peers", "item", "key"];

/// Signs a document: the kind is part of what is signed, so one kind cannot be passed off as another.
pub fn sign(kind: &str, b: &mut B, key: &SigningKey) { b.remove("sig"); let s = key.sign(&signed(kind, b)); b.set("sig", B::str(s.to_bytes())); }

fn signed(kind: &str, b: &B) -> Vec<u8> { [b"bdx1/", kind.as_bytes(), b"\0", &b.encode()].concat() }

pub fn verify(kind: &str, b: &B, key: &[u8; 32]) -> Result<()> {
    let sig: [u8; 64] = b.get("sig").and_then(|s| s.bytes()).context("no signature")?.try_into()?;
    let mut b = b.clone();
    b.remove("sig");
    Ok(VerifyingKey::from_bytes(key)?.verify_strict(&signed(kind, &b), &Signature::from_bytes(&sig))?)
}

pub fn rid(k: &[u8; 32], s: i64) -> Ih { Sha1::new().chain_update(k).chain_update(s.to_be_bytes()).finalize().into() }

/// All texts of a value, wherever they are.
fn texts<'a>(b: &'a B, out: &mut Vec<&'a str>) { match b { B::Bytes(_) => out.extend(b.text()), B::List(l) => l.iter().for_each(|x| texts(x, out)), B::Dict(d) => d.values().for_each(|x| texts(x, out)), B::Int(_) => {} } }

#[derive(Clone, Debug)]
pub struct Release { pub id: Ih, pub k: [u8; 32], pub v: i64, pub t: i64, pub items: Vec<Ih>, pub doc: B, /// tells two cards with the same version apart
    pub sum: [u8; 8] }

/// A key that an author has made up.
pub fn own_key(k: &str) -> bool { (1..=40).contains(&k.len()) && k.as_bytes()[0].is_ascii_lowercase() && k.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_') && !FIELDS.contains(&k) }

fn check_fields(f: &B) -> Result<()> {
    let B::Dict(d) = f else { bail!("no fields") };
    for (k, v) in d {
        let k = std::str::from_utf8(k)?;
        ensure!(FIELDS.contains(&k), "an unknown field {k}");
        let l = |n: usize| v.list().filter(|l| l.len() <= n).with_context(|| format!("a bad {k}"));
        match k {
            "description" => ensure!(v.text().is_some_and(|t| t.chars().count() <= 8000), "a long description"),
            "links" => for x in l(8)? { ensure!(x.list().is_some_and(|x| x.len() == 2 && x[1].text().is_some_and(|u| u.starts_with("https://") && u.len() <= 1000)), "a bad link"); },
            "related" => for x in l(32)? { ensure!(x.list().is_some_and(|x| x.len() == 2 && x[0].text().is_some() && x[1].bytes().is_some_and(|i| i.len() == 20)), "a bad relation"); },
            "cover" => ensure!(v.get("file").and_then(|n| n.int()).is_some_and(|n| n >= 0) && v.get("size").and_then(|n| n.int()).is_some_and(|n| n > 0), "a bad cover"),
            "ids" => ensure!(matches!(v, B::Dict(d) if d.len() <= 40), "bad ids"),
            _ => {}
        }
    }
    Ok(())
}

impl Release {
    /// A new version of a card; s: which of the author's releases it is.
    pub fn make(key: &SigningKey, s: i64, v: i64, t: i64, fields: B, extra: B, items: Vec<B>) -> Result<Release> {
        let mut b = B::dict([("extra", extra), ("fields", fields), ("items", B::List(items)), ("k", B::str(key.verifying_key().to_bytes())), ("s", B::Int(s)), ("t", B::Int(t)), ("v", B::Int(v))]);
        sign("release", &mut b, key);
        Release::read(b)
    }

    /// From a stranger: everything is checked.
    pub fn read(doc: B) -> Result<Release> {
        let raw = doc.encode();
        ensure!(raw.len() <= RELEASE_MAX, "too large a card");
        let int = |k: &str| doc.get(k).and_then(|n| n.int()).filter(|n| *n >= 0).with_context(|| format!("no {k}"));
        let k: [u8; 32] = doc.get("k").and_then(|k| k.bytes()).context("no key")?.try_into()?;
        verify("release", &doc, &k)?;
        let f = doc.get("fields").context("no fields")?;
        check_fields(f)?;
        ensure!(f.get("kind").and_then(|k| k.text()).is_some_and(|k| KINDS.contains(&k)), "no kind");
        ensure!(f.get("title").and_then(|t| t.text()).is_some_and(|t| !t.trim().is_empty() && t.chars().count() <= 500), "no title");
        if let Some(e) = doc.get("extra") {
            let B::Dict(d) = e else { bail!("bad fields of the author") };
            ensure!(d.len() <= 32, "too many fields of the author");
            for (k, v) in d {
                ensure!(std::str::from_utf8(k).is_ok_and(own_key), "a bad name of a field");
                let one = |v: &B| matches!(v, B::Int(_)) || v.text().is_some_and(|t| t.chars().count() <= 500);
                ensure!(one(v) || v.list().is_some_and(|l| l.len() <= 20 && l.iter().all(one)), "a bad field of the author");
            }
        }
        let mut items = vec![];
        for i in doc.get("items").and_then(|i| i.list()).filter(|l| !l.is_empty()).context("no torrents")? {
            items.push(i.get("ih").and_then(|i| i.bytes()).context("no ih")?.try_into()?);
            if let Some(f) = i.get("fields") { check_fields(f)?; }
        }
        let mut all = vec![];
        texts(&doc, &mut all);
        ensure!(!all.iter().any(|t| banned::name(t)), "a banned name");
        Ok(Release { id: rid(&k, int("s")?), k, v: int("v")?, t: int("t")?, items, sum: Sha256::digest(&raw)[..8].try_into()?, doc })
    }

    pub fn title(&self) -> &str { self.doc.get("fields").and_then(|f| f.get("title")).and_then(|t| t.text()).unwrap_or("") }

    /// A field of the card, and the same of its torrents where they differ.
    fn values(&self, k: &str) -> Vec<&B> {
        let (top, sub) = k.split_once('.').map_or((k, None), |(a, b)| (a, Some(b)));
        let mut v: Vec<&B> = self.doc.get("fields").and_then(|f| f.get(top)).into_iter().chain(self.doc.get("extra").and_then(|f| f.get(top))).collect();
        for i in self.doc.get("items").and_then(|i| i.list()).unwrap_or(&[]) { v.extend(i.get("fields").and_then(|f| f.get(top))); }
        if let Some(s) = sub { v = v.into_iter().flat_map(|x| match x { B::List(l) => l.iter().filter_map(|y| y.get(s)).collect::<Vec<_>>(), x => x.get(s).into_iter().collect() }).collect(); }
        v.into_iter().flat_map(|x| match x { B::List(l) => l.iter().collect::<Vec<_>>(), x => vec![x] }).collect()
    }

    /// Words by which the card is found.
    pub fn words(&self) -> BTreeSet<String> {
        let mut all = vec![];
        if let Some(f) = self.doc.get("fields") { texts(f, &mut all); }
        if let Some(f) = self.doc.get("extra") { texts(f, &mut all); }
        for i in self.doc.get("items").and_then(|i| i.list()).unwrap_or(&[]) { all.extend(i.get("name").and_then(|n| n.text())); if let Some(f) = i.get("fields") { texts(f, &mut all); } }
        let mut w: BTreeSet<String> = all.iter().flat_map(|t| text::words(t)).map(|w| text::key(&w).to_string()).collect();
        for (i, y) in self.values("year").into_iter().enumerate() { if i < 4 { if let Some(y) = y.int() { w.insert(y.to_string()); } } }
        w
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op { Is, Least, Most }

/// A condition on a field.
#[derive(Clone, Debug, PartialEq)]
pub struct Cond { pub field: String, pub op: Op, pub value: B }

/// What is looked for among the releases, once or for good.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Want { /// every one of these words, in any of its forms
    pub terms: Vec<Vec<String>>, pub conds: Vec<Cond>, pub author: Option<[u8; 32]>, pub key: Option<Ih>, /// releases with this torrent
    pub item: Option<Ih> }

/// 1080p, 24: things that have an order.
fn number(b: &B) -> Option<i64> { b.int().or_else(|| { let t = b.text()?; t.strip_suffix('p').unwrap_or(t).parse().ok() }) }

impl Cond {
    pub fn holds(&self, have: &B) -> bool {
        match self.op {
            Op::Is => match (have.text(), self.value.text()) { (Some(a), Some(b)) => text::norm(a) == text::norm(b), _ => number(have).is_some() && number(have) == number(&self.value) || *have == self.value },
            Op::Least => number(have).zip(number(&self.value)).is_some_and(|(a, b)| a >= b),
            Op::Most => number(have).zip(number(&self.value)).is_some_and(|(a, b)| a <= b),
        }
    }
}

impl Want {
    pub fn text(t: &str) -> Want { Want { terms: bdx_index::vary::written(t).terms.into_iter().map(|t| t.any).collect(), ..Default::default() } }

    pub fn matches(&self, r: &Release, words: impl Fn(&str) -> bool) -> bool {
        self.key.is_none_or(|k| k == r.id) && self.author.is_none_or(|a| a == r.k) && self.item.is_none_or(|i| r.items.contains(&i))
            && self.terms.iter().all(|t| t.iter().any(|w| words(text::key(w)))) && self.conds.iter().all(|c| r.values(&c.field).iter().any(|v| c.holds(v)))
    }

    pub fn encode(&self) -> B {
        let mut b = B::dict([("in", B::str("release")), ("terms", B::List(self.terms.iter().map(|t| B::List(t.iter().map(B::str).collect())).collect())),
            ("where", B::List(self.conds.iter().map(|c| B::List(vec![B::str(&c.field), B::str(match c.op { Op::Is => "is", Op::Least => "least", Op::Most => "most" }), c.value.clone()])).collect()))]);
        if let Some(a) = self.author { b.set("author", B::str(a)); }
        if let Some(a) = self.key { b.set("key", B::str(a)); }
        if let Some(a) = self.item { b.set("item", B::str(a)); }
        b
    }

    pub fn read(b: &B) -> Result<Want> {
        ensure!(b.get("in").and_then(|i| i.text()) == Some("release"), "no such documents here");
        let l = |k: &str| -> Result<&[B]> { let l = b.get(k).and_then(|l| l.list()).unwrap_or(&[]); ensure!(l.len() <= 64, "too long a query"); Ok(l) };
        let word = |w: &B| w.text().filter(|w| w.len() <= 200).map(String::from).context("a bad word");
        let id = |k: &str| b.get(k).map(|a| a.bytes().and_then(|a| Ih::try_from(a).ok()).with_context(|| format!("a bad {k}"))).transpose();
        let w = Want {
            terms: l("terms")?.iter().map(|t| t.list().filter(|t| !t.is_empty() && t.len() <= 64).context("a bad word")?.iter().map(word).collect()).collect::<Result<_>>()?,
            conds: l("where")?.iter().map(|c| { let c = c.list().filter(|c| c.len() == 3).context("a bad condition")?; Ok(Cond { field: word(&c[0])?, op: match c[1].text() { Some("is") => Op::Is, Some("least") => Op::Least, Some("most") => Op::Most, _ => bail!("a bad condition") }, value: c[2].clone() }) }).collect::<Result<_>>()?,
            author: b.get("author").map(|a| a.bytes().and_then(|a| a.try_into().ok()).context("a bad author")).transpose()?, key: id("key")?, item: id("item")?,
        };
        ensure!(w != Want::default(), "an empty query");
        Ok(w)
    }
}

/// A message in the chat of a torrent or a release.
#[derive(Clone, Debug)]
pub struct Msg { pub id: Ih, pub to: Ih, /// for a release: which of its torrents the author of the message has
    pub via: Option<Ih>, pub k: [u8; 32], pub t: i64, pub text: String, pub doc: B }

fn zeros(b: &B) -> u32 { let h = Sha256::digest(b.encode()); let mut n = 0; for x in h { n += x.leading_zeros(); if x != 0 { break; } } n }

impl Msg {
    /// Takes about a second of one core: work is what a message costs.
    pub fn make(key: &SigningKey, to: Ih, via: Option<Ih>, t: i64, text: &str) -> Result<Msg> {
        let mut b = B::dict([("k", B::str(key.verifying_key().to_bytes())), ("pow", B::Int(0)), ("t", B::Int(t)), ("text", B::str(text)), ("to", B::str(to))]);
        if let Some(v) = via { b.set("via", B::str(v)); }
        ensure!(!text.trim().is_empty() && text.len() <= MESSAGE_MAX, "an empty or a long message");
        let mut n = rand::random::<u32>() as i64;
        loop { b.set("pow", B::Int(n)); if zeros(&b) >= WORK { break; } n += 1; }
        sign("msg", &mut b, key);
        Msg::read(b)
    }

    pub fn read(doc: B) -> Result<Msg> {
        let id = |k: &str| -> Result<Option<Ih>> { doc.get(k).map(|v| Ok(v.bytes().context("a bad key")?.try_into()?)).transpose() };
        let k: [u8; 32] = doc.get("k").and_then(|k| k.bytes()).context("no key")?.try_into()?;
        let text = doc.get("text").and_then(|t| t.text()).filter(|t| !t.trim().is_empty() && t.len() <= MESSAGE_MAX).context("no text")?.to_string();
        ensure!(matches!(&doc, B::Dict(d) if d.len() <= 7) && !banned::name(&text), "a bad message");
        let mut bare = doc.clone();
        bare.remove("sig");
        ensure!(zeros(&bare) >= WORK, "no work was done");
        verify("msg", &doc, &k)?;
        Ok(Msg { id: Sha1::digest(doc.encode()).into(), to: id("to")?.context("to whom?")?, via: id("via")?, k, t: doc.get("t").and_then(|t| t.int()).unwrap_or(0), text, doc })
    }
}

/// The author of a message takes it back.
pub fn del(key: &SigningKey, to: Ih, id: Ih) -> B { let mut b = B::dict([("id", B::str(id)), ("k", B::str(key.verifying_key().to_bytes())), ("to", B::str(to))]); sign("del", &mut b, key); b }

/// The author of a release hides a message or shows it again.
pub fn hide(key: &SigningKey, to: Ih, id: Ih, on: bool, v: i64) -> B { let mut b = B::dict([("id", B::str(id)), ("k", B::str(key.verifying_key().to_bytes())), ("on", B::Int(on as i64)), ("to", B::str(to)), ("v", B::Int(v))]); sign("hide", &mut b, key); b }

#[cfg(test)]
pub mod tests {
    use super::*;

    pub fn card(key: &SigningKey, s: i64, v: i64, title: &str, n: u8) -> Release {
        let f = B::dict([("ids", B::dict([("imdb", B::str("tt123"))])), ("kind", B::str("series")), ("res", B::str("1080p")), ("title", B::str(title)), ("year", B::Int(2026))]);
        let items = (0..n).map(|i| B::dict([("fields", B::dict([("episodes", B::Int(i as i64 + 1))])), ("ih", B::str([i; 20])), ("name", B::str(format!("Episode {i}")))])).collect();
        Release::make(key, s, v, 1, f, B::dict([("dub_studio", B::str("Кубик"))]), items).unwrap()
    }

    #[test]
    fn cards() {
        let k = SigningKey::from_bytes(&[1; 32]);
        let r = card(&k, 1, 1, "Гарри Поттер", 3);
        assert_eq!(Release::read(B::decode(&r.doc.encode()).unwrap()).unwrap().id, rid(&k.verifying_key().to_bytes(), 1));
        let w = r.words();
        let yes = |q: &Want| Want::read(&B::decode(&q.encode().encode()).unwrap()).unwrap().matches(&r, |x| w.contains(x));
        let c = |f: &str, op, v: B| Want { conds: vec![Cond { field: f.into(), op, value: v }], ..Default::default() };
        assert!(yes(&Want::text("гарри 2026")) && !yes(&Want::text("гарри 2025")));
        assert!(yes(&c("res", Op::Least, B::str("720p"))) && !yes(&c("res", Op::Least, B::str("2160p"))) && yes(&c("res", Op::Most, B::str("2160p"))));
        assert!(yes(&c("ids.imdb", Op::Is, B::str("tt123"))) && !yes(&c("ids.imdb", Op::Is, B::str("tt12"))));
        assert!(yes(&c("episodes", Op::Is, B::Int(3))) && yes(&c("dub_studio", Op::Is, B::str("кубик"))) && !yes(&c("source", Op::Is, B::str("bluray"))));
        assert!(yes(&Want { item: Some([2; 20]), ..Default::default() }) && !yes(&Want { item: Some([3; 20]), ..Default::default() }));
        assert!(Want::read(&Want::default().encode()).is_err());
        // changed by someone on the way
        let mut b = r.doc.clone();
        b.set("v", B::Int(9));
        assert!(Release::read(b).is_err());
        let bad = |f: B, e: B, i: Vec<B>| Release::make(&k, 1, 1, 1, f, e, i).is_err();
        let (f, one) = (B::dict([("kind", B::str("app")), ("title", B::str("x"))]), vec![B::dict([("ih", B::str([1; 20]))])]);
        assert!(!bad(f.clone(), B::dict([]), one.clone()));
        assert!(bad(f.clone(), B::dict([]), vec![]) && bad(B::dict([("kind", B::str("app"))]), B::dict([]), one.clone()) && bad(B::dict([("kind", B::str("no")), ("title", B::str("x"))]), B::dict([]), one.clone()));
        for k in ["res", "Big", "two words", "студия", "1st", ""] { assert!(bad(f.clone(), B::dict([(k, B::Int(1))]), one.clone()), "{k}"); }
        let mut l = f.clone();
        l.set("links", B::List(vec![B::List(vec![B::str("site"), B::str("http://a")])]));
        assert!(bad(l, B::dict([]), one));
    }

    #[test]
    fn messages() {
        let k = SigningKey::from_bytes(&[2; 32]);
        let m = Msg::make(&k, [1; 20], None, 5, "привет").unwrap();
        assert_eq!(Msg::read(B::decode(&m.doc.encode()).unwrap()).unwrap().text, "привет");
        let mut b = m.doc.clone();
        b.set("text", B::str("пока"));
        assert!(Msg::read(b.clone()).is_err());
        // signed, but without work
        b.set("pow", B::Int(1));
        sign("msg", &mut b, &k);
        assert!(Msg::read(b).is_err());
        assert!(Msg::make(&k, [1; 20], None, 5, &"x".repeat(513)).is_err());
        let d = del(&k, [1; 20], m.id);
        assert!(verify("del", &d, &m.k).is_ok() && verify("hide", &d, &m.k).is_err());
    }
}
