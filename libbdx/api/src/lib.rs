//! One set of methods, parameters and answers in JSON. C (c.rs), Python and local HTTP (http.rs) only carry them.
pub mod c;
pub mod http;
mod draft;
mod inspect;
mod make;

use anyhow::{bail, ensure, Context, Result};
use bdx_index::bencode::B;
use bdx_index::json;
use bdx_index::json::{fields_in, fields_out, hex, key_in};
use bdx_index::v1::{self, conds, hit};
pub use bdx_index::v1::magnet;
use bdx_net::way::Way;
use bdx_net::Seg;
use bdx_node::docs::Kind;
use bdx_node::node::{Node, Options};
use bdx_node::publish::{Publish, Where};
use bdx_node::release::{self, Msg, Release, Want};
use bdx_node::social::{now, Event, News, Topic};
use bdx_node::store::{part_of, Ih};
use ed25519_dalek::SigningKey;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::Duration;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};

pub struct Api { pub node: Arc<Node>, dir: PathBuf, /// Why it rests: traffic costs money, the battery.
    why: Mutex<(bool, bool)> }

fn s<'a>(p: &'a Value, k: &str) -> Result<&'a str> { p[k].as_str().with_context(|| format!("no {k}")) }
fn id(p: &Value, k: &str) -> Result<Ih> { key_in(s(p, k)?).with_context(|| format!("a bad {k}")) }

/// {"dir": …, "disk": bytes, "upload": bytes/s, "role": client (only asks)|node (keeps a part of the index and answers others)|helper (keeps nothing, looks for new torrents); without it and without "disk" it is a client: nobody takes part unasked, "port": n, "mirrors": [address or {url, key}], "join": [address], "connections": n, "crawl": packets/s, "trackers": [http://host:port that show all they have], "dht": bool, "dht_nodes": [host:port of DHT nodes the program knows already, twenty or more: the public routers are not asked then], "router": bool, "memory": bytes of what was read lately (32 MB),
///  "address": our own address that everything is sent from, "interface": its name (Linux), "proxy": socks5h://… or http://… — what cannot leave that way does not leave; behind a proxy only copies are asked,
///  "publish": {"to": folder or https://host/bucket/prefix, "id", "secret", "region": for S3, "url": how others reach it, "every": s, "records": s an area of the records may lag behind (a week), 0: without records}}
pub fn options(c: &Value) -> Result<Options> {
    let mut o = Options::new(s(c, "dir")?.as_ref());
    let n = |k: &str| -> Result<Option<u64>> { match &c[k] { Value::Null => Ok(None), v => Ok(Some(v.as_u64().with_context(|| format!("a bad {k}"))?)) } };
    let role = match c["role"].as_str() { None if c["role"].is_null() => Some(if n("disk")?.is_some_and(|d| d > 0) { "node" } else { "client" }), r => r };
    match role { Some("auto" | "node") => {} Some("helper") => o.rules.limit = 0, Some("client") => { o.rules.limit = 0; o.work.packets = 0.0; o.open = false; } _ => bail!("a bad role") }
    if let Some(v) = n("disk")? { ensure!(v == 0 || !matches!(role, Some("helper" | "client")), "this role keeps nothing"); o.rules.limit = v; }
    if let Some(v) = n("upload")? { o.upload = v; }
    if let Some(v) = n("memory")? { bdx_cdn::set_memory(v as usize); }
    if let Some(v) = n("port")? { o.port = v.try_into()?; }
    if let Some(v) = n("connections")? { o.most = v as usize; o.rules.links = o.rules.links.min(v as usize / 2); }
    if let Some(v) = c["crawl"].as_f64() { o.work.packets = v; }
    for t in c["trackers"].as_array().into_iter().flatten() { o.work.lists.push(t.as_str().filter(|t| t.starts_with("http://")).context("a bad tracker")?.into()); }
    if let p @ Value::Object(_) = &c["publish"] {
        let to = s(p, "to")?;
        let to = if to.contains("://") { Where::Store { url: to.into(), id: s(p, "id")?.into(), secret: s(p, "secret")?.into(), region: p["region"].as_str().unwrap_or("auto").into() } } else { Where::Folder(to.into()) };
        o.publish = Some(Publish { to, url: s(p, "url")?.into(), every: Duration::from_secs(p["every"].as_u64().unwrap_or(3600).max(60)), keep: Duration::from_secs(86400), records: match p["records"].as_u64() { Some(0) => None, v => Some(Duration::from_secs(v.unwrap_or(7 * 86400))) } });
    }
    if let Some(v) = c["dht"].as_bool() { o.dht = v; }
    if let Some(v) = c["router"].as_bool() { o.open = v; }
    let word = |k: &str| -> Result<Option<String>> { match &c[k] { Value::Null => Ok(None), v => Ok(Some(v.as_str().with_context(|| format!("a bad {k}"))?.into())) } };
    o.way = Way { ip: word("address")?.map(|a| a.parse().context("a bad address")).transpose()?, device: word("interface")?, proxy: word("proxy")? };
    for m in c["mirrors"].as_array().into_iter().flatten() {
        let (u, k) = match m { Value::String(u) => (u.clone(), None), m => (s(m, "url")?.to_string(), m["key"].as_str().map(|k| json::unhex(k).and_then(|k| k.try_into().ok()).context("a bad key of a mirror")).transpose()?) };
        o.mirrors.push((u, k));
    }
    for a in c["dht_nodes"].as_array().into_iter().flatten() { o.routers.push(a.as_str().filter(|a| a.rsplit_once(':').is_some_and(|x| x.1.parse::<u16>().is_ok())).context("a bad node of the DHT")?.into()); }
    for a in c["join"].as_array().into_iter().flatten() { o.join.push(a.as_str().context("a bad join")?.parse()?); }
    Ok(o)
}

/// See the method of the same name.
pub fn inspect(path: &std::path::Path) -> Result<Value> { let (name, _, f) = inspect::inspect(path)?; Ok(json!({ "name": name, "fields": fields_out(&f) })) }

pub fn release(r: &Release) -> Value {
    let f = |k: &str| r.doc.get(k).map_or(json!({}), fields_out);
    json!({ "rid": hex(&r.id), "author": hex(&r.k), "version": r.v, "time": r.t, "fields": f("fields"), "extra": f("extra"), "items": r.doc.get("items").map_or(json!([]), fields_out) })
}

fn message(m: &Msg, hidden: bool) -> Value { json!({ "id": hex(&m.id), "to": hex(&m.to), "author": hex(&m.k), "time": m.t, "text": m.text, "hidden": hidden }) }

pub fn event(e: &Event) -> Value {
    let (kind, v) = match &e.news { News::Torrent(h) => ("torrent", hit(h)), News::Release(r) => ("release", release(r)), News::Msg(m) => ("message", message(m, false)), News::Mark(k, i) => (k.name(), json!({ "id": hex(i) })) };
    json!({ "no": e.no, "sid": e.sid, "kind": kind, "doc": v })
}

/// {"text": …, "where": [["res", "least", "1080p"]], "author": hex, "item": hex, "rid": hex}
fn want(p: &Value) -> Result<Want> {
    let mut w = Want::text(p["text"].as_str().unwrap_or(""));
    w.conds = conds(p)?;
    if !p["author"].is_null() { w.author = Some(json::unhex(s(p, "author")?).and_then(|k| k.try_into().ok()).context("a bad author")?); }
    if !p["item"].is_null() { w.item = Some(id(p, "item")?); }
    if !p["rid"].is_null() { w.key = Some(id(p, "rid")?); }
    ensure!(w != Want::default(), "an empty query");
    Ok(w)
}

fn topic(p: &Value) -> Result<Topic> {
    Ok(match p["in"].as_str().unwrap_or("torrent") {
        "torrent" => { let q = bdx_index::vary::written(p["text"].as_str().unwrap_or("")).with(&conds(p)?); ensure!(!q.terms.is_empty(), "an empty query"); Topic::Torrents(q) }
        "release" => Topic::Releases(want(p)?),
        "message" => Topic::Chat(id(p, "to")?),
        x => bail!("no such documents: {x}"),
    })
}

impl Api {
    /// Must be called inside a tokio runtime.
    pub fn start(c: &Value) -> Result<Arc<Api>> { let o = options(c)?; let dir = o.dir.clone(); Ok(Api::over(Node::start(o)?, dir)) }
    pub fn over(node: Arc<Node>, dir: PathBuf) -> Arc<Api> { Arc::new(Api { node, dir, why: Default::default() }) }

    fn author(&self, a: &str) -> Result<SigningKey> {
        ensure!(a.len() == 64 && json::unhex(a).is_some(), "a bad author");
        let b = std::fs::read(self.dir.join("authors").join(a)).context("no key of this author here")?;
        Ok(SigningKey::from_bytes(&b[..].try_into().context("a broken key")?))
    }

    fn keep_author(&self, k: &SigningKey) -> Result<Value> {
        let d = self.dir.join("authors");
        std::fs::create_dir_all(&d)?;
        let name = hex(k.verifying_key().as_bytes());
        let p = d.join(&name);
        if !p.exists() {
            let mut o = std::fs::OpenOptions::new();
            o.write(true).create_new(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
            std::io::Write::write_all(&mut o.open(&p)?, &k.to_bytes())?;
        }
        Ok(json!({ "author": name }))
    }

    /// The torrent with all its files, from here or from those who keep it.
    async fn torrent(&self, ih: Ih) -> Result<Value> {
        let mut t = self.node.store.get(&ih)?;
        for p in self.node.net.peers().into_iter().filter(|p| p.card().seg.has(part_of(&ih))).take(5) {
            if t.is_some() { break; }
            let Ok(r) = p.ask("get", B::dict([("keys", B::str(ih))]), std::time::Duration::from_secs(5)).await else { continue };
            t = r.get("docs").and_then(|d| d.list()).and_then(|d| d.first()).and_then(|d| bdx_node::store::unpack(d).ok()).filter(|t| t.ih == ih);
        }
        let g = t.context("not found")?.group();
        Ok(json!({ "ih": hex(&ih), "name": g.name, "size": g.size, "peers": g.peers, "time": g.time, "piece": g.plen, "fields": fields_out(&bdx_index::fields::of(&g.name, &g.files.iter().map(|f| (&f.path[..], f.size)).collect::<Vec<_>>())), "magnet": magnet(&ih, &g.name), "files": g.files.iter().map(|f| json!({ "no": f.no, "path": f.path, "size": f.size })).collect::<Vec<_>>() }))
    }

    pub async fn call(self: &Arc<Self>, method: &str, p: &Value) -> Result<Value> {
        let n = &self.node;
        let limit = p["limit"].as_u64().unwrap_or(100).clamp(1, 1000) as usize;
        Ok(match method {
            "status" => {
                let Seg { from, len } = n.store.seg();
                let (releases, messages) = n.social.docs.len();
                json!({ "version": env!("CARGO_PKG_VERSION"), "node": hex(&n.net.id), "port": n.net.port(), "connected": n.net.peers().len(), "known": n.keep.known(), "router": format!("{:?}", n.net.nat()).to_lowercase(),
                    "segment": [from, len], "ready": n.store.ready().len, "torrents": n.store.len(), "disk": n.store.size(), "releases": releases, "messages": messages })
            }
            // changes at once what is given; the application keeps its settings itself
            "configure" => {
                let number = |k: &str| -> Result<Option<u64>> { match &p[k] { Value::Null => Ok(None), v => Ok(Some(v.as_u64().with_context(|| format!("a bad {k}"))?)) } };
                let yes = |k: &str| -> Result<Option<bool>> { match &p[k] { Value::Null => Ok(None), v => Ok(Some(v.as_bool().with_context(|| format!("a bad {k}"))?)) } };
                for k in p.as_object().context("no settings")?.keys() { ensure!(["role", "disk", "upload", "memory", "crawl", "metered", "battery"].contains(&k.as_str()), "{k} cannot be changed while the node works"); }
                // as at the start; what is told besides it goes over it
                let usual = Options::new(&self.dir);
                let (space, walk) = match p["role"].as_str() { None if p["role"].is_null() => (None, None), Some("auto" | "node") => (Some(usual.rules.limit), Some(usual.work.packets)), Some("helper") => (Some(0), Some(usual.work.packets)), Some("client") => (Some(0), Some(0.0)), _ => bail!("a bad role") };
                let (disk, upload, metered, battery) = (number("disk")?.or(space), number("upload")?, yes("metered")?, yes("battery")?);
                let crawl = match &p["crawl"] { Value::Null => None, v => Some(v.as_f64().filter(|c| *c >= 0.0).context("a bad crawl")?) }.or(walk);
                ensure!(n.net.way().proxy.is_none() || disk.unwrap_or(0) == 0 && crawl.unwrap_or(0.0) == 0.0, "behind a proxy a node can only ask copies");
                if let Some(v) = disk { n.keep.limit.store(v, Relaxed); }
                if let Some(v) = number("memory")? { bdx_cdn::set_memory(v as usize); }
                if let Some(v) = upload { n.served.meter.rate.store(v, Relaxed); }
                if let (Some(v), Some(g)) = (crawl, &n.gather) { g.rate.store((v * 1000.0) as u64, Relaxed); }
                {
                    let mut w = self.why.lock().unwrap();
                    *w = (metered.unwrap_or(w.0), battery.unwrap_or(w.1));
                    n.keep.rest.store(w.0 || w.1, Relaxed);
                }
                json!({ "disk": n.keep.limit.load(Relaxed), "upload": n.served.meter.rate.load(Relaxed), "memory": bdx_cdn::memory(), "crawl": n.gather.as_ref().map_or(0.0, |g| g.rate.load(Relaxed) as f64 / 1000.0), "resting": n.keep.rest.load(Relaxed) })
            }
            "search" => {
                let q = v1::ask(p)?;
                let (text, conds) = (&q.text[..], &q.conds[..]);
                // torrents that do not say what is asked for are not shown, but it is told how many there are
                let rest = async {
                    if conds.is_empty() || bdx_index::vary::written(text).terms.is_empty() { return Value::Null; }
                    let a = n.ask.find(&bdx_index::vary::written(text), 200).await;
                    let mut by = std::collections::BTreeMap::new();
                    let mut count = 0;
                    for h in &a.hits {
                        let v = bdx_index::fields::unsaid(&h.name, &h.files.iter().map(|f| (&f.path[..], f.size)).collect::<Vec<_>>(), conds);
                        count += !v.is_empty() as u32;
                        for f in v { *by.entry(f).or_insert(0u32) += 1; }
                    }
                    json!({ "count": count, "fields": by, "more": a.more })
                };
                let ((mut a, said), unknown) = tokio::join!(n.ask.search_where(text, conds, q.look(), None), rest);
                let more = q.pick(&mut a.hits) | a.more;
                let mut o = v1::answer(&a.hits, more, if a.whole { 1.0 } else { a.checked as f64 / 65536.0 }, said);
                o["unknown"] = unknown;
                o
            }
            // the port stays open until the program ends
            "http" => {
                let token = http::token(&self.dir)?;
                let at = http::serve(self.clone(), p["port"].as_u64().unwrap_or(0).try_into()?, token.clone())?;
                // so that the plugin of qBittorrent finds this node
                if p["announce"].as_bool() == Some(true) { http::announce(at, &token)?; }
                json!({ "address": format!("http://{at}"), "token": token })
            }
            // the last word finished, from what this node keeps: nothing typed leaves the computer
            "suggest" => {
                let (store, text, limit) = (n.store.clone(), s(p, "text")?.to_string(), limit.min(20));
                json!({ "texts": tokio::task::spawn_blocking(move || -> Result<_> {
                    let v = store.finish(&text, limit)?;
                    // the other keyboard layout
                    if v.is_empty() { store.finish(&bdx_index::vary::other_layout(&text), limit) } else { Ok(v) }
                }).await?? })
            }
            // everywhere this very file is: its size is a word of the index, from 1 MB on
            "same" => {
                let a = n.ask.find(&v1::same(p)?, limit).await;
                v1::answer(&a.hits, a.more, if a.whole { 1.0 } else { a.checked as f64 / 65536.0 }, None)
            }
            // {"name": …, "files": [[path, size]]}
            "parse_name" => {
                let f: Vec<(&str, u64)> = p["files"].as_array().into_iter().flatten().map(|f| Ok((f[0].as_str().context("a bad file")?, f[1].as_u64().unwrap_or(0)))).collect::<Result<_>>()?;
                let name = s(p, "name")?;
                json!({ "fields": fields_out(&bdx_index::fields::of(name, &if f.is_empty() { vec![(name, 1)] } else { f })), "version": bdx_index::fields::VERSION })
            }
            "torrent" => self.torrent(id(p, "ih")?).await?,
            // a .torrent of a file or a folder; whoever shares it then calls describe with the same text
            "create" => {
                let (path, out) = (PathBuf::from(s(p, "path")?), PathBuf::from(s(p, "out")?));
                let text = p["text"].as_str().map(String::from);
                let trackers = p["trackers"].as_array().into_iter().flatten().map(|t| Ok(t.as_str().context("a bad tracker")?.to_string())).collect::<Result<Vec<_>>>()?;
                let (ih, size) = tokio::task::spawn_blocking(move || -> Result<_> { let (b, ih, size) = make::make(&path, text.as_deref(), &trackers)?; std::fs::write(out, b)?; Ok((ih, size)) }).await??;
                json!({ "ih": hex(&ih), "size": size })
            }
            // what a file or a folder says about itself: a card to begin with
            "inspect" => {
                let path = PathBuf::from(s(p, "path")?);
                let (name, files, fields) = tokio::task::spawn_blocking(move || inspect::inspect(&path)).await??;
                json!({ "name": name, "files": files.iter().map(|f| json!([f.0, f.1])).collect::<Vec<_>>(), "fields": fields_out(&fields) })
            }
            "describe" => { n.social.describe(id(p, "ih")?, s(p, "text")?).await?; json!({}) }
            // usually one; the true one is that whose SHA-256 is info.bdx.d of the torrent
            "description" => json!({ "texts": n.social.about(id(p, "ih")?).await.iter().map(|t| json!({ "text": t, "sha256": hex(&<sha2::Sha256 as sha2::Digest>::digest(t)) })).collect::<Vec<_>>() }),
            "offer" => {
                let g = n.gather.as_ref().context("this node does not take new torrents: the DHT is off")?;
                let peers = p["peers"].as_array().into_iter().flatten().map(|a| Ok(a.as_str().context("a bad peer")?.parse()?)).collect::<Result<_>>()?;
                g.add(id(p, "ih")?, peers);
                json!({})
            }
            "author_new" => self.keep_author(&SigningKey::from_bytes(&rand::random()))?,
            "author_export" => json!({ "secret": hex(&self.author(s(p, "author")?)?.to_bytes()) }),
            "author_import" => self.keep_author(&SigningKey::from_bytes(&json::unhex(s(p, "secret")?).and_then(|k| k.try_into().ok()).context("a bad secret")?))?,
            "authors" => { let mut v: Vec<String> = std::fs::read_dir(self.dir.join("authors")).into_iter().flatten().flatten().filter_map(|f| f.file_name().into_string().ok()).collect(); v.sort(); json!({ "authors": v }) }
            "release_put" => {
                let k = self.author(s(p, "author")?)?;
                // which of the author's releases: a new one unless told
                let no = match &p["no"] { Value::Null => rand::random::<u32>() as i64, v => v.as_i64().filter(|n| *n >= 0).context("a bad no")? };
                let had = n.social.release(release::rid(k.verifying_key().as_bytes(), no)).await;
                let v = p["version"].as_i64().unwrap_or(had.map_or(1, |r| r.v + 1));
                let items = match fields_in(&p["items"])? { B::List(l) => l, _ => bail!("no items") };
                let extra = if p["extra"].is_null() { B::dict([]) } else { fields_in(&p["extra"])? };
                let r = Release::make(&k, no, v, now() as i64, fields_in(&p["fields"])?, extra, items)?;
                n.social.publish(r.clone()).await?;
                let mut o = release(&r);
                o["no"] = json!(no);
                o
            }
            // a number or a link of a catalogue, and the files if they are here: what is known of the work goes over what the files say
            "release_draft" => {
                let mut b = B::dict([]);
                if let Some(f) = p["path"].as_str() { let f = PathBuf::from(f); b = tokio::task::spawn_blocking(move || inspect::inspect(&f)).await??.2; }
                if let B::Dict(d) = draft::draft(n.net.way(), s(p, "from")?, p["lang"].as_str().unwrap_or("en")).await? { for (k, v) in d { let k = std::str::from_utf8(&k)?; b.set(k, v); } }
                json!({ "fields": fields_out(&b) })
            }
            // copies of the index that the application gave, those that others told of, and why ours was not sent
            "mirrors" => json!({ "found": n.others.list().iter().map(|m| json!({ "url": m.url, "key": hex(&m.key), "time": m.t })).collect::<Vec<_>>(), "publishing": n.published.lock().unwrap().clone(), "mirrors": n.mirrors.iter().map(|m| json!({ "url": m.0, "key": m.1.map(|k| hex(&k)) })).collect::<Vec<_>>() }),
            // peers that had it when it was found, from a copy of the index: to try before the DHT and trackers answer
            "addresses" => {
                let f = n.ask.addr_whole.as_ref().context("no copy")?;
                let v = tokio::time::timeout(std::time::Duration::from_secs(5), f(id(p, "ih")?)).await??;
                json!({ "peers": v.iter().map(|a| a.to_string()).collect::<Vec<_>>() })
            }
            "release_get" => release(&n.social.release(id(p, "rid")?).await.context("not found")?),
            "releases" => { let (v, checked) = n.social.find(&want(p)?, limit).await; json!({ "releases": v.iter().map(release).collect::<Vec<_>>(), "checked": checked as f64 / 65536.0 }) }
            "subscribe" => json!({ "sid": n.social.subscribe(topic(p)?) }),
            "unsubscribe" => { n.social.unsubscribe(p["sid"].as_u64().context("no sid")?); json!({}) }
            "subscriptions" => json!({ "sids": n.social.subscriptions().iter().map(|x| x.0).collect::<Vec<_>>() }),
            "events" => json!({ "events": n.social.since(p["since"].as_u64().unwrap_or(0)).iter().map(event).collect::<Vec<_>>() }),
            "messages" => json!({ "messages": n.social.chat(id(p, "to")?).await.iter().map(|m| message(&m.0, m.1)).collect::<Vec<_>>() }),
            "say" => {
                let to = id(p, "to")?;
                let via = if p["via"].is_null() { None } else { Some(id(p, "via")?) };
                let k = self.voice(p, &to)?;
                let text = s(p, "text")?.to_string();
                let m = tokio::task::spawn_blocking(move || Msg::make(&k, to, via, now() as i64, &text)).await??;
                n.social.say(m.clone()).await?;
                message(&m, false)
            }
            "delete" => { let (to, i) = (id(p, "to")?, id(p, "id")?); n.social.mark(Kind::Del, release::del(&self.voice(p, &to)?, to, i)).await?; json!({}) }
            "hide" => { let (to, i) = (id(p, "to")?, id(p, "id")?); n.social.mark(Kind::Hide, release::hide(&self.author(s(p, "author")?)?, to, i, p["on"].as_bool().unwrap_or(true), now() as i64)).await?; json!({}) }
            _ => bail!("no such method: {method}"),
        })
    }

    /// Who speaks in a chat: the author of the release, or a key of its own for each chat, so that one person cannot be followed.
    fn voice(&self, p: &Value, to: &Ih) -> Result<SigningKey> {
        if !p["author"].is_null() { return self.author(s(p, "author")?); }
        let secret = std::fs::read(self.dir.join("node.key"))?;
        Ok(SigningKey::from_bytes(&sha2::Digest::finalize(sha2::Digest::chain_update(sha2::Digest::chain_update(<sha2::Sha256 as sha2::Digest>::new_with_prefix(b"bdx1/voice"), &secret), to)).into()))
    }
}
