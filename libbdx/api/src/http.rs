//! The same methods over HTTP for programs on this computer, and what ready-made programs understand: RSS and Torznab.
//! Only 127.0.0.1 is listened on, and every request needs the token: otherwise any site open in a browser could rule the node.
use crate::{event, magnet, Api};
use anyhow::{bail, Context, Result};
use bdx_node::release::{Cond, Op, Want};
use bdx_node::social::News;
use bdx_index::bencode::B;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const BODY: usize = 1 << 20;

/// The token of a data folder; made when there is none.
pub fn token(dir: &Path) -> Result<String> {
    let p = dir.join("http.token");
    if let Ok(t) = std::fs::read_to_string(&p) { return Ok(t.trim().into()); }
    let t = bdx_index::json::hex(&rand::random::<[u8; 16]>());
    let mut o = std::fs::OpenOptions::new();
    o.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    std::io::Write::write_all(&mut o.open(&p)?, t.as_bytes())?;
    Ok(t)
}

/// Where a program of the same user finds the address and the token, whatever the data folder is.
pub fn card() -> Option<std::path::PathBuf> {
    let var = |k: &str| std::env::var_os(k).filter(|v| !v.is_empty()).map(std::path::PathBuf::from);
    let base = if cfg!(windows) { var("LOCALAPPDATA")? } else if cfg!(target_os = "macos") { var("HOME")?.join("Library/Application Support") } else { var("XDG_DATA_HOME").or_else(|| Some(var("HOME")?.join(".local/share")))? };
    Some(base.join("bdx").join("node.json"))
}

/// Leaves the address and the token there, readable by this user only.
pub fn announce(at: SocketAddr, token: &str) -> Result<()> {
    let p = card().context("no home folder")?;
    std::fs::create_dir_all(p.parent().unwrap())?;
    let new = p.with_extension("new");
    let _ = std::fs::remove_file(&new);
    let mut o = std::fs::OpenOptions::new();
    o.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    std::io::Write::write_all(&mut o.open(&new)?, json!({ "address": format!("http://{at}"), "token": token }).to_string().as_bytes())?;
    Ok(std::fs::rename(new, p)?)
}

/// port 0: any. Returns where it listens.
pub fn serve(api: Arc<Api>, port: u16, token: String) -> Result<SocketAddr> {
    let l = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
    l.set_nonblocking(true)?;
    let l = TcpListener::from_std(l)?;
    let at = l.local_addr()?;
    tokio::spawn(async move { loop {
        let Ok((s, _)) = l.accept().await else { tokio::time::sleep(Duration::from_millis(100)).await; continue };
        let (api, token) = (api.clone(), token.clone());
        tokio::spawn(async move { let _ = one(s, api, &token, at).await; });
    } });
    Ok(at)
}

fn decode(s: &str) -> String {
    let (b, mut o, mut i) = (s.as_bytes(), vec![], 0);
    while i < b.len() {
        match b[i] {
            b'+' => o.push(b' '),
            b'%' => if let Some(x) = b.get(i + 1..i + 3).and_then(|h| std::str::from_utf8(h).ok()).and_then(|h| u8::from_str_radix(h, 16).ok()) { o.push(x); i += 2; } else { o.push(b'%') },
            c => o.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&o).into_owned()
}

/// Does not tell by its time how much of the token was right.
fn same(a: &str, b: &str) -> bool { a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |x, (a, b)| x | (a ^ b)) == 0 }

async fn send(s: &mut TcpStream, code: &str, kind: &str, body: &[u8]) -> Result<()> {
    s.write_all(format!("HTTP/1.1 {code}\r\nContent-Type: {kind}; charset=utf-8\r\nContent-Length: {}\r\nX-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await?;
    s.write_all(body).await?;
    Ok(s.shutdown().await?)
}

async fn one(mut s: TcpStream, api: Arc<Api>, token: &str, at: SocketAddr) -> Result<()> {
    let mut raw = vec![];
    let end = tokio::time::timeout(Duration::from_secs(10), async { loop {
        if let Some(i) = raw.windows(4).position(|w| w == b"\r\n\r\n") { return Ok(i + 4); }
        if raw.len() > 32 << 10 || s.read_buf(&mut raw).await? == 0 { bail!("a broken request"); }
    } }).await??;
    let head = String::from_utf8_lossy(&raw[..end]).into_owned();
    let mut lines = head.lines();
    let mut first = lines.next().unwrap_or("").split(' ');
    let (method, target) = (first.next().unwrap_or(""), first.next().unwrap_or("/"));
    let heads: HashMap<String, &str> = lines.filter_map(|l| l.split_once(':')).map(|(k, v)| (k.to_lowercase(), v.trim())).collect();
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let q: HashMap<String, String> = query.split('&').filter(|x| !x.is_empty()).map(|x| { let (k, v) = x.split_once('=').unwrap_or((x, "")); (decode(k), decode(v)) }).collect();
    // a site that has pointed its own name at this computer
    let host = heads.get("host").copied().unwrap_or("");
    if host != at.to_string() && host != format!("localhost:{}", at.port()) { return send(&mut s, "403 Forbidden", "text/plain", b"another host").await; }
    let given = heads.get("authorization").and_then(|a| a.strip_prefix("Bearer ")).or(q.get("token").map(|t| &t[..])).or(q.get("apikey").map(|t| &t[..])).unwrap_or("");
    if !same(given, token) { return send(&mut s, "401 Unauthorized", "text/plain", b"the token is in http.token of the data folder").await; }
    let n: usize = heads.get("content-length").and_then(|n| n.parse().ok()).unwrap_or(0);
    if n > BODY { return send(&mut s, "413 Content Too Large", "text/plain", b"too much").await; }
    let mut body = raw.split_off(end);
    while body.len() < n { if tokio::time::timeout(Duration::from_secs(10), s.read_buf(&mut body)).await?? == 0 { bail!("cut short"); } }
    let base = format!("http://{at}");
    let r: Result<(&str, String)> = match (method, path) {
        ("GET", "/search") => search(&api, &q).await.map(|b| ("application/x-ndjson", b)),
        ("GET", "/events") => return events(s, &api).await,
        ("GET", "/torznab/api" | "/torznab") => torznab(&api, &q, &base).await.map(|b| ("application/xml", b)),
        ("GET", p) if p.starts_with("/rss/") => rss(&api, p[5..].parse().unwrap_or(0), &base).await.map(|b| ("application/rss+xml", b)),
        ("GET", p) if p.starts_with("/t/") => api.call("torrent", &json!({ "ih": &p[3..] })).await.map(|v| ("text/html", page(&v))),
        ("POST", p) if p.starts_with("/call/") => {
            let v = if body.is_empty() { Ok(json!({})) } else { serde_json::from_slice(&body[..n]).context("the body is not JSON") };
            // as in C: an error is an answer too
            let r = match v { Ok(v) => api.call(&p[6..], &v).await, Err(e) => Err(e) };
            Ok(("application/json", r.unwrap_or_else(|e| json!({ "error": format!("{e:#}") })).to_string()))
        }
        _ => return send(&mut s, "404 Not Found", "text/plain", b"no such address").await,
    };
    match r { Ok((kind, b)) => send(&mut s, "200 OK", kind, b.as_bytes()).await, Err(e) => send(&mut s, "400 Bad Request", "text/plain", format!("{e:#}").as_bytes()).await }
}

async fn search(api: &Arc<Api>, q: &HashMap<String, String>) -> Result<String> {
    let v = api.call("search", &json!({ "text": q.get("q").context("no q")?, "limit": q.get("limit").and_then(|l| l.parse::<u64>().ok()).unwrap_or(100), "adult": q.get("adult").is_none_or(|a| a != "0") })).await?;
    let mut o = String::new();
    for h in v["hits"].as_array().into_iter().flatten() { o += &h.to_string(); o.push('\n'); }
    Ok(o + &json!({ "done": true, "more": v["more"], "checked": v["checked"], "corrected": v["corrected"] }).to_string() + "\n")
}

async fn events(mut s: TcpStream, api: &Api) -> Result<()> {
    let mut rx = api.node.social.events.subscribe();
    s.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n").await?;
    loop {
        match tokio::time::timeout(Duration::from_secs(20), rx.recv()).await {
            Ok(Ok(e)) => s.write_all(format!("id: {}\ndata: {}\n\n", e.no, event(&e)).as_bytes()).await?,
            Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => {}
            Ok(Err(_)) => return Ok(()),
            Err(_) => s.write_all(b": still here\n\n").await?,
        }
    }
}

fn esc(s: &str) -> String { s.chars().filter(|c| !c.is_control() || matches!(c, '\n' | '\t')).map(|c| match c { '&' => "&amp;".into(), '<' => "&lt;".into(), '>' => "&gt;".into(), '"' => "&quot;".into(), c => c.to_string() }).collect() }

/// RFC 822, as RSS wants it.
fn date(t: u64) -> String {
    let (d, s) = ((t / 86400) as i64, t % 86400);
    // days to a date, after Howard Hinnant
    let z = d + 719_468;
    let era = z.div_euclid(146_097);
    let e = z.rem_euclid(146_097);
    let y = (e - e / 1460 + e / 36_524 - e / 146_096) / 365;
    let n = e - (365 * y + y / 4 - y / 100);
    let m = (5 * n + 2) / 153;
    let (day, month) = (n - (153 * m + 2) / 5 + 1, if m < 10 { m + 3 } else { m - 9 });
    let year = y + era * 400 + (month <= 2) as i64;
    let names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    format!("{}, {day:02} {} {year} {:02}:{:02}:{:02} +0000", ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"][d.rem_euclid(7) as usize], names[month as usize - 1], s / 3600, s / 60 % 60, s % 60)
}

struct Item { ih: [u8; 20], name: String, size: u64, peers: Option<u32>, time: u64 }

fn feed(title: &str, base: &str, items: &[Item], category: u32) -> String {
    let mut o = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<rss version=\"2.0\" xmlns:atom=\"http://www.w3.org/2005/Atom\" xmlns:torznab=\"http://torznab.com/schemas/2015/feed\"><channel><title>{}</title><link>{base}</link><description>bdx</description>\n", esc(title));
    for i in items {
        let (m, h) = (esc(&magnet(&i.ih, &i.name)), bdx_index::json::hex(&i.ih));
        o += &format!("<item><title>{}</title><guid isPermaLink=\"false\">{h}</guid><link>{m}</link><pubDate>{}</pubDate><size>{}</size><category>{category}</category><enclosure url=\"{m}\" length=\"{}\" type=\"application/x-bittorrent;x-scheme-handler/magnet\"/>", esc(&i.name), date(i.time), i.size, i.size);
        for (k, v) in [("category", category.to_string()), ("size", i.size.to_string()), ("infohash", h.clone()), ("magneturl", m.clone())] { o += &format!("<torznab:attr name=\"{k}\" value=\"{v}\"/>"); }
        if let Some(p) = i.peers { o += &format!("<torznab:attr name=\"seeders\" value=\"{p}\"/><torznab:attr name=\"peers\" value=\"{p}\"/>"); }
        o += "</item>\n";
    }
    o + "</channel></rss>\n"
}

/// Torrents of a card, each with a name that programs can read: that of the release, its fields and its own.
fn of_release(r: &bdx_node::release::Release) -> Vec<Item> {
    let v = crate::release(r);
    let f = &v["fields"];
    let word = |x: &Value| match x { Value::String(s) => s.clone(), Value::Number(n) => n.to_string(), _ => String::new() };
    v["items"].as_array().into_iter().flatten().zip(&r.items).map(|(i, ih)| {
        let of = |k: &str| if i["fields"][k].is_null() { &f[k] } else { &i["fields"][k] };
        let mut name = vec![r.title().to_string()];
        let e = match of("episodes") { Value::Array(l) => l.first().cloned().unwrap_or(Value::Null), v => v.clone() };
        match (of("season").as_u64(), e.as_u64()) { (Some(s), Some(e)) => name.push(format!("S{s:02}E{e:02}")), (Some(s), None) => name.push(format!("S{s:02}")), _ => name.push(word(&f["year"])) }
        for k in ["res", "source", "vcodec"] { name.push(word(of(k))); }
        name.push(word(&i["name"]));
        name.retain(|x| !x.is_empty());
        Item { ih: *ih, name: name.join(" "), size: i["fields"]["size"].as_u64().unwrap_or(0), peers: None, time: r.t.max(0) as u64 }
    }).collect()
}

/// A card does not say how large its torrents are and who shares them: those who keep them do.
async fn fill(api: &Arc<Api>, items: &mut [Item]) {
    let mut run = tokio::task::JoinSet::new();
    for (n, i) in items.iter().enumerate().filter(|x| x.1.peers.is_none()).take(100) { let (api, ih) = (api.clone(), i.ih); run.spawn(async move { (n, api.torrent(ih).await) }); }
    while let Some(r) = run.join_next().await { if let Ok((n, Ok(t))) = r { (items[n].size, items[n].peers) = (t["size"].as_u64().unwrap_or(0), t["peers"].as_u64().map(|p| p as u32)); } }
}

async fn rss(api: &Arc<Api>, sid: u64, base: &str) -> Result<String> {
    if !api.node.social.subscriptions().iter().any(|s| s.0 == sid) { bail!("no such subscription"); }
    let mut v: Vec<Item> = vec![];
    for e in api.node.social.since(0).iter().rev().filter(|e| e.sid == sid) {
        match &e.news {
            News::Torrent(h) => v.push(Item { ih: h.ih, name: h.name.clone(), size: h.size, peers: Some(h.peers), time: h.time }),
            News::Release(r) => v.extend(of_release(r)),
            _ => {}
        }
    }
    let mut had = std::collections::HashSet::new();
    v.retain(|i| had.insert(i.ih));
    v.truncate(100);
    fill(api, &mut v).await;
    Ok(feed("bdx", base, &v, 8000))
}

async fn torznab(api: &Arc<Api>, q: &HashMap<String, String>, base: &str) -> Result<String> {
    let get = |k: &str| q.get(k).map(|v| v.trim()).filter(|v| !v.is_empty());
    let t = get("t").unwrap_or("search");
    if t == "caps" {
        return Ok(format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<caps><server title=\"bdx\" url=\"{base}\"/><limits max=\"100\" default=\"100\"/><searching><search available=\"yes\" supportedParams=\"q\"/><tv-search available=\"yes\" supportedParams=\"q,season,ep,imdbid,tvdbid,tmdbid\"/><movie-search available=\"yes\" supportedParams=\"q,imdbid,tmdbid\"/><music-search available=\"yes\" supportedParams=\"q,artist,album\"/><book-search available=\"yes\" supportedParams=\"q,author,title\"/></searching><categories><category id=\"2000\" name=\"Movies\"/><category id=\"3000\" name=\"Audio\"/><category id=\"5000\" name=\"TV\"/><category id=\"7000\" name=\"Books\"/><category id=\"8000\" name=\"Other\"/></categories></caps>\n"));
    }
    let category = match t { "tvsearch" => 5000, "movie" => 2000, "music" => 3000, "book" => 7000, "search" => 8000, _ => return Ok("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<error code=\"202\" description=\"No such function\"/>\n".into()) };
    let limit = get("limit").and_then(|l| l.parse().ok()).unwrap_or(100usize).clamp(1, 100);
    let num = |k: &str| get(k).and_then(|v| v.trim_start_matches(['S', 's', 'E', 'e']).parse::<i64>().ok());
    let (season, ep) = (num("season"), num("ep"));
    let mut items = vec![];
    // by the number of a work: only cards of releases know it
    let ids = [("imdbid", "ids.imdb"), ("tvdbid", "ids.tvdb"), ("tmdbid", if t == "movie" { "ids.tmdb-movie" } else { "ids.tmdb-tv" })];
    for (k, f) in ids {
        let Some(v) = get(k) else { continue };
        let v = if k == "imdbid" && !v.starts_with("tt") { format!("tt{v}") } else { v.to_string() };
        let mut w = Want { conds: vec![Cond { field: f.into(), op: Op::Is, value: B::str(&v) }], ..Default::default() };
        if let Some(s) = season { w.conds.push(Cond { field: "season".into(), op: Op::Is, value: B::Int(s) }); }
        for r in api.node.social.find(&w, limit).await.0 { items.extend(of_release(&r)); }
        if let (Some(s), Some(e)) = (season, ep) { let x = format!("S{s:02}E{e:02}"); items.retain(|i| i.name.contains(&x)); }
        break;
    }
    let mut text: Vec<String> = ["q", "artist", "album", "author", "title"].iter().filter_map(|k| get(k)).map(String::from).collect();
    match (season, ep) { (Some(s), Some(e)) => text.push(format!("s{s:02}e{e:02}")), (Some(s), None) => text.push(format!("s{s:02}")), _ => {} }
    // Prowlarr and others try an empty query to see whether the indexer works
    let empty = ["q", "artist", "album", "author", "title"].iter().all(|k| get(k).is_none());
    if !empty { for h in api.node.find(&text.join(" "), limit).await.hits { items.push(Item { ih: h.ih, name: h.name, size: h.size, peers: Some(h.peers), time: h.time }); } }
    let mut had = std::collections::HashSet::new();
    items.retain(|i| had.insert(i.ih));
    items.truncate(limit);
    fill(api, &mut items).await;
    Ok(feed("bdx", base, &items, category))
}

fn page(v: &Value) -> String {
    let t = |k: &str| esc(v[k].as_str().unwrap_or(""));
    let files: String = v["files"].as_array().into_iter().flatten().map(|f| format!("<tr><td>{}</td><td>{}</td></tr>", esc(f["path"].as_str().unwrap_or("")), f["size"])).collect();
    format!("<!doctype html><meta charset=utf-8><title>{0}</title><h1>{0}</h1><p><a href=\"{1}\">magnet</a> {2} bytes</p><table>{files}</table>", t("name"), t("magnet"), v["size"])
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn small_things() {
        assert_eq!(date(0), "Thu, 01 Jan 1970 00:00:00 +0000");
        assert_eq!(date(951_782_400), "Tue, 29 Feb 2000 00:00:00 +0000");
        assert_eq!(date(1_798_550_000), "Tue, 29 Dec 2026 13:13:20 +0000");
        assert_eq!(decode("a+b%20c%zz%d0%b0"), "a b c%zzа");
        assert_eq!(esc("<a&\"b\">"), "&lt;a&amp;&quot;b&quot;&gt;");
        assert!(same("ab", "ab") && !same("ab", "ac") && !same("", "a"));
    }
}
