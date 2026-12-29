use bdx_index::search::Query;
use bdx_net::Seg;
use bdx_node::store::*;
use std::collections::BTreeMap;
use std::path::PathBuf;

fn dir(n: &str) -> PathBuf { let d = std::env::temp_dir().join(format!("bdx-store-{n}-{}", std::process::id())); let _ = std::fs::remove_dir_all(&d); d }

struct R(u64);
impl R { fn n(&mut self, n: usize) -> usize { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; (self.0 >> 16) as usize % n } }

fn make(r: &mut R, i: u32, v: u32) -> bdx_index::build::Tor {
    let w = ["alpha", "beta", "gamma", "delta", "omega", "sigma", "kappa"];
    let mut ih = [0; 20];
    ih[..4].copy_from_slice(&(i.wrapping_mul(2654435761)).to_be_bytes());
    ih[4..8].copy_from_slice(&i.to_be_bytes());
    // some with more files than a group and more than a sector holds
    let n = match i % 50 { 0 => 700, 1 => 65, _ => 1 + r.n(5) };
    let files: Vec<_> = (0..n).map(|k| (format!("{}/{} {k} {:x}.mkv", w[r.n(7)], w[r.n(7)], r.n(1 << 40)), 1000 + r.n(1 << 30) as u64)).collect();
    tor(ih, &format!("{} {} n{i} v{v}", w[r.n(7)], w[r.n(7)]), 1 << 20, &files, r.n(1000) as u32, 1_700_000_000).unwrap()
}

/// The store against a plain map, with rebuilds, restarts, torn journals and leftovers of a killed build.
#[test]
fn as_a_map() {
    let d = dir("map");
    let mut r = R(77);
    let mut s = Store::open(&d).unwrap();
    s.set_seg(Seg { from: 0, len: 65536 }).unwrap();
    let mut want: BTreeMap<Ih, (Sum, Vec<u8>)> = BTreeMap::new();
    let mut made = vec![];
    for step in 0..4000u32 {
        match r.n(100) {
            0..=69 => { let t = make(&mut r, step, 0); made.push(step); want.insert(t.ih, (sum(&t), t.body().to_vec())); assert_eq!(s.put(t).unwrap(), Put::New); }
            70..=79 if !want.is_empty() => { let k = *want.keys().nth(r.n(want.len())).unwrap(); want.remove(&k); s.remove(&[k]).unwrap(); }
            80..=84 if !made.is_empty() => {
                let i = made[r.n(made.len())];
                let t = make(&mut r, i, step);
                match want.get(&t.ih) { Some(_) => assert_eq!(s.put(t.clone()).unwrap(), Put::Differs), None => {} }
                want.insert(t.ih, (sum(&t), t.body().to_vec()));
                s.replace(t).unwrap();
            }
            85..=89 if !want.is_empty() => { let k = *want.keys().nth(r.n(want.len())).unwrap(); s.set_peers(&[(k, r.n(5000) as u32)]).unwrap(); }
            90 => s.compact(r.n(4) == 0).unwrap(),
            91 => {
                drop(s);
                if r.n(2) == 0 {
                    // killed while writing the journal and while building
                    let j = std::fs::read_dir(&d).unwrap().map(|f| f.unwrap().path()).find(|p| p.to_string_lossy().contains("journal.")).unwrap();
                    use std::io::Write;
                    std::fs::OpenOptions::new().append(true).open(j).unwrap().write_all(&[200, 0, 0, 0, 1, 2, 3]).unwrap();
                    std::fs::create_dir_all(d.join("99999/tmp")).unwrap();
                    std::fs::write(d.join("state.new"), b"junk").unwrap();
                }
                s = Store::open(&d).unwrap();
            }
            _ => {}
        }
        if step % 400 == 399 {
            let got: BTreeMap<Ih, Sum> = (0..=65535u16).flat_map(|p| s.list(p)).collect();
            assert_eq!(got.len(), want.len());
            assert_eq!(s.len(), want.len());
            for (k, v) in &want { assert_eq!(got[k], v.0); let t = s.get(k).unwrap().unwrap(); assert_eq!(t.body(), v.1); }
            for q in ["alpha beta", "n77", "gamma kind:video", "omega -sigma", "\"kappa delta\""] {
                let q = Query::parse(q);
                let f = s.find(&q, Seg { from: 1000, len: 30000 }, 100_000).unwrap();
                let mut a: Vec<Ih> = f.hits.iter().map(|h| h.ih).collect();
                a.sort();
                let b: Vec<Ih> = want.keys().filter(|k| (1000..31000).contains(&part_of(k)) && !q.matches(&s.get(k).unwrap().unwrap().group()).is_empty()).copied().collect();
                if !f.more { assert_eq!(a, b); } else { assert!(a.iter().all(|x| b.contains(x))); }
            }
        }
    }
    // the same content, another history: the same digests
    let e = Store::open(&dir("other")).unwrap();
    e.set_seg(Seg { from: 0, len: 65536 }).unwrap();
    for k in want.keys() { assert_eq!(e.put(s.get(k).unwrap().unwrap()).unwrap(), Put::New); }
    let whole = Seg { from: 0, len: 65536 };
    assert_eq!(e.root(whole), s.root(whole));
    e.remove(&[*want.keys().next().unwrap()]).unwrap();
    assert_ne!(e.root(whole), s.root(whole));
    // a smaller segment: the rest is gone from sight and then from the disk
    s.set_seg(Seg { from: 60000, len: 10000 }).unwrap();
    let left = want.keys().filter(|k| s.seg().has(part_of(k))).count();
    s.compact(true).unwrap();
    assert_eq!((s.len(), s.all().len()), (left, left));
    assert_eq!(s.put(make(&mut r, 1, 0)).unwrap(), if s.seg().has(part_of(&make(&mut r, 1, 0).ih)) { Put::New } else { Put::Foreign });
    let _ = std::fs::remove_dir_all(&d);
}

/// Records keep coming while an index is being made.
#[test]
fn builds_beside() {
    let d = dir("beside");
    let s = Store::open(&d).unwrap();
    s.set_seg(Seg { from: 0, len: 65536 }).unwrap();
    std::thread::scope(|x| {
        x.spawn(|| for _ in 0..12 { s.compact(false).unwrap(); });
        let mut r = R(5);
        for i in 0..6000 {
            let t = make(&mut r, i * 50 + 7, 0);
            let k = t.ih;
            s.put(t).unwrap();
            if i % 3 == 0 { s.remove(&[k]).unwrap(); }
            if i % 9 == 0 { s.put(make(&mut r, i * 50 + 7, 1)).unwrap(); }
        }
    });
    let n = 4000 + 667;
    assert_eq!((s.len(), s.all().len()), (n, n));
    drop(s);
    let s = Store::open(&d).unwrap();
    assert_eq!((s.len(), s.all().len()), (n, n));
    s.compact(true).unwrap();
    assert_eq!((s.len(), s.all().len(), s.layers()), (n, n, 1));
    let _ = std::fs::remove_dir_all(&d);
}
