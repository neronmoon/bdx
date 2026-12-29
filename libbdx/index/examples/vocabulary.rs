//! vocabulary DIR PREFIX...: words of an index that begin so.
use bdx_index::search::{Disk, Search};

fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let (d, m) = Disk::open(a[1].as_ref())?;
    let t = std::time::Instant::now();
    let v = Search::new(&d, &m).vocabulary()?;
    println!("{} words in {:?}, {} MB", v.len(), t.elapsed(), v.iter().map(|w| w.0.len() + 20).sum::<usize>() >> 20);
    for p in &a[2..] {
        let mut w: Vec<_> = v[v.partition_point(|x| *x.0 < **p)..].iter().take_while(|x| x.0.starts_with(p.as_str())).collect();
        w.sort_by_key(|x| std::cmp::Reverse(x.1));
        println!("{p}: {:?}", w.iter().take(8).collect::<Vec<_>>());
    }
    Ok(())
}
