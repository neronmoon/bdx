//! layout_check < QUERIES: how many of them the wrong-layout check would change ($BDX_WORDS: the dictionary); prints those.
fn main() -> anyhow::Result<()> {
    let d = bdx_search::words::Words::open(std::path::Path::new(&std::env::var("BDX_WORDS")?))?;
    let (mut n, mut k) = (0, 0);
    for l in std::io::stdin().lines() {
        let l = l?;
        n += 1;
        if let Some(o) = d.layout(&l) { k += 1; if k <= 20 { println!("{l} -> {o}"); } }
    }
    println!("{k} of {n} changed, {:.3}%", k as f64 * 100.0 / n as f64);
    Ok(())
}
