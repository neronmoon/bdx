//! line CONFIG: every line of the input is "method parameters", every answer is a line. The same as line.c, from Rust.
use std::io::{BufRead, Write};
use std::time::Duration;

fn main() -> anyhow::Result<()> {
    let c = serde_json::from_str(&std::env::args().nth(1).expect("line CONFIG"))?;
    let rt = tokio::runtime::Runtime::new()?;
    let api = { let _in = rt.enter(); bdx::Api::start(&c)? };
    let mut rx = api.node.social.events.subscribe();
    for l in std::io::stdin().lock().lines() {
        let l = l?;
        let (m, p) = l.split_once(' ').unwrap_or((&l, "{}"));
        let a = if m == "next" {
            let e = rt.block_on(async { tokio::time::timeout(Duration::from_millis(p.parse().unwrap()), rx.recv()).await });
            e.ok().and_then(|e| e.ok()).map_or("null".into(), |e| bdx::event(&e).to_string())
        } else { rt.block_on(api.call(m, &serde_json::from_str(p)?)).unwrap_or_else(|e| serde_json::json!({ "error": format!("{e:#}") })).to_string() };
        println!("{a}");
        std::io::stdout().flush()?;
    }
    let _in = rt.enter();
    api.node.stop();
    Ok(())
}
