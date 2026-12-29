//! inspect PATH...: what files say about themselves.
fn main() { for p in std::env::args().skip(1) { match bdx::inspect(p.as_ref()) { Ok(v) => println!("{v}"), Err(e) => println!("{{\"error\":{:?}}}", e.to_string()) } } }
