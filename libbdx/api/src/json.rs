//! JSON on one side, bencode on the other. Hashes are hex in JSON and bytes in bencode.
use anyhow::{bail, Context, Result};
use bdx_index::bencode::B;
use serde_json::{json, Value};

pub fn hex(b: &[u8]) -> String { b.iter().map(|x| format!("{x:02x}")).collect() }
pub fn unhex(s: &str) -> Option<Vec<u8>> { if s.len() % 2 != 0 || !s.is_ascii() { return None; } (0..s.len() / 2).map(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).ok()).collect() }
pub fn key_in(s: &str) -> Option<[u8; 20]> { unhex(s)?.try_into().ok() }

pub fn fields_in(v: &Value) -> Result<B> { read(v, "") }

fn read(v: &Value, name: &str) -> Result<B> {
    Ok(match v {
        // bencode has neither: a field that is not there says as much
        Value::Null => bail!("{name}: null"),
        Value::Bool(b) => B::Int(*b as i64),
        Value::Number(n) => B::Int(n.as_i64().with_context(|| format!("{name}: only whole numbers"))?),
        Value::String(s) if name == "ih" => B::str(key_in(s).context("a bad ih")?),
        Value::String(s) => B::str(s),
        // [kind of the relation, rid]
        Value::Array(l) if name == "related" => B::List(l.iter().map(|x| Ok(B::List(vec![B::str(x[0].as_str().context("a bad relation")?), B::str(x[1].as_str().and_then(key_in).context("a bad relation")?)]))).collect::<Result<_>>()?),
        Value::Array(l) => B::List(l.iter().map(|x| read(x, "")).collect::<Result<_>>()?),
        Value::Object(m) => B::Dict(m.iter().filter(|x| !x.1.is_null()).map(|(k, v)| Ok((k.as_bytes().to_vec(), read(v, k)?))).collect::<Result<_>>()?),
    })
}

pub fn fields_out(b: &B) -> Value { show(b, "") }

fn show(b: &B, name: &str) -> Value {
    match b {
        B::Int(n) => json!(n),
        B::Bytes(b) if name == "ih" => json!(hex(b)),
        B::Bytes(b) => match std::str::from_utf8(b) { Ok(s) => json!(s), Err(_) => json!(hex(b)) },
        B::List(l) if name == "related" => l.iter().map(|x| match x.list() { Some([k, r]) => json!([show(k, ""), hex(r.bytes().unwrap_or(b""))]), _ => json!(null) }).collect(),
        B::List(l) => l.iter().map(|x| show(x, "")).collect(),
        B::Dict(d) => Value::Object(d.iter().map(|(k, v)| { let k = String::from_utf8_lossy(k).into_owned(); let v = show(v, &k); (k, v) }).collect()),
    }
}
