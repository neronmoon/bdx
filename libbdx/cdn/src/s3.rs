//! Files for a copy go to a store that speaks S3; signature version 4.
use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub struct S3 { http: reqwest::Client, /// https://host/bucket/prefix
    base: String, id: String, secret: String, region: String }

fn hex(b: &[u8]) -> String { b.iter().map(|x| format!("{x:02x}")).collect() }

fn hmac(key: &[u8], m: &[u8]) -> [u8; 32] {
    let mut k = [0; 64];
    if key.len() > 64 { k[..32].copy_from_slice(&Sha256::digest(key)); } else { k[..key.len()].copy_from_slice(key); }
    let inner = Sha256::new().chain_update(k.map(|b| b ^ 0x36)).chain_update(m).finalize();
    Sha256::new().chain_update(k.map(|b| b ^ 0x5c)).chain_update(inner).finalize().into()
}

/// 20130524T000000Z
fn stamp(secs: u64) -> String {
    // days since 1970 as a date, after Howard Hinnant
    let z = (secs / 86400) as i64 + 719468;
    let (era, doe) = (z / 146097, z % 146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (d, m) = (doy - (153 * mp + 2) / 5 + 1, if mp < 10 { mp + 3 } else { mp - 9 });
    format!("{:04}{m:02}{d:02}T{:02}{:02}{:02}Z", yoe + era * 400 + (m <= 2) as i64, secs / 3600 % 24, secs / 60 % 60, secs % 60)
}

/// The Authorization header; heads: name in small letters and value, in the order of names, host and x-amz-date among them.
fn sign(s: (&str, &str, &str), method: &str, path: &str, heads: &[(&str, &str)], body: &str) -> String {
    let (id, secret, region) = s;
    let when = heads.iter().find(|h| h.0 == "x-amz-date").unwrap().1;
    let names = heads.iter().map(|h| h.0).collect::<Vec<_>>().join(";");
    let list: String = heads.iter().map(|h| format!("{}:{}\n", h.0, h.1)).collect();
    let scope = format!("{}/{region}/s3/aws4_request", &when[..8]);
    let what = format!("AWS4-HMAC-SHA256\n{when}\n{scope}\n{}", hex(&Sha256::digest(format!("{method}\n{path}\n\n{list}\n{names}\n{body}"))));
    let key = [&when[..8], region, "s3", "aws4_request"].iter().fold(format!("AWS4{secret}").into_bytes(), |k, x| hmac(&k, x.as_bytes()).to_vec());
    format!("AWS4-HMAC-SHA256 Credential={id}/{scope},SignedHeaders={names},Signature={}", hex(&hmac(&key, what.as_bytes())))
}

impl S3 {
    pub fn new(base: &str, id: &str, secret: &str, region: &str, way: &crate::Way) -> Result<S3> {
        // the names of our files need no escaping, so neither may the prefix
        let rest = base.strip_prefix("https://").or(base.strip_prefix("http://127.0.0.1:")).context("only https")?;
        ensure!(rest.contains('/') && rest.bytes().all(|c| c.is_ascii_alphanumeric() || b"-_.~/:".contains(&c)), "a bad address of a store");
        Ok(S3 { http: crate::client(way)?.user_agent("bdx").connect_timeout(Duration::from_secs(10)).timeout(Duration::from_secs(600)).build()?, base: base.trim_end_matches('/').into(), id: id.into(), secret: secret.into(), region: region.into() })
    }

    async fn send(&self, method: &str, name: &str, body: Vec<u8>, cache: Option<&str>) -> Result<()> {
        let url = format!("{}/{name}", self.base);
        let (host, path) = url.split_once("://").unwrap().1.split_once('/').context("no bucket")?;
        let sum = hex(&Sha256::digest(&body));
        let mut err = None;
        for i in 0..5u32 {
            if i > 0 { tokio::time::sleep(Duration::from_secs(1 << i)).await; }
            let when = stamp(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs());
            let mut heads = vec![("host", host), ("x-amz-content-sha256", &sum[..]), ("x-amz-date", &when[..])];
            if let Some(c) = cache { heads.insert(0, ("cache-control", c)); }
            let mut q = self.http.request(method.parse()?, &url).header("authorization", sign((&self.id, &self.secret, &self.region), method, &format!("/{path}"), &heads, &sum));
            for (k, v) in &heads { if *k != "host" { q = q.header(*k, *v); } }
            // an empty body goes without a length otherwise, and a store refuses that
            if body.is_empty() && method == "PUT" { q = q.header("content-length", "0"); }
            match q.body(body.clone()).send().await {
                Ok(r) if r.status().is_success() || method == "DELETE" && r.status().as_u16() == 404 => return Ok(()),
                // refused for good: asking again will not help
                Ok(r) if r.status().is_client_error() && !matches!(r.status().as_u16(), 408 | 429) => anyhow::bail!("{name}: HTTP {}", r.status()),
                Ok(r) => err = Some(anyhow::anyhow!("{name}: HTTP {}", r.status())),
                Err(e) => err = Some(e.into()),
            }
        }
        Err(err.unwrap())
    }

    pub async fn put(&self, name: &str, body: Vec<u8>, cache: &str) -> Result<()> { self.send("PUT", name, body, Some(cache)).await }
    pub async fn delete(&self, name: &str) -> Result<()> { self.send("DELETE", name, vec![], None).await }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// The example from the documentation of S3.
    #[test]
    fn signature() {
        assert_eq!((stamp(1369353600), stamp(951782399), stamp(951868800)), ("20130524T000000Z".into(), "20000228T235959Z".into(), "20000301T000000Z".into()));
        let empty = hex(&Sha256::digest(b""));
        let a = sign(("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "us-east-1"), "GET", "/test.txt", &[("host", "examplebucket.s3.amazonaws.com"), ("range", "bytes=0-9"), ("x-amz-content-sha256", &empty), ("x-amz-date", "20130524T000000Z")], &empty);
        assert!(a.ends_with("SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"), "{a}");
    }
}
