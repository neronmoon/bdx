//! Bloom filter of known infohashes: a collector publishes it, crawlers skip metadata it already has.
//! Format: b"BDXF1", k (u8), m (u64 LE, bits), then m/8 bytes. Infohashes are uniform, so probe positions come
//! straight from their bytes (double hashing over two 64-bit words). 10 bits and 7 probes per key: ~0.8% false positives.
pub struct Bloom {
    k: u64,
    m: u64,
    bits: Vec<u8>,
}

impl Bloom {
    pub fn new(n: usize) -> Bloom {
        let m = ((n.max(1000) as u64) * 10 + 63) / 64 * 64;
        Bloom { k: 7, m, bits: vec![0; (m / 8) as usize] }
    }
    fn pos(&self, ih: &[u8; 20], i: u64) -> u64 {
        let h1 = u64::from_le_bytes(ih[0..8].try_into().unwrap());
        let h2 = u64::from_le_bytes(ih[8..16].try_into().unwrap()) | 1;
        h1.wrapping_add(i.wrapping_mul(h2)) % self.m
    }
    pub fn add(&mut self, ih: &[u8; 20]) {
        for i in 0..self.k {
            let p = self.pos(ih, i);
            self.bits[(p / 8) as usize] |= 1 << (p % 8);
        }
    }
    pub fn has(&self, ih: &[u8; 20]) -> bool {
        (0..self.k).all(|i| { let p = self.pos(ih, i); self.bits[(p / 8) as usize] & (1 << (p % 8)) != 0 })
    }
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut o = b"BDXF1".to_vec();
        o.push(self.k as u8);
        o.extend_from_slice(&self.m.to_le_bytes());
        o.extend_from_slice(&self.bits);
        o
    }
    pub fn from_bytes(b: &[u8]) -> Option<Bloom> {
        if b.len() < 14 || &b[..5] != b"BDXF1" { return None; }
        let k = b[5] as u64;
        let m = u64::from_le_bytes(b[6..14].try_into().ok()?);
        if k == 0 || m == 0 || m % 8 != 0 || b.len() as u64 != 14 + m / 8 { return None; }
        Some(Bloom { k, m, bits: b[14..].to_vec() })
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn roundtrip_and_rate() {
        let mut b = super::Bloom::new(20000);
        let key = |i: u32| -> [u8; 20] { use sha1::Digest; sha1::Sha1::digest(i.to_le_bytes()).into() };
        for i in 0..20000 { b.add(&key(i)); }
        let b = super::Bloom::from_bytes(&b.to_bytes()).unwrap();
        assert!((0..20000).all(|i| b.has(&key(i))));
        let fp = (20000..120000).filter(|&i| b.has(&key(i))).count();
        assert!(fp < 1500, "false positives {fp} of 100000");
    }
}
