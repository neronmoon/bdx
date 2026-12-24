//! bdx-bt: a small BitTorrent client library made for streaming one file of a torrent as it downloads.
//!
//! - peers come from the DHT (iterative get_peers, BEP 5) and UDP trackers (BEP 15), metadata from peers (BEP 9/10);
//! - a reader of a file position gets every 16 KiB block the moment it arrives, before the piece is verified;
//! - blocks right after each reader position go first; a late one is requested again from another peer;
//! - pieces are SHA-1 checked when complete and kept in a sparse cache file, so a replay is local.
//! The library only downloads (it never unchokes anyone).

pub mod bencode;
pub mod dht;
pub mod tracker;
pub mod peer;
pub mod torrent;
pub mod session;
pub mod http;
pub mod mse;
pub mod utp;
pub mod group;

/// Any byte stream a peer connection runs over (TCP, uTP, MSE-wrapped).
pub trait Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> Io for T {}

pub use session::Session;
pub use torrent::{Info, Status, Torrent};

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub fn unhex(s: &str) -> Option<[u8; 20]> {
    if s.len() != 40 { return None; }
    let mut o = [0u8; 20];
    for i in 0..20 { o[i] = u8::from_str_radix(s.get(2 * i..2 * i + 2)?, 16).ok()?; }
    Some(o)
}
