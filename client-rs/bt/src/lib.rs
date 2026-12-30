//! bdx-bt: a small BitTorrent client library made for streaming one file of a torrent as it downloads.
//!
//! - peers come from the DHT (iterative get_peers, BEP 5) and UDP trackers (BEP 15), metadata from peers (BEP 9/10);
//! - a reader of a file position gets every 16 KiB block the moment it arrives, before the piece is verified;
//! - blocks right after each reader position go first; a late one is requested again from another peer;
//! - v1, v2 (BEP 52) and hybrid torrents; a v2 one goes by the first 20 bytes of its SHA-256;
//! - pieces are checked against their hashes when complete and kept in a sparse cache file, so a replay is local.
//! - peers find us too: we announce our uTP port, take incoming connections, and keep our NAT open for peers we could not reach.
//! - while a file downloads we give back up to 1 MB/s (`torrent::set_upload`, 0 = off); a finished torrent uploads nothing.

pub mod bencode;
pub mod os;
pub mod dht;
pub mod tracker;
pub mod peer;
pub mod torrent;
pub mod session;
pub mod http;
pub mod mse;
pub mod utp;
pub mod group;
pub mod share;
pub mod v2;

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
