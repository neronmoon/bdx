//! The bdx index: a set of static files that answers a query with a few reads, from a disk or over HTTP.
//!
//! A segment covers a range of infohashes. Its files:
//!   terms.bin  pages of 2 KB by the hash of a word: how many groups have it, the groups or where their list is
//!   post.bin   the lists: blocks of up to 1024 group numbers
//!   rec.bin    sectors of 8 KB with groups: up to 64 files of one torrent with everything known about it
//!   tor.bin    u32 per torrent: its first group
//!   live.bin   u8 per torrent: peers, logarithmic
//!   hint.bin   pages by a word less one letter: the words it may stand for
//!   seg.json   counts and numbers of pages
//! Torrents are numbered from the most popular one, and groups follow them: the start of any list is what people want.
pub mod addr;
pub mod banned;
pub mod bencode;
pub mod build;
pub mod circle;
pub mod codec;
pub mod dump;
pub mod fields;
pub mod json;
pub mod records;
pub mod search;
pub mod text;
pub mod torrent;
pub mod v1;
pub mod vary;
pub mod way;
mod ucd;
