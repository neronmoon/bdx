//! Many UDP packets per system call (sendmmsg/recvmmsg). At 9000 packets/s one call per packet was ~40% of the crawler's CPU.
//! Other systems than Linux get the same functions with one call per packet.
use std::io;
use std::net::SocketAddr;
use tokio::net::UdpSocket;

/// packets per call at most
pub const BATCH: usize = 64;
/// longest packet taken: DHT messages fit in one Ethernet frame, longer ones come cut and don't decode
const LEN: usize = 4096;

/// Sends what the socket buffer takes; the rest is dropped, as UDP may. Returns for each packet whether it went out.
#[cfg(target_os = "linux")]
pub fn send(s: &UdpSocket, pk: &[(SocketAddr, &[u8])]) -> Vec<bool> {
    use std::os::fd::AsRawFd;
    let mut done = vec![false; pk.len()];
    let addrs: Vec<socket2::SockAddr> = pk.iter().map(|p| p.0.into()).collect();
    let mut iov: Vec<libc::iovec> = pk.iter().map(|p| libc::iovec { iov_base: p.1.as_ptr() as *mut _, iov_len: p.1.len() }).collect();
    let mut h: Vec<libc::mmsghdr> = (0..pk.len()).map(|i| {
        // SAFETY: an all-zero mmsghdr is valid; the pointers set below outlive the calls
        let mut m: libc::mmsghdr = unsafe { std::mem::zeroed() };
        m.msg_hdr.msg_name = addrs[i].as_ptr() as *mut _;
        m.msg_hdr.msg_namelen = addrs[i].len() as _;
        m.msg_hdr.msg_iov = &mut iov[i];
        m.msg_hdr.msg_iovlen = 1;
        m
    }).collect();
    let mut i = 0;
    while i < h.len() {
        let n = (h.len() - i).min(BATCH);
        // SAFETY: h[i..i + n] are initialised headers whose name and iov point into addrs, iov and pk
        let r = s.try_io(tokio::io::Interest::WRITABLE, || match unsafe { libc::sendmmsg(s.as_raw_fd(), h[i..].as_mut_ptr(), n as _, libc::MSG_DONTWAIT as _) } {
            -1 => Err(io::Error::last_os_error()),
            k => Ok(k as usize),
        });
        match r {
            Ok(k) => { done[i..i + k].fill(true); i += k.max(1); }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            // about the first packet only (no route, refused by the firewall): go on with the next one
            Err(_) => i += 1,
        }
    }
    done
}

#[cfg(not(target_os = "linux"))]
pub fn send(s: &UdpSocket, pk: &[(SocketAddr, &[u8])]) -> Vec<bool> { pk.iter().map(|p| s.try_send_to(p.1, p.0).is_ok()).collect() }

pub struct Rx { buf: Vec<u8> }

impl Rx {
    pub fn new() -> Rx { Rx { buf: vec![0; BATCH * LEN] } }

    /// Takes the packets already waiting, BATCH at most; f gets each one. Returns how many there were (0: none waiting).
    #[cfg(target_os = "linux")]
    pub fn recv(&mut self, s: &UdpSocket, mut f: impl FnMut(SocketAddr, &[u8])) -> usize {
        use std::os::fd::AsRawFd;
        // SAFETY: all-zero is valid for these C structs
        let mut names: Vec<libc::sockaddr_storage> = vec![unsafe { std::mem::zeroed() }; BATCH];
        let mut iov: Vec<libc::iovec> = self.buf.chunks_mut(LEN).map(|c| libc::iovec { iov_base: c.as_mut_ptr() as *mut _, iov_len: LEN }).collect();
        let mut h: Vec<libc::mmsghdr> = (0..BATCH).map(|i| {
            // SAFETY: as above; the pointers set below outlive the call
            let mut m: libc::mmsghdr = unsafe { std::mem::zeroed() };
            m.msg_hdr.msg_name = &mut names[i] as *mut _ as *mut _;
            m.msg_hdr.msg_namelen = std::mem::size_of::<libc::sockaddr_storage>() as _;
            m.msg_hdr.msg_iov = &mut iov[i];
            m.msg_hdr.msg_iovlen = 1;
            m
        }).collect();
        // SAFETY: BATCH initialised headers, each with its own name and buffer
        let r = s.try_io(tokio::io::Interest::READABLE, || match unsafe { libc::recvmmsg(s.as_raw_fd(), h.as_mut_ptr(), BATCH as _, libc::MSG_DONTWAIT as _, std::ptr::null_mut()) } {
            -1 => Err(io::Error::last_os_error()),
            k => Ok(k as usize),
        });
        let n = r.unwrap_or(0);
        for i in 0..n {
            if let Some(a) = addr(&names[i]) { f(a, &self.buf[i * LEN..i * LEN + (h[i].msg_len as usize).min(LEN)]); }
        }
        n
    }

    #[cfg(not(target_os = "linux"))]
    pub fn recv(&mut self, s: &UdpSocket, mut f: impl FnMut(SocketAddr, &[u8])) -> usize {
        let mut k = 0;
        while k < BATCH { let Ok((n, a)) = s.try_recv_from(&mut self.buf[..LEN]) else { break }; f(a, &self.buf[..n]); k += 1; }
        k
    }
}

#[cfg(target_os = "linux")]
fn addr(s: &libc::sockaddr_storage) -> Option<SocketAddr> {
    match s.ss_family as i32 {
        // SAFETY: the family says which struct the kernel wrote; sockaddr_storage is large and aligned enough for both
        libc::AF_INET => { let a = unsafe { &*(s as *const _ as *const libc::sockaddr_in) }; Some(SocketAddr::from((u32::from_be(a.sin_addr.s_addr).to_be_bytes(), u16::from_be(a.sin_port)))) }
        libc::AF_INET6 => { let a = unsafe { &*(s as *const _ as *const libc::sockaddr_in6) }; Some(SocketAddr::from((a.sin6_addr.s6_addr, u16::from_be(a.sin6_port)))) }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn round_trip(ip: &str) {
        let a = UdpSocket::bind((ip, 0)).await.unwrap();
        let b = UdpSocket::bind((ip, 0)).await.unwrap();
        let to = b.local_addr().unwrap();
        // more than one batch, less than a default socket buffer
        let data: Vec<Vec<u8>> = (0..80u32).map(|i| { let mut v = i.to_be_bytes().to_vec(); v.resize(4 + i as usize * 12, i as u8); v }).collect();
        let pk: Vec<(SocketAddr, &[u8])> = data.iter().map(|d| (to, &d[..])).collect();
        a.writable().await.unwrap();
        assert!(send(&a, &pk).iter().all(|x| *x));
        let (mut rx, mut got) = (Rx::new(), vec![]);
        while got.len() < 80 {
            tokio::time::timeout(std::time::Duration::from_secs(5), b.readable()).await.expect("all packets arrive").unwrap();
            rx.recv(&b, |from, d| { assert_eq!(from, a.local_addr().unwrap()); got.push(d.to_vec()); });
        }
        assert_eq!(got, data);
        assert_eq!(rx.recv(&b, |_, _| panic!("nothing left")), 0);
    }

    #[tokio::test]
    async fn packets_arrive_whole_and_in_order() { round_trip("127.0.0.1").await; }

    #[tokio::test]
    async fn ipv6_too() { if std::net::UdpSocket::bind("[::1]:0").is_ok() { round_trip("::1").await; } }

    #[tokio::test]
    async fn a_bad_address_does_not_stop_the_rest() {
        let a = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        a.writable().await.unwrap();
        let ok = b.local_addr().unwrap();
        // port 0 is refused by the kernel
        assert_eq!(send(&a, &[(ok, b"1"), ("127.0.0.1:0".parse().unwrap(), b"2"), (ok, b"3")]), [true, false, true]);
    }
}
