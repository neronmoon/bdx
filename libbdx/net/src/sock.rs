//! One UDP port for everything: QUIC, DHT and the small packets that open a way through NAT.
//! Packets are told apart by their first two bytes: ids of our QUIC connections begin with a byte from 0x80 on, and a DHT
//! message ("d1:") or uTP never has such a byte in the second place.
use quinn::udp::{RecvMeta, Transmit};
use quinn::{AsyncUdpSocket, Runtime, TokioRuntime, UdpPoller};
use std::collections::HashMap;
use std::io::{self, IoSliceMut};
use std::net::{IpAddr, Ipv6Addr, SocketAddr, UdpSocket};
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll, Waker};
use std::time::Instant;
use tokio::sync::mpsc;

/// A packet that is not QUIC, and the number of the socket it came to.
pub type Raw = (SocketAddr, usize, Vec<u8>);

struct Sock { quic: Arc<dyn AsyncUdpSocket>, raw: UdpSocket, v6: bool, since: Instant }

pub struct Mux {
    /// The first is the main one. More are open for a while when a router gives every connection a port of its own.
    socks: RwLock<Vec<Option<Sock>>>,
    routes: RwLock<HashMap<SocketAddr, usize>>,
    wakers: Mutex<Option<Waker>>,
    out: mpsc::UnboundedSender<Raw>,
}

impl std::fmt::Debug for Mux { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("Mux") } }

pub fn plain(a: SocketAddr) -> SocketAddr { SocketAddr::new(a.ip().to_canonical(), a.port()) }

fn is_quic(b: &[u8]) -> bool { b.len() > 20 && (b[0] & 0x80 != 0 || b[0] & 0x40 != 0 && b[1] & 0x80 != 0) }

fn open(port: u16) -> io::Result<(UdpSocket, bool)> {
    use socket2::{Domain, Protocol, Socket, Type};
    // both kinds of addresses on one socket where the system can do it
    let both = || -> io::Result<UdpSocket> {
        let s = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP))?;
        s.set_only_v6(false)?;
        s.bind(&SocketAddr::from((Ipv6Addr::UNSPECIFIED, port)).into())?;
        Ok(s.into())
    };
    let (s, v6) = match both() { Ok(s) => (s, true), Err(_) => (UdpSocket::bind(("0.0.0.0", port))?, false) };
    s.set_nonblocking(true)?;
    Ok((s, v6))
}

impl Sock {
    fn new(port: u16) -> io::Result<Sock> {
        let (s, v6) = open(port)?;
        let raw = s.try_clone()?;
        let _ = socket2::SockRef::from(&s).set_recv_buffer_size(if port == 0 { 64 << 10 } else { 2 << 20 });
        Ok(Sock { quic: TokioRuntime.wrap_udp_socket(s)?, raw, v6, since: Instant::now() })
    }
    fn to(&self, a: SocketAddr) -> SocketAddr {
        match a { SocketAddr::V4(x) if self.v6 => SocketAddr::new(IpAddr::V6(x.ip().to_ipv6_mapped()), x.port()), a => a }
    }
}

impl Mux {
    pub fn bind(port: u16) -> io::Result<(Arc<Mux>, mpsc::UnboundedReceiver<Raw>)> {
        let (out, rx) = mpsc::unbounded_channel();
        // port 0: any, but buffers of the main socket are still large
        let s = Sock::new(port)?;
        let _ = socket2::SockRef::from(&s.raw).set_recv_buffer_size(2 << 20);
        let _ = socket2::SockRef::from(&s.raw).set_send_buffer_size(1 << 20);
        Ok((Arc::new(Mux { socks: RwLock::new(vec![Some(s)]), routes: Default::default(), wakers: Default::default(), out }), rx))
    }

    pub fn port(&self) -> u16 { self.local_addr().map_or(0, |a| a.port()) }

    /// Sends a packet that is not QUIC.
    pub fn send(&self, from: usize, to: SocketAddr, b: &[u8]) -> io::Result<()> {
        let s = self.socks.read().unwrap();
        let Some(Some(s)) = s.get(from) else { return Err(io::ErrorKind::NotConnected.into()) };
        s.raw.send_to(b, s.to(to)).map(|_| ())
    }

    /// Opens more ports; returns their numbers.
    pub fn more(&self, n: usize) -> Vec<usize> {
        let mut s = self.socks.write().unwrap();
        let ids = (0..n).map_while(|_| Sock::new(0).ok()).map(|x| {
            let at = (1..s.len()).find(|&i| s[i].is_none()).unwrap_or(s.len());
            if at == s.len() { s.push(Some(x)) } else { s[at] = Some(x) }
            at
        }).collect();
        drop(s);
        if let Some(w) = self.wakers.lock().unwrap().take() { w.wake(); }
        ids
    }

    /// Packets for this address leave from this socket from now on.
    pub fn route(&self, to: SocketAddr, sock: usize) { let mut r = self.routes.write().unwrap(); if sock == 0 { r.remove(&to); } else { r.insert(to, sock); } }

    /// Closes extra sockets that nothing goes through; live: addresses of connections.
    pub fn tidy(&self, older: std::time::Duration, live: &std::collections::HashSet<SocketAddr>) {
        self.routes.write().unwrap().retain(|a, _| live.contains(a));
        let used: Vec<usize> = self.routes.read().unwrap().values().copied().collect();
        let mut s = self.socks.write().unwrap();
        for i in 1..s.len() { if s[i].as_ref().is_some_and(|x| x.since.elapsed() > older) && !used.contains(&i) { s[i] = None; } }
        while s.len() > 1 && s.last().unwrap().is_none() { s.pop(); }
    }

    /// Hands over what is not QUIC; returns whether anything else is left.
    fn sift(&self, sock: usize, from: SocketAddr, b: &mut [u8], m: &mut RecvMeta) -> bool {
        // packets of one length from one address may come glued together
        let stride = m.stride.max(1);
        let mut keep = 0;
        let mut at = 0;
        while at < m.len {
            let end = (at + stride).min(m.len);
            if is_quic(&b[at..end]) { if keep != at { b.copy_within(at..end, keep); } keep += end - at; }
            else if end > at { let _ = self.out.send((from, sock, b[at..end].to_vec())); }
            at = end;
        }
        m.len = keep;
        keep > 0
    }
}

impl AsyncUdpSocket for Mux {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> { self.socks.read().unwrap()[0].as_ref().unwrap().quic.clone().create_io_poller() }

    fn try_send(&self, t: &Transmit) -> io::Result<()> {
        let at = self.routes.read().unwrap().get(&plain(t.destination)).copied().unwrap_or(0);
        let socks = self.socks.read().unwrap();
        let s = socks.get(at).and_then(|s| s.as_ref()).unwrap_or(socks[0].as_ref().unwrap());
        // the system chooses the address to send from: the one a packet came to is not always there any more
        match s.quic.try_send(&Transmit { destination: s.to(t.destination), ecn: t.ecn, contents: t.contents, segment_size: t.segment_size, src_ip: None }) {
            // no way to this address now: the same as a lost packet, not the end of the endpoint
            Err(e) if e.kind() != io::ErrorKind::WouldBlock => Ok(()),
            Err(_) if at > 0 => Ok(()),
            r => r,
        }
    }

    fn poll_recv(&self, cx: &mut Context, bufs: &mut [IoSliceMut<'_>], meta: &mut [RecvMeta]) -> Poll<io::Result<usize>> {
        let socks: Vec<(usize, Arc<dyn AsyncUdpSocket>)> = self.socks.read().unwrap().iter().enumerate().filter_map(|(i, s)| Some((i, s.as_ref()?.quic.clone()))).collect();
        *self.wakers.lock().unwrap() = Some(cx.waker().clone());
        for (i, s) in socks {
            loop {
                let n = match s.poll_recv(cx, bufs, meta) {
                    Poll::Ready(Ok(n)) => n,
                    // an answer that nobody listens there (Windows says so to the sender)
                    Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::ConnectionReset => continue,
                    Poll::Ready(Err(e)) if i == 0 => return Poll::Ready(Err(e)),
                    _ => break,
                };
                let mut any = false;
                for (b, m) in bufs.iter_mut().zip(meta.iter_mut()).take(n) {
                    m.addr = plain(m.addr);
                    m.dst_ip = None;
                    any |= self.sift(i, m.addr, b, m);
                    if i > 0 && m.len > 0 && self.routes.read().unwrap().get(&m.addr) != Some(&i) { self.route(m.addr, i); }
                    // quinn keeps IPv4 addresses in the IPv6 form when the socket is an IPv6 one, and compares them
                    m.addr = self.socks.read().unwrap()[0].as_ref().unwrap().to(m.addr);
                }
                if any { return Poll::Ready(Ok(n)); }
            }
        }
        Poll::Pending
    }

    fn local_addr(&self) -> io::Result<SocketAddr> { self.socks.read().unwrap()[0].as_ref().unwrap().quic.local_addr() }
    fn max_transmit_segments(&self) -> usize { self.socks.read().unwrap()[0].as_ref().unwrap().quic.max_transmit_segments() }
    fn max_receive_segments(&self) -> usize { self.socks.read().unwrap()[0].as_ref().unwrap().quic.max_receive_segments() }
    fn may_fragment(&self) -> bool { self.socks.read().unwrap()[0].as_ref().unwrap().quic.may_fragment() }
}

/// Ids of connections that begin with a byte from 0x80 on.
pub struct Cids;

impl quinn::ConnectionIdGenerator for Cids {
    fn generate_cid(&mut self) -> quinn::ConnectionId { let mut b: [u8; 8] = rand::random(); b[0] |= 0x80; quinn::ConnectionId::new(&b) }
    fn cid_len(&self) -> usize { 8 }
    fn cid_lifetime(&self) -> Option<std::time::Duration> { None }
}

#[cfg(test)]
mod tests {
    #[test]
    fn kinds() {
        let long = |a: u8, b: u8| { let mut v = vec![0; 40]; v[0] = a; v[1] = b; v };
        assert!(super::is_quic(&long(0xc3, 0)) && super::is_quic(&long(0x64, 0x81)));
        assert!(!super::is_quic(b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping") && !super::is_quic(&long(0x41, 0)) && !super::is_quic(&long(0x01, 0x90)) && !super::is_quic(b"x"));
    }
}
