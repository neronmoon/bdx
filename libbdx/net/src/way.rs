//! Sockets that keep to the way the user chose (bdx_index::way).
pub use bdx_index::way::Way;
use socket2::{Domain, Protocol, SockRef, Socket, Type};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use tokio::net::{TcpSocket, TcpStream};

fn device(s: SockRef, w: &Way) -> io::Result<()> {
    let Some(d) = &w.device else { return Ok(()) };
    #[cfg(any(target_os = "linux", target_os = "android"))]
    return s.bind_device(Some(d.as_bytes()));
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    { let _ = (s, d); Err(io::ErrorKind::Unsupported.into()) }
}

/// Behind a proxy a socket sees only this computer: UDP does not pass, and nothing may go past.
fn from(w: &Way) -> Option<IpAddr> { if w.proxy.is_some() { Some(Ipv4Addr::LOCALHOST.into()) } else { w.ip } }

/// For both kinds of addresses where the system can do it; the second: whether it is an IPv6 one.
pub fn udp(w: &Way, port: u16) -> io::Result<(UdpSocket, bool)> {
    let open = |ip: IpAddr| -> io::Result<UdpSocket> {
        let s = Socket::new(if ip.is_ipv4() { Domain::IPV4 } else { Domain::IPV6 }, Type::DGRAM, Some(Protocol::UDP))?;
        if ip.is_ipv6() { s.set_only_v6(false)?; }
        device(SockRef::from(&s), w)?;
        s.bind(&SocketAddr::new(ip, port).into())?;
        Ok(s.into())
    };
    match from(w) {
        Some(ip) => Ok((open(ip)?, ip.is_ipv6())),
        None => match open(Ipv6Addr::UNSPECIFIED.into()) { Ok(s) => Ok((s, true)), Err(_) => Ok((open(Ipv4Addr::UNSPECIFIED.into())?, false)) },
    }
}

/// For packets to addresses of this kind only.
pub fn udp_to(w: &Way, v4: bool) -> io::Result<UdpSocket> {
    let ip = from(w).unwrap_or(if v4 { Ipv4Addr::UNSPECIFIED.into() } else { Ipv6Addr::UNSPECIFIED.into() });
    if ip.is_ipv4() != v4 { return Err(io::ErrorKind::AddrNotAvailable.into()); }
    let s = UdpSocket::bind((ip, 0))?;
    device(SockRef::from(&s), w)?;
    Ok(s)
}

pub async fn udp_tokio(w: &Way) -> io::Result<tokio::net::UdpSocket> {
    let s = udp_to(w, true)?;
    s.set_nonblocking(true)?;
    tokio::net::UdpSocket::from_std(s)
}

pub async fn tcp(w: &Way, to: SocketAddr) -> io::Result<TcpStream> {
    if w.proxy.is_some() { return Err(io::ErrorKind::Unsupported.into()); }
    let s = if to.is_ipv4() { TcpSocket::new_v4()? } else { TcpSocket::new_v6()? };
    device(SockRef::from(&s), w)?;
    if let Some(ip) = w.ip { if ip.is_ipv4() != to.is_ipv4() { return Err(io::ErrorKind::AddrNotAvailable.into()); } s.bind((ip, 0).into())?; }
    s.connect(to).await
}

/// host:port; every address of it in turn.
pub async fn tcp_host(w: &Way, host: &str) -> io::Result<TcpStream> {
    if w.proxy.is_some() { return Err(io::ErrorKind::Unsupported.into()); }
    let mut err = io::ErrorKind::NotFound.into();
    for a in tokio::net::lookup_host(host).await? { match tcp(w, a).await { Ok(s) => return Ok(s), Err(e) => err = e } }
    Err(err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    #[tokio::test]
    async fn keeps_to_it() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        let ip = |i: [u8; 4]| Way { ip: Some(Ipv4Addr::from(i).into()), ..Default::default() };
        assert_eq!(tcp(&ip([127, 0, 0, 1]), at).await.unwrap().local_addr().unwrap().ip(), Ipv4Addr::LOCALHOST);
        // an address that is not ours any more: nothing leaves, instead of leaving another way
        assert!(tcp(&ip([203, 0, 113, 7]), at).await.is_err() && udp(&ip([203, 0, 113, 7]), 0).is_err() && udp_to(&ip([203, 0, 113, 7]), true).is_err());
        assert!(tcp(&Way { ip: Some(Ipv6Addr::LOCALHOST.into()), ..Default::default() }, at).await.is_err());
        let p = Way { proxy: Some("socks5h://127.0.0.1:1".into()), ..Default::default() };
        assert!(tcp(&p, at).await.is_err() && tcp_host(&p, "localhost:1").await.is_err());
        assert_eq!(udp(&p, 0).unwrap().0.local_addr().unwrap().ip(), Ipv4Addr::LOCALHOST);
        if cfg!(target_os = "linux") {
            let d = |n: &str| Way { device: Some(n.into()), ..Default::default() };
            assert!(tcp(&d("lo"), at).await.is_ok());
            assert!(tcp(&d("no-such-one"), at).await.is_err() && udp(&d("no-such-one"), 0).is_err());
        }
    }
}
