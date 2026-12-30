//! Asks the home router to open our port: PCP, NAT-PMP, then UPnP. Many routers have one of them switched on.
use anyhow::{bail, Context, Result};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use crate::way::{self, Way};
use tokio::time::timeout;

/// For how long the port stays open unless asked again.
pub const LEASE: u32 = 7200;
const WAIT: Duration = Duration::from_millis(700);

fn home(w: &Way) -> Option<Ipv4Addr> { crate::own(w, 1).iter().find_map(|a| match a.ip() { IpAddr::V4(i) if i.is_private() => Some(i), _ => None }) }

/// The router: from the system where it says so, otherwise the usual first address of the network.
fn gateway(me: Ipv4Addr) -> Ipv4Addr {
    std::fs::read_to_string("/proc/net/route").ok().and_then(|t| t.lines().skip(1).find_map(|l| {
        let w: Vec<&str> = l.split_whitespace().collect();
        (*w.get(1)? == "00000000" && *w.get(2)? != "00000000").then(|| u32::from_str_radix(w[2], 16).ok().map(|x| Ipv4Addr::from(x.to_le_bytes())))?
    })).unwrap_or_else(|| { let o = me.octets(); Ipv4Addr::new(o[0], o[1], o[2], 1) })
}

async fn exchange(w: &Way, to: SocketAddr, b: &[u8]) -> Result<Vec<u8>> {
    let s = way::udp_tokio(w).await?;
    s.connect(to).await?;
    let mut r = [0; 1100];
    for _ in 0..2 { s.send(b).await?; if let Ok(n) = timeout(WAIT, s.recv(&mut r)).await { return Ok(r[..n?].to_vec()); } }
    bail!("no answer")
}

async fn pcp(w: &Way, gw: SocketAddr, me: Ipv4Addr, port: u16) -> Result<SocketAddr> {
    let nonce: [u8; 12] = rand::random();
    let mut b = vec![2, 1, 0, 0];
    b.extend_from_slice(&LEASE.to_be_bytes());
    b.extend_from_slice(&me.to_ipv6_mapped().octets());
    b.extend_from_slice(&nonce);
    b.extend_from_slice(&[17, 0, 0, 0]);
    b.extend_from_slice(&port.to_be_bytes());
    b.extend_from_slice(&port.to_be_bytes());
    b.extend_from_slice(&Ipv4Addr::UNSPECIFIED.to_ipv6_mapped().octets());
    let r = exchange(w, gw, &b).await?;
    if r.len() < 60 || r[0] != 2 || r[1] != 0x81 || r[3] != 0 || r[24..36] != nonce { bail!("PCP refused"); }
    let ip: [u8; 16] = r[44..60].try_into()?;
    Ok((IpAddr::from(ip).to_canonical(), u16::from_be_bytes([r[42], r[43]])).into())
}

async fn natpmp(w: &Way, gw: SocketAddr, port: u16) -> Result<SocketAddr> {
    let r = exchange(w, gw, &[0, 0]).await?;
    if r.len() < 12 || r[1] != 128 || r[2..4] != [0, 0] { bail!("NAT-PMP refused"); }
    let ip = Ipv4Addr::new(r[8], r[9], r[10], r[11]);
    let mut b = vec![0, 1, 0, 0];
    b.extend_from_slice(&port.to_be_bytes());
    b.extend_from_slice(&port.to_be_bytes());
    b.extend_from_slice(&LEASE.to_be_bytes());
    let r = exchange(w, gw, &b).await?;
    if r.len() < 16 || r[1] != 129 || r[2..4] != [0, 0] { bail!("NAT-PMP refused"); }
    Ok((ip, u16::from_be_bytes([r[10], r[11]])).into())
}

async fn http(w: &Way, host: &str, req: String) -> Result<String> {
    timeout(Duration::from_secs(3), async {
        let mut s = way::tcp_host(w, host).await?;
        s.write_all(req.as_bytes()).await?;
        let mut b = vec![];
        // some routers never close the connection
        while b.len() < 256 << 10 { let mut c = [0; 4096]; match timeout(Duration::from_millis(1200), s.read(&mut c)).await { Ok(Ok(n)) if n > 0 => b.extend_from_slice(&c[..n]), _ => break } }
        Ok::<_, anyhow::Error>(String::from_utf8_lossy(&b).into_owned())
    }).await?
}

fn tag<'a>(s: &'a str, t: &str) -> Option<&'a str> { let a = s.find(&format!("<{t}>"))? + t.len() + 2; Some(s[a..a + s[a..].find("</")?].trim()) }

/// Host with port, and path.
fn url(u: &str) -> Option<(String, String)> {
    let r = u.strip_prefix("http://")?;
    let (h, p) = r.find('/').map_or((r, "/"), |i| r.split_at(i));
    Some((if h.contains(':') { h.into() } else { format!("{h}:80") }, p.into()))
}

async fn upnp(w: &Way, gw: Ipv4Addr, me: Ipv4Addr, port: u16) -> Result<SocketAddr> {
    let s = way::udp_tokio(w).await?;
    for st in ["urn:schemas-upnp-org:device:InternetGatewayDevice:1", "urn:schemas-upnp-org:device:InternetGatewayDevice:2"] {
        let m = format!("M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 1\r\nST: {st}\r\n\r\n");
        for to in [Ipv4Addr::new(239, 255, 255, 250), gw] { let _ = s.send_to(m.as_bytes(), (to, 1900)).await; }
    }
    let mut b = [0; 2048];
    let (host, path) = timeout(Duration::from_millis(2500), async {
        loop {
            let (n, from) = s.recv_from(&mut b).await?;
            let t = String::from_utf8_lossy(&b[..n]).into_owned();
            let u = t.lines().find_map(|l| l.split_once(':').filter(|x| x.0.eq_ignore_ascii_case("location")).and_then(|x| url(x.1.trim())));
            // only the box that answered: a description elsewhere would make us ask strangers
            if let Some(u) = u.filter(|u| u.0.starts_with(&format!("{}:", from.ip()))) { return Ok::<_, anyhow::Error>(u); }
        }
    }).await.context("no UPnP router")??;
    let d = http(w, &host, format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n")).await?;
    let (kind, ctl) = d.split("<service>").skip(1).find_map(|s| { let k = tag(s, "serviceType")?; (k.contains(":WANIPConnection:") || k.contains(":WANPPPConnection:")).then_some((k, tag(s, "controlURL")?)) }).context("no such service")?;
    let ctl = url(ctl).map_or_else(|| if ctl.starts_with('/') { ctl.to_string() } else { format!("/{ctl}") }, |u| u.1);
    let call = |act: &str, args: String| {
        let body = format!("<?xml version=\"1.0\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body><u:{act} xmlns:u=\"{kind}\">{args}</u:{act}></s:Body></s:Envelope>");
        format!("POST {ctl} HTTP/1.1\r\nHost: {host}\r\nContent-Type: text/xml; charset=\"utf-8\"\r\nSOAPAction: \"{kind}#{act}\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
    };
    let ip: IpAddr = tag(&http(w, &host, call("GetExternalIPAddress", String::new())).await?, "NewExternalIPAddress").context("no outer address")?.parse()?;
    // routers that know no leases take 0
    for lease in [LEASE, 0] {
        let args = format!("<NewRemoteHost></NewRemoteHost><NewExternalPort>{port}</NewExternalPort><NewProtocol>UDP</NewProtocol><NewInternalPort>{port}</NewInternalPort><NewInternalClient>{me}</NewInternalClient><NewEnabled>1</NewEnabled><NewPortMappingDescription>bdx</NewPortMappingDescription><NewLeaseDuration>{lease}</NewLeaseDuration>");
        if http(w, &host, call("AddPortMapping", args)).await?.contains("AddPortMappingResponse") { return Ok((ip, port).into()); }
    }
    bail!("the router refused")
}

/// Opens the port; returns the address it has outside and how it was done.
pub async fn open(w: &Way, port: u16) -> Result<(SocketAddr, &'static str)> {
    let me = home(w).context("no home network")?;
    let gw = gateway(me);
    let at: SocketAddr = (gw, 5351).into();
    // whoever answers first in this order
    let (a, b, c) = tokio::join!(pcp(w, at, me, port), natpmp(w, at, port), upnp(w, gw, me, port));
    for (r, how) in [(a, "PCP"), (b, "NAT-PMP"), (c, "UPnP")] {
        // an outer address that is itself private: one more router further on, the port leads nowhere
        if let Ok(x) = r { if crate::global(x.ip()) || cfg!(test) { return Ok((x, how)); } }
    }
    bail!("the router does not open ports")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UdpSocket;

    #[test]
    fn parts() {
        assert_eq!(url("http://192.168.1.1:5000/x.xml"), Some(("192.168.1.1:5000".into(), "/x.xml".into())));
        assert_eq!(url("http://a"), Some(("a:80".into(), "/".into())));
        assert_eq!(tag("<a><b> c </b></a>", "b"), Some("c"));
    }

    /// A router that speaks NAT-PMP and refuses PCP.
    #[tokio::test]
    async fn pmp() {
        let s = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let at = s.local_addr().unwrap();
        tokio::spawn(async move {
            let mut b = [0; 100];
            loop {
                let (n, from) = s.recv_from(&mut b).await.unwrap();
                let r: Vec<u8> = match (b[0], n) { (0, 2) => vec![0, 128, 0, 0, 0, 0, 0, 1, 5, 6, 7, 8], (0, 12) => vec![0, 129, 0, 0, 0, 0, 0, 1, b[4], b[5], 0x30, 0x39, 0, 0, 28, 32], _ => vec![0, 0x80, 0, 1, 0, 0, 0, 1] };
                s.send_to(&r, from).await.unwrap();
            }
        });
        assert_eq!(natpmp(&Way::default(), at, 777).await.unwrap(), "5.6.7.8:12345".parse().unwrap());
        assert!(pcp(&Way::default(), at, Ipv4Addr::LOCALHOST, 777).await.is_err());
    }
}
